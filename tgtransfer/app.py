from __future__ import annotations

import asyncio
import logging
import os
import signal

import pyrogram
from pyrogram import errors
from pyrogram.types import BotCommand, BotCommandScopeChat

from tgtransfer.bot.access import AccessControl
from tgtransfer.bot.handlers import ADMIN_COMMANDS, USER_COMMANDS, BotHandlers
from tgtransfer.bot.progress import ProgressSink
from tgtransfer.bot.rich_messages import TelegramRichMessages
from tgtransfer.bot.saved_progress import SavedProgressSink, TransferProgressRouter
from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.bot.state import ConversationManager
from tgtransfer.bot.wizard import Wizard
from tgtransfer.config import ConfigError, Settings
from tgtransfer.crypto import SessionCipher, SessionCryptoError
from tgtransfer.db.database import Database
from tgtransfer.db.repositories import Repositories
from tgtransfer.health import HealthServer, HealthState
from tgtransfer.instance import InstanceLock, InstanceLockError
from tgtransfer.logging_forward import LogChannelForwarder
from tgtransfer.logging_setup import setup_logging
from tgtransfer.scheduler.service import SchedulerService
from tgtransfer.telegram.manager import AccountManager
from tgtransfer.telegram.pyrogram_compat import install_pyrofork_messages_topics_compat
from tgtransfer.telegram.session_recovery import install_serialized_session_restarts
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.utils import utcnow

log = logging.getLogger("tgtransfer.app")

USER_COMMAND_DESCRIPTIONS = {
    "start": "Main menu",
    "help": "Commands and workflow help",
    "transfer": "Start a new transfer wizard",
    "batch": "Download a range to Saved Messages or another chat",
    "dw": "Download a message link to Saved Messages",
    "accounts": "Linked Telegram accounts",
    "status": "Active tasks and rate-limit status",
    "jobs": "Saved and scheduled jobs",
    "settings": "Caption, delay, retries, timezone",
    "stats": "Transfer statistics",
    "cleanup": "Reset deduplication records",
    "skip": "Skip the current item",
    "cancel": "Cancel the current wizard or prompt",
}
ADMIN_COMMAND_DESCRIPTIONS = {
    "authorize": "Authorize a Telegram user",
    "revoke": "Revoke a Telegram user",
    "authorized_users": "Manage authorized users",
}


class Application:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.stop_event = asyncio.Event()
        self._lock = InstanceLock(settings.instance_lock_file)
        self._db: Database | None = None
        self._bot: pyrogram.Client | None = None
        self._accounts: AccountManager | None = None
        self._engine: TransferEngine | None = None
        self._scheduler: SchedulerService | None = None
        self._progress: ProgressSink | TransferProgressRouter | None = None
        self._forwarder: LogChannelForwarder | None = None
        self._health: HealthServer | None = None
        self._health_state: HealthState | None = None
        self._tasks: list[asyncio.Task] = []
        self._stopping = False
        self._recovery_errors: list[str] = []
        self._media_echo = None
        self._rich_messages: TelegramRichMessages | None = None

    async def run(self) -> None:
        self._lock.acquire()
        try:
            await self._start()
            await self._wait_for_stop_signal()
        finally:
            try:
                await self._stop()
            finally:
                self._lock.release()

    async def _start(self) -> None:
        install_serialized_session_restarts()
        install_pyrofork_messages_topics_compat()
        settings = self.settings
        os.makedirs(settings.download_dir, exist_ok=True)
        log.info("media workspace: %s", settings.download_dir)
        self._db = Database.connect(settings)
        if not await self._db.ping():
            raise ConfigError(
                "MongoDB is not reachable at the configured MONGO_URI. Check the URI and network access."
            )
        await self._db.ensure_indexes()
        repos = Repositories(self._db.db)
        cipher = SessionCipher(settings.session_encryption_key)

        self._bot = pyrogram.Client(
            name="tgtransfer_bot",
            api_id=settings.api_id,
            api_hash=settings.api_hash,
            bot_token=settings.bot_token,
            workers=8,
        )
        self._rich_messages = TelegramRichMessages(settings.bot_token)
        await self._rich_messages.prepare()
        sender = SafeBotSender(self._bot, repos, rich_messages=self._rich_messages)
        await sender.recover_cooldown()
        conversations = ConversationManager()
        progress = ProgressSink(
            sender,
            repos,
            interval=settings.progress_edit_interval,
        )
        access = AccessControl(settings, repos)
        accounts = AccountManager(settings, repos, cipher)
        saved_progress = SavedProgressSink(
            sender, repos, interval=settings.progress_edit_interval
        )
        progress_router = TransferProgressRouter(progress, saved_progress)
        engine = TransferEngine(settings, repos, accounts, progress_router)
        saved_progress.engine = engine
        scheduler = SchedulerService(settings, repos, engine)
        wizard = Wizard(
            settings,
            repos,
            access,
            accounts,
            engine,
            scheduler,
            sender,
            conversations,
        )

        self._health_state = HealthState(settings, sender, engine)
        self._health = HealthServer(settings, self._health_state)

        handlers = BotHandlers(
            self._bot,
            settings,
            repos,
            access,
            accounts,
            engine,
            scheduler,
            sender,
            conversations,
            progress,
            wizard,
            self._health_state.snapshot,
        )

        self._forwarder = LogChannelForwarder(settings, sender)
        handlers.register(bot_api_callbacks=bool(self._rich_messages and self._rich_messages.enabled))
        self._media_echo = handlers.media_echo
        self._forwarder.install()

        self._accounts = accounts
        self._engine = engine
        self._scheduler = scheduler
        self._progress = progress_router
        self._sender = sender
        self._repos = repos
        self._wizard = wizard
        self._conversations = conversations

        await self._bot.start()
        if self._rich_messages.enabled:
            self._tasks.append(
                asyncio.create_task(
                    self._rich_messages.poll_callbacks(handlers.on_callback, self.stop_event),
                    name="rich-message-callback-poller",
                )
            )
        me = self._bot.me
        log.info(
            "bot connected",
            extra={"bot_id": getattr(me, "id", None), "username": getattr(me, "username", None)},
        )
        await self._register_commands()

        self._health_state.mongo_ok = True
        await self._health.start()

        self._state_task = asyncio.create_task(self._watchdog())
        self._tasks.append(self._state_task)

        if settings.admin_ids:
            log.info("configured admins", extra={"count": len(settings.admin_ids)})
        else:
            log.warning(
                "ADMIN_IDS is empty; no one can authorize users until it is configured"
            )
        log.info("startup recovery begins")
        await self._recover_services()
        await self._send_startup_notice()

    async def _recover_services(self) -> None:
        self._recovery_errors.clear()
        for name, operation in (
            ("transfers", self._engine.recover),
            ("scheduler", self._scheduler.start),
        ):
            try:
                await operation()
                log.info("startup recovery complete: %s", name)
            except Exception:
                self._recovery_errors.append(name)
                log.exception("startup recovery failed: %s; other services will still start", name)

    async def _send_startup_notice(self) -> None:
        status = (
            "Recovery needs attention for: " + ", ".join(self._recovery_errors) + ". Check /status and logs."
            if self._recovery_errors else
            "Startup recovery has finished. Active runs resume "
            "automatically when their config and sessions are valid."
        )
        for user_id in self.settings.admin_ids:
            await self._sender.send_message(
                user_id,
                "<b>Transfer bot restarted</b>\n\n" + status,
            )

    async def _register_commands(self) -> None:
        if not self._bot:
            return
        user_commands = [
            BotCommand(name, USER_COMMAND_DESCRIPTIONS.get(name, name))
            for name in USER_COMMANDS
        ]
        admin_commands = user_commands + [
            BotCommand(name, ADMIN_COMMAND_DESCRIPTIONS.get(name, name))
            for name in ADMIN_COMMANDS
        ]
        try:
            await self._bot.set_bot_commands(user_commands)
        except Exception:
            log.warning("could not register default bot commands", exc_info=True)
        for admin_id in self.settings.admin_ids:
            try:
                await self._bot.set_bot_commands(
                    admin_commands, scope=BotCommandScopeChat(chat_id=admin_id)
                )
            except errors.RPCError:
                continue
            except Exception:
                log.debug("could not register admin commands", extra={"admin": admin_id})

    async def _watchdog(self) -> None:
        backoff = 5.0
        while not self.stop_event.is_set() and not self._stopping:
            await asyncio.sleep(15)
            if self._stopping:
                return
            try:
                if self._db:
                    ok = await self._db.ping()
                    if self._health_state:
                        self._health_state.mongo_ok = ok
                    if not ok:
                        log.warning("MongoDB ping failed; motor will reconnect automatically")
                if self._bot and not self._bot.is_connected:
                    log.warning("bot client disconnected; reconnecting")
                    try:
                        await self._bot.start()
                        backoff = 5.0
                        log.info("bot client reconnected")
                    except errors.FloodWait as exc:
                        wait = int(getattr(exc, "value", 30) or 30)
                        log.warning("bot reconnect FloodWait", extra={"seconds": wait})
                        await asyncio.sleep(min(wait, 300))
                    except Exception:
                        log.warning(
                            "bot reconnect failed; retrying later",
                            extra={"backoff": backoff},
                        )
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2, 120.0)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("watchdog cycle failed")

    async def _wait_for_stop_signal(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except NotImplementedError:
                continue
        await self.stop_event.wait()

    async def _stop(self) -> None:
        if self._stopping:
            return
        self._stopping = True
        log.info("graceful shutdown started")
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        for name, component, method in (
            ("scheduler", self._scheduler, "shutdown"),
            ("transfers", self._engine, "shutdown"),
            ("progress", self._progress, "shutdown"),
            ("direct media", self._media_echo, "shutdown"),
            ("log forwarding", self._forwarder, "stop"),
            ("accounts", self._accounts, "stop"),
            ("health", self._health, "stop"),
        ):
            if component is not None:
                try:
                    await getattr(component, method)()
                except Exception:
                    log.exception("shutdown failed for %s; continuing cleanup", name)
        if self._bot:
            try:
                if self._bot.is_connected:
                    await self._bot.stop()
            except Exception:
                pass
        if self._rich_messages:
            try:
                await self._rich_messages.close()
            except Exception:
                log.exception("shutdown failed for Rich Message transport")
        if self._db:
            await self._db.close()
        log.info("shutdown complete")


async def run_application(settings: Settings) -> None:
    app = Application(settings)
    await app.run()


def main() -> None:
    try:
        settings = Settings.from_env()
        settings.validate()
    except ConfigError as exc:
        print(f"Configuration error: {exc}")
        raise SystemExit(2)
    setup_logging(settings.log_level, settings.log_file)
    log.info(
        "starting transfer bot",
        extra={"version": settings.version, "time": utcnow().isoformat()},
    )
    try:
        asyncio.run(run_application(settings))
    except (ConfigError, SessionCryptoError, InstanceLockError) as exc:
        log.error("fatal startup error: %s", exc)
        raise SystemExit(2)
    except KeyboardInterrupt:
        pass
