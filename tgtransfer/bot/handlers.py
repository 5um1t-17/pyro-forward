from __future__ import annotations

import asyncio
import logging
import math
from functools import wraps
from typing import Any, Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pyrogram import enums, filters
from pyrogram.handlers import CallbackQueryHandler, MessageHandler
from pymongo.errors import AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError
from tgtransfer.bot.icons import button as B, button_style_matrix, button_style_scope, markup as M

from tgtransfer.bot import format as fmt
from tgtransfer.bot.access import AccessControl
from tgtransfer.bot.keyboards import (
    account_actions,
    accounts_keyboard,
    admin_keyboard,
    back_close,
    confirm_delete_account,
    confirm_delete_job,
    contact_keyboard,
    ensure_close,
    job_actions,
    jobs_list_buttons,
    main_menu,
    quick_settings_keyboard,
    settings_keyboard,
)
from tgtransfer.bot.media_echo import MediaEcho
from tgtransfer.bot.progress import ProgressSink
from tgtransfer.bot.retry_reports import ReportRetries
from tgtransfer.bot.saved_commands import (
    SavedTransferCommands,
    parse_message_link,
    source_message_from_input,
)
from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.bot.state import ConversationManager, ConversationState
from tgtransfer.bot.wizard import Wizard
from tgtransfer.config import Settings
from tgtransfer.db.repositories import Repositories
from tgtransfer.scheduler.service import SchedulerService
from tgtransfer.telegram.manager import AccountError, AccountManager, LoginResult
from tgtransfer.telegram.gateway import PermanentError
from tgtransfer.transfer.captions import QUICK_CAPTION_MODES, quick_caption_flags, quick_caption_options, sanitize_custom_caption, valid_caption_length
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import (
    ChatInfo,
    Destination,
    FilterType,
    TransferMode,
    TransferOptions,
    RunStatus,
    TaskSnapshot,
    TransferConfig,
    resolve_thumbnail_mode,
)
from tgtransfer.utils import html_escape, message_link, parse_int, utcnow

log = logging.getLogger("tgtransfer.bot.handlers")

USER_COMMANDS = [
    "start",
    "help",
    "transfer",
    "batch",
    "dw",
    "accounts",
    "status",
    "jobs",
    "settings",
    "stats",
    "cleanup",
    "skip",
    "skipthiswithmsglink",
    "cancel",
]
ADMIN_COMMANDS = ["authorize", "revoke", "authorized_users"]

ACCOUNT_PAGE_SIZE = 6
JOB_PAGE_SIZE = 5

_DATABASE_CONNECTION_ERRORS = (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)


def _serialize_user_update(handler):
    @wraps(handler)
    async def wrapped(self, client, update):
        user = getattr(update, "from_user", None)
        if user is None:
            return
        lock = self._interaction_locks.setdefault(user.id, asyncio.Lock())
        callback_message = getattr(update, "message", None) if hasattr(update, "data") else None
        screen = callback_message or update
        screen_id = getattr(screen, "id", None)
        if callback_message is None:
            command = getattr(update, "command", None) or []
            is_start_command = bool(command and str(command[0]).casefold() == "start")
            if not is_start_command:
                screen_id = getattr(self, "_screens", {}).get(user.id) or screen_id
        chat = getattr(screen, "chat", None) or getattr(update, "chat", None)
        chat_id = getattr(chat, "id", user.id)
        style_scope = f"{chat_id}:{screen_id or user.id}"
        previous_styles = button_style_matrix(getattr(screen, "reply_markup", None))
        if previous_styles is None and screen_id:
            previous_styles = self.sender.button_styles(chat_id, screen_id)
        async with lock:
            with button_style_scope(style_scope, existing_styles=previous_styles):
                try:
                    return await handler(self, client, update)
                except _DATABASE_CONNECTION_ERRORS as exc:
                    log.warning("database unavailable while handling user update: %s", type(exc).__name__)
                    callback_id = getattr(update, "id", None) if hasattr(update, "data") else None
                    if callback_id:
                        await self.sender.answer_callback(
                            callback_id, "Database is reconnecting. Please try again shortly.", alert=True
                        )
                    else:
                        await self.sender.send_message(
                            chat_id, "Database is reconnecting. Please try again shortly."
                        )
    return wrapped


class BotHandlers:
    def __init__(
        self,
        client: Any,
        settings: Settings,
        repos: Repositories,
        access: AccessControl,
        accounts: AccountManager,
        engine: TransferEngine,
        scheduler: SchedulerService,
        sender: SafeBotSender,
        conversations: ConversationManager,
        progress: ProgressSink,
        wizard: Wizard,
        health: Callable[[], dict[str, Any]],
    ):
        self.client = client
        self.settings = settings
        self.repos = repos
        self.access = access
        self.accounts = accounts
        self.engine = engine
        self.scheduler = scheduler
        self.sender = sender
        self.conversations = conversations
        self.progress = progress
        self.wizard = wizard
        self.health = health
        self._screens: dict[int, int] = {}
        self._wizard_snapshots: dict[int, ConversationState] = {}
        self._interaction_locks: dict[int, asyncio.Lock] = {}
        self._detail_screens: dict[int, int] = {}
        self.saved_commands = SavedTransferCommands(settings, repos, accounts, engine, sender, conversations)
        self.report_retries = ReportRetries(repos, engine, sender)
        self.media_echo = MediaEcho(sender, repos)

    def register(self, *, bot_api_callbacks: bool = False) -> None:
        self.client.add_handler(
            MessageHandler(
                self.on_command,
                filters.private & filters.command(USER_COMMANDS + ADMIN_COMMANDS) & ~filters.forwarded,
            )
        )
        command_filter = filters.command(USER_COMMANDS + ADMIN_COMMANDS) & ~filters.forwarded
        self.client.add_handler(
            MessageHandler(
                self.on_text,
                filters.private & (filters.text | filters.forwarded) & ~command_filter,
            )
        )
        self.client.add_handler(MessageHandler(
            self.on_media,
            filters.private & (filters.photo | filters.video | filters.animation | filters.document | filters.audio) & ~command_filter,
        ))
        if not bot_api_callbacks:
            self.client.add_handler(
                CallbackQueryHandler(
                    self.on_callback,
                    filters.create(
                        lambda _filter, _client, query: bool(
                            query.message
                            and query.message.chat
                            and query.message.chat.type == enums.ChatType.PRIVATE
                        )
                    ),
                )
            )

    @_serialize_user_update
    async def on_command(self, client: Any, message: Any) -> None:
        user_id = message.from_user.id
        chat_id = message.chat.id
        if not await self.access.is_authorized(user_id):
            await self._unauthorized(chat_id)
            return
        command = message.command[0] if message.command else ""
        args = message.command[1:] if len(message.command) > 1 else []
        try:
            if self.conversations.is_waiting_for_text(user_id) and command not in {
                "start", "status", "help", "skip", "cancel"
            }:
                await self.sender.send_message(
                    chat_id,
                    "Finish the current step or use /cancel first.",
                )
                return
            if command == "start":
                await self._main_menu(user_id, chat_id, message.from_user.first_name or "there")
            elif command == "help":
                await self._send(chat_id, fmt.help_text(is_admin=self.access.is_admin(user_id)), back_close("menu:main"))
            elif command == "transfer":
                await self.wizard.start_new(
                    user_id, chat_id, message_id=self._screens.get(user_id)
                )
                state = self.conversations.get(user_id)
                if state and state.card_message_id:
                    self._screens[user_id] = state.card_message_id
            elif command == "batch":
                await self.saved_commands.begin_batch(user_id, chat_id)
            elif command == "dw":
                # Support replying `/dw` to a previously sent Telegram link,
                # in addition to the existing `/dw <link>` form.
                if not args:
                    replied = getattr(message, "reply_to_message", None)
                    reply_text = (getattr(replied, "text", None) or "").strip()
                    if reply_text:
                        args = [reply_text]
                await self.saved_commands.download_link(user_id, chat_id, args)
            elif command == "accounts":
                await self._accounts(user_id, chat_id, 0)
            elif command == "status":
                await self._status(user_id, chat_id)
            elif command == "jobs":
                await self._jobs(user_id, chat_id, 0)
            elif command == "settings":
                await self._settings(user_id, chat_id)
            elif command == "stats":
                await self._stats(user_id, chat_id)
            elif command == "cleanup":
                await self._cleanup_prompt(user_id, chat_id)
            elif command == "skip":
                if args:
                    await self.saved_commands.skip_large_link(user_id, chat_id, args)
                else:
                    await self._skip(user_id, chat_id)
            elif command == "skipthiswithmsglink":
                await self.saved_commands.skip_large_link(user_id, chat_id, args)
            elif command == "cancel":
                await self._cancel(user_id, chat_id)
            elif command == "authorize":
                if not await self._require_admin(user_id, chat_id):
                    return
                await self._authorize(user_id, chat_id, args)
            elif command == "revoke":
                if not await self._require_admin(user_id, chat_id):
                    return
                await self._revoke(user_id, chat_id, args)
            elif command == "authorized_users":
                if not await self._require_admin(user_id, chat_id):
                    return
                await self._users(user_id, chat_id)
        except Exception:
            log.exception(
                "command failed",
                extra={"user_id": user_id, "command": command},
            )
            await self.sender.send_message(
                chat_id,
                "That command failed unexpectedly. The bot is still running; try again or check /status.",
            )

    @_serialize_user_update
    async def on_media(self, client, message):
        user_id = message.from_user.id
        if not await self.access.is_authorized(user_id) or self.conversations.get(user_id):
            return
        await self.media_echo.enqueue(user_id, message.chat.id, message)

    @_serialize_user_update
    async def on_text(self, client: Any, message: Any) -> None:
        user_id = message.from_user.id
        chat_id = message.chat.id
        text = message.text or ""
        if not await self.access.is_authorized(user_id):
            return
        try:
            if await self.saved_commands.handle_batch_input(user_id, chat_id, message):
                return
            forwarded = getattr(message, "forward_origin", None) is not None
            if forwarded:
                if await self.wizard.handle_forwarded(user_id, chat_id, message):
                    return
                await self._send_forwarded_message_link(chat_id, message)
                return
            state = self.conversations.get(user_id)
            # A bare, valid Telegram message link is the convenient equivalent
            # of `/dw <link>`. Do not intercept it while a setup flow is active.
            if state is None:
                try:
                    parse_message_link(text)
                except ValueError:
                    pass
                else:
                    await self.saved_commands.download_link(user_id, chat_id, [text])
                    return
            if state and state.name == "login" and state.awaiting:
                if state.awaiting in {"login_code", "login_password", "login_phone"}:
                    await self.sender.delete_message(chat_id, message.id)
                await self._login_input(user_id, chat_id, state, text)
                return
            if await self.wizard.handle_text(
                user_id, chat_id, text, message_id=getattr(message, "id", None)
            ):
                return
            if state and state.name == "settings" and state.awaiting:
                await self._settings_input(user_id, chat_id, state, text)
                return
            if state and state.name == "admin" and state.awaiting:
                await self._admin_input(user_id, chat_id, state, text)
                return
            if state and state.name == "wizard":
                await self.sender.send_message(
                    chat_id,
                    "Use the buttons on the current step. /cancel abandons the wizard.",
                )
                return
            await self.sender.send_message(
                chat_id,
                "I did not recognize that input. Use /help to see the available commands.",
            )
        except Exception:
            log.exception("text handler failed", extra={"user_id": user_id})
            await self.sender.send_message(
                chat_id,
                "Something went wrong handling that input. Nothing was changed; try again.",
            )

    async def _send_forwarded_message_link(self, chat_id: int, message: Any) -> None:
        origin = getattr(message, "forward_origin", None)
        sender = getattr(origin, "sender_user", None)
        links: list[str] = []
        if sender and getattr(sender, "is_bot", False):
            username = getattr(sender, "username", None)
            if username:
                links.append(f"https://t.me/{username.lstrip('@')}")
            else:
                sender_id = getattr(sender, "id", None)
                if sender_id:
                    links.append(f"tg://user?id={sender_id}")

        try:
            source = source_message_from_input(message)
            if isinstance(source.reference, int) and source.reference < 0:
                origin_chat = (
                    getattr(origin, "chat", None)
                    or getattr(origin, "sender_chat", None)
                )
                links.append(
                    message_link(
                        source.reference,
                        source.message_id,
                        getattr(origin_chat, "username", None),
                    )
                )
        except ValueError:
            if links:
                await self.sender.send_message(chat_id, "\n".join(links))
                return
            await self.sender.send_message(
                chat_id,
                "I couldn't get a link for that forward. Send a message forwarded from a channel or group.",
            )
            return
        if links:
            await self.sender.send_message(chat_id, "\n".join(links))
        else:
            await self.sender.send_message(
                chat_id,
                "I couldn't get a link for that forward. Send a message forwarded from a channel or group.",
            )

    @_serialize_user_update
    async def on_callback(self, client: Any, callback: Any) -> None:
        user_id = callback.from_user.id
        chat_id = callback.message.chat.id if callback.message else user_id
        message_id = callback.message.id if callback.message else None
        data = callback.data or ""
        if not await self.access.is_authorized(user_id):
            await self.sender.answer_callback(
                callback.id,
                fmt.unauthorized_text(self.access.contact_url()),
                alert=True,
            )
            return
        try:
            if data == "wiz:start":
                previous = self.conversations.get(user_id)
                previous_screen_id = self._screens.get(user_id)
                await self.wizard.start_new(
                    user_id, chat_id,
                    message_id=message_id or previous_screen_id,
                )
                current = self.conversations.get(user_id)
                if (
                    not current or not current.card_message_id or current is previous
                    or getattr(current, "render_failed", False)
                ):
                    if previous:
                        self.conversations.set(user_id, previous)
                    await self.sender.answer_callback(
                        callback.id,
                        "Could not open a new transfer. Please try again.",
                        alert=True,
                    )
                    return
                message_ids = {
                    message_id,
                    previous.card_message_id if previous else None,
                    previous_screen_id,
                }
                for old_id in message_ids:
                    if old_id and old_id != current.card_message_id:
                        await self.sender.delete_message(chat_id, old_id)
                self._screens.pop(user_id, None)
                await self.sender.answer_callback(callback.id)
                return
            if data.startswith("wiz:") or data.split(":")[0] in {"src", "dst", "mode", "filt", "opt", "sched"}:
                current = self.conversations.get(user_id)
                if (
                    not current or current.name != "wizard"
                    or (message_id and current.card_message_id and message_id != current.card_message_id)
                ):
                    await self.sender.answer_callback(
                        callback.id, "This setup is no longer active. Use /start to continue.", alert=True
                    )
                    return
                if await self.wizard.handle_callback(user_id, chat_id, callback.id, data):
                    if data == "wiz:close" and self._screens.get(user_id) == message_id:
                        self._screens.pop(user_id, None)
                    else:
                        current = self.conversations.get(user_id)
                        if current and current.card_message_id:
                            self._screens[user_id] = current.card_message_id
                    return
            if message_id and not data.startswith(("pg:", "saved:")):
                self._screens[user_id] = message_id
            if await self._callback(user_id, chat_id, callback, data):
                return
            await self.sender.answer_callback(
                callback.id,
                "This button is no longer available. Open the menu and try again.",
                alert=True,
            )
        except Exception:
            log.exception(
                "callback failed",
                extra={"user_id": user_id, "data": data[:80]},
            )
            await self.sender.answer_callback(
                callback.id, "That action failed. Check /status and try again.", alert=True
            )

    async def _callback(
        self, user_id: int, chat_id: int, callback: Any, data: str
    ) -> bool:
        parts = data.split(":")
        head = parts[0]
        action = parts[1] if len(parts) > 1 else ""
        if action == "noop" or head == "noop":
            pass
        elif head == "menu":
            if action == "close":
                if callback.message:
                    await self.sender.delete_message(chat_id, callback.message.id)
                self._screens.pop(user_id, None)
                self.conversations.clear(user_id)
                self._wizard_snapshots.pop(user_id, None)
                await self.accounts.cancel_login(user_id)
            else:
                await self._menu(
                    user_id, chat_id, action,
                    callback.from_user.first_name if callback.from_user else "there",
                )
        elif head == "acct":
            await self._account_callback(user_id, chat_id, callback, parts)
        elif head == "job":
            await self._job_callback(user_id, chat_id, callback, parts)
        elif head == "set":
            await self._settings_callback(user_id, chat_id, ":".join(parts[1:]))
        elif head == "stats":
            await self._stats_callback(user_id, chat_id, action)
        elif head == "cleanup":
            await self._cleanup_callback(user_id, chat_id, callback, action)
        elif head == "pg":
            await self._progress_callback(user_id, chat_id, callback, parts)
        elif head == "retry":
            await self.report_retries.handle(user_id, chat_id, callback, parts)
            return True
        elif head == "report":
            run = await self.repos.runs.get(parts[2]) if len(parts) == 3 else None
            if action not in {"save", "continue"} or not run or run.user_id != user_id or run.workflow != "transfer":
                await self.sender.answer_callback(callback.id, "This transfer report is unavailable.", alert=True)
                return True
            if action == "continue":
                if run.status not in {RunStatus.CANCELLED, RunStatus.INTERRUPTED, RunStatus.FAILED}:
                    await self.sender.answer_callback(callback.id, "This transfer cannot be continued.", alert=True)
                    return True
                if run.resolved_start_id is None or run.resolved_end_id is None:
                    await self.sender.answer_callback(callback.id, "No saved range is available. Start a new transfer.", alert=True)
                    return True
                start = max(run.resolved_start_id, (run.last_committed_id + 1) if run.last_committed_id is not None else run.resolved_start_id)
                if start > run.resolved_end_id:
                    await self.sender.answer_callback(callback.id, "There are no unfinished messages.", alert=True)
                    return True
                from dataclasses import replace
                config = replace(run.config, count=None, start_id=start, end_id=run.resolved_end_id, schedule=None,
                                 selected_message_ids=[mid for mid in run.config.selected_message_ids if mid >= start] if run.config.selected_message_ids is not None else None)
                config.force_download_upload()
                claim = await self.repos.runs.col.update_one(
                    {"run_id": run.run_id, "user_id": user_id, "continuation_claimed": {"$ne": True}},
                    {"$set": {"continuation_claimed": True}},
                )
                if not claim.modified_count:
                    await self.sender.answer_callback(callback.id, "This transfer has already been continued.", alert=True)
                    return True
                try:
                    continued_id = await self.engine.start(config, user_id, report_chat_id=chat_id)
                except Exception:
                    await self.repos.runs.col.update_one({"run_id": run.run_id}, {"$unset": {"continuation_claimed": ""}})
                    raise
                await self.repos.runs.update(run.run_id, {"continued_run_id": continued_id})
                await self.sender.send_message(chat_id, f"Transfer continued from message {start}. Task <code>{continued_id}</code> is starting.")
                await self.sender.answer_callback(callback.id)
                return True
            await self.wizard.start_new(user_id, chat_id, config=run.config,
                                        message_id=getattr(callback.message, "id", None))
            state = self.conversations.get(user_id)
            if state and state.name == "wizard" and not state.render_failed:
                state.data["save_after_name"] = True
                await self.wizard.handle_callback(user_id, chat_id, callback.id, "wiz:edit:title")
                if state.card_message_id:
                    self._screens[user_id] = state.card_message_id
                return True
        elif head == "saved":
            await self.saved_commands.callback(user_id, chat_id, callback, parts)
        else:
            return False
        await self.sender.answer_callback(callback.id)
        return True

    async def _screen(
        self,
        user_id: int,
        chat_id: int,
        text: str,
        keyboard: Any = None,
        *,
        allow_during_flood: bool = False,
    ) -> bool:
        keyboard = ensure_close(keyboard, "menu:close")
        message_id = self._screens.get(user_id)
        message = await self.sender.send_message(
            chat_id,
            text,
            reply_markup=keyboard,
            allow_during_flood=allow_during_flood,
        )
        if message:
            self._screens[user_id] = message.id
            if message_id and message_id != message.id:
                await self.sender.delete_message(chat_id, message_id)
            return True
        return False

    async def _send(self, chat_id: int, text: str, keyboard: Any = None) -> None:
        await self.sender.send_message(chat_id, text, reply_markup=keyboard)

    async def _main_menu(self, user_id: int, chat_id: int, name: str = "there") -> None:
        previous = self.conversations.get(user_id)
        if previous and previous.card_message_id and previous.data.get("chat_id"):
            self._screens[user_id] = previous.card_message_id
        shown = await self._screen(
            user_id,
            chat_id,
            fmt.main_menu_text(name),
            main_menu(self.access.is_admin(user_id)),
            allow_during_flood=True,
        )
        if shown:
            self.conversations.clear(user_id)
            await self.accounts.cancel_login(user_id)
            self._wizard_snapshots.pop(user_id, None)

    async def _menu(self, user_id: int, chat_id: int, action: str, name: str = "there") -> None:
        if action in {"main", ""}:
            await self._main_menu(user_id, chat_id, name)
        elif action == "accounts":
            await self._accounts(user_id, chat_id, 0)
        elif action == "status":
            await self._status(user_id, chat_id)
        elif action == "jobs":
            await self._jobs(user_id, chat_id, 0)
        elif action == "settings":
            await self._settings(user_id, chat_id)
        elif action == "stats":
            await self._stats(user_id, chat_id)
        elif action == "help":
            await self._screen(
                user_id, chat_id,
                fmt.help_text(is_admin=self.access.is_admin(user_id)),
                back_close("menu:main"),
            )
        elif action == "cleanup":
            await self._cleanup_prompt(user_id, chat_id)
        elif action == "admin":
            if not self.access.is_admin(user_id):
                await self.sender.send_message(chat_id, "Administrator access is required.")
                return
            await self._screen(
                user_id,
                chat_id,
                "<b>Admin</b>\n\nManage authorized users.",
                admin_keyboard(),
            )
        elif action == "users":
            if not self.access.is_admin(user_id):
                await self.sender.send_message(chat_id, "Administrator access is required.")
                return
            await self._users(user_id, chat_id)
        elif action == "authorize":
            if not await self._require_admin(user_id, chat_id):
                return
            await self._authorize(user_id, chat_id, [])
        elif action == "revoke":
            if not await self._require_admin(user_id, chat_id):
                return
            await self._revoke(user_id, chat_id, [])
        else:
            await self._main_menu(user_id, chat_id)

    async def _unauthorized(self, chat_id: int) -> None:
        await self._send(
            chat_id,
            fmt.unauthorized_text(self.access.contact_url()),
            contact_keyboard(self.access.contact_url()),
        )

    async def _require_admin(self, user_id: int, chat_id: int) -> bool:
        if self.access.is_admin(user_id):
            return True
        await self.sender.send_message(chat_id, "Administrator access is required.")
        return False

    async def _accounts(self, user_id: int, chat_id: int, page: int) -> None:
        accounts = await self.repos.accounts.list(user_id)
        active_id = await self.repos.users.get_active_account(user_id)
        pages = max(1, (len(accounts) + ACCOUNT_PAGE_SIZE - 1) // ACCOUNT_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        visible = accounts[page * ACCOUNT_PAGE_SIZE : (page + 1) * ACCOUNT_PAGE_SIZE]
        keyboard = accounts_keyboard(visible, active_id, page, pages)
        await self._screen(
            user_id, chat_id, fmt.accounts_text(visible, active_id), keyboard
        )

    async def _account_callback(
        self, user_id: int, chat_id: int, callback: Any, parts: list[str]
    ) -> None:
        action = parts[1] if len(parts) > 1 else ""
        if action == "noop":
            return
        if action == "page":
            await self._accounts(user_id, chat_id, int(parts[2]))
            return
        if action == "add":
            await self._begin_login(user_id, chat_id)
            return
        account_id = parts[2] if len(parts) > 2 else ""
        account = await self.repos.accounts.get(user_id, account_id)
        if not account:
            await self.sender.answer_callback(callback.id, "Account not found", alert=True)
            return
        if action == "view":
            active = (await self.repos.users.get_active_account(user_id)) == account_id
            await self._screen(
                user_id,
                chat_id,
                fmt.account_text(account, active),
                account_actions(account_id, active),
            )
        elif action == "switch":
            await self.accounts.switch_account(user_id, account_id)
            await self._accounts(user_id, chat_id, 0)
        elif action == "delete":
            await self._screen(
                user_id,
                chat_id,
                f"<b>Remove account?</b>\n\n{html_escape(account.get('label') or account_id)}\n\n"
                "Saved jobs using this account will be disabled. "
                "You must log in again to restore it.",
                confirm_delete_account(account_id),
            )
        elif action == "delete_yes":
            await self._delete_account(user_id, chat_id, account_id)
        else:
            await self._accounts(user_id, chat_id, 0)

    async def _delete_account(self, user_id: int, chat_id: int, account_id: str) -> None:
        for runtime in self.engine.active_for_user(user_id):
            if runtime.config.account_id == account_id:
                await self.engine.stop(runtime.run.run_id)
        await self.repos.jobs.disable_for_account(account_id, "Linked account removed")
        deleted = await self.accounts.delete_account(user_id, account_id)
        await self._accounts(user_id, chat_id, 0)
        await self.sender.send_message(
            chat_id,
            "Account removed." if deleted else "That account no longer exists.",
        )

    async def _begin_login(self, user_id: int, chat_id: int) -> None:
        existing = self.conversations.get(user_id)
        if existing and existing.name == "wizard":
            self._wizard_snapshots[user_id] = existing
        state = ConversationState(name="login", data={"return_wizard": user_id in self._wizard_snapshots})
        state.awaiting = "login_phone"
        self.conversations.set(user_id, state)
        await self._screen(
            user_id,
            chat_id,
            "<b>Link a Telegram account</b>\n\nStep 1 of 3 — send the phone number in "
            "international format, for example +15551234567.\n\n"
            "The login code and two-step password are sent to Telegram, deleted from this "
            "chat after use, and never logged. The exported session is encrypted with Fernet "
            "before it is stored.",
            back_close("menu:accounts"),
        )

    async def _login_input(
        self, user_id: int, chat_id: int, state: ConversationState, text: str
    ) -> None:
        awaiting = state.awaiting
        state.awaiting = None
        try:
            if awaiting == "login_phone":
                await self.accounts.begin_login(user_id, text)
                state.awaiting = "login_code"
                await self._screen(
                    user_id,
                    chat_id,
                    "<b>Login code</b>\n\nStep 2 of 3 — send the code Telegram just delivered.",
                    back_close("menu:accounts"),
                )
            elif awaiting == "login_code":
                result = await self.accounts.submit_code(user_id, text)
                await self._finish_login(user_id, chat_id, result)
            elif awaiting == "login_password":
                result = await self.accounts.submit_password(user_id, text)
                await self._finish_login(user_id, chat_id, result)
        except AccountError as exc:
            state.awaiting = awaiting
            await self.sender.send_message(chat_id, f"<b>Login failed</b>\n\n{html_escape(str(exc))}")
        except Exception as exc:
            state.awaiting = awaiting
            log.warning("login input failed", extra={"user_id": user_id})
            await self.sender.send_message(chat_id, f"<b>Login failed</b>\n\n{html_escape(str(exc))}")

    async def _finish_login(
        self, user_id: int, chat_id: int, result: LoginResult
    ) -> None:
        if result.status == "password_required":
            state = self.conversations.get(user_id)
            if state:
                state.awaiting = "login_password"
            await self._screen(
                user_id,
                chat_id,
                "<b>Two-step verification</b>\n\nSend your Telegram two-step password. "
                "It is deleted after use and never stored.",
                back_close("menu:accounts"),
            )
            return
        restored = self._wizard_snapshots.pop(user_id, None)
        if restored is not None:
            restored.data["account_id"] = result.account_id
            self.conversations.set(user_id, restored)
            await self.sender.send_message(
                chat_id,
                f"Account <b>{html_escape(result.label or '')}</b> linked and selected.",
            )
            await self.wizard.show(user_id, chat_id, restored)
            return
        self.conversations.clear(user_id)
        await self._accounts(user_id, chat_id, 0)
        await self.sender.send_message(
            chat_id,
            f"Account <b>{html_escape(result.label or '')}</b> linked. "
            "It is now the active account if no other account was active.",
        )

    async def _status(self, user_id: int, chat_id: int) -> None:
        runtimes = self.engine.active_for_user(user_id)
        snapshots = [self.engine.snapshot(runtime) for runtime in runtimes]
        accounts = await self.repos.accounts.list(user_id)
        identities = {account["account_id"] for account in accounts}
        cooldowns = [
            doc
            for doc in await self.repos.floodwaits.active()
            if doc.get("scope") == "bot" or doc.get("identity") in identities
        ]
        info = dict(self.health())
        await self._screen(
            user_id,
            chat_id,
            fmt.status_text(snapshots, cooldowns, info),
            M(
                [
                    [B("Refresh", callback_data="menu:status")],
                    [B("Main menu", callback_data="menu:main")],
                ]
            ),
            allow_during_flood=True,
        )

    async def _skip(self, user_id: int, chat_id: int) -> None:
        runtimes = self.engine.active_for_user(user_id)
        if not runtimes:
            await self.sender.send_message(chat_id, "There is no active transfer to skip.")
            return
        target = runtimes[0]
        await self.engine.skip_current(target.run.run_id)
        await self.progress.refresh(user_id, chat_id)
        await self.sender.send_message(
            chat_id,
            f"Skipping the current item in Task {target.task_number}. "
            "A large in-flight transfer is interrupted rather than completed.",
        )

    async def _cancel(self, user_id: int, chat_id: int) -> None:
        state = self.conversations.get(user_id)
        if state and state.card_message_id and state.data.get("chat_id"):
            self._screens[user_id] = state.card_message_id
        shown = await self._screen(
            user_id, chat_id, "Cancelled the current input or wizard.",
            M([[B("Main menu", callback_data="menu:main")]]),
            allow_during_flood=True,
        )
        if shown:
            await self.accounts.cancel_login(user_id)
            self._wizard_snapshots.pop(user_id, None)
            self.conversations.clear(user_id)

    async def _jobs(self, user_id: int, chat_id: int, page: int) -> None:
        total = await self.repos.jobs.count(user_id)
        pages = max(1, (total + JOB_PAGE_SIZE - 1) // JOB_PAGE_SIZE)
        page = max(0, min(page, pages - 1))
        jobs = await self.repos.jobs.list(
            user_id, limit=JOB_PAGE_SIZE, offset=page * JOB_PAGE_SIZE
        )
        rows = jobs_list_buttons(jobs, page, pages)
        await self._screen(user_id, chat_id, fmt.jobs_text(jobs, page, pages), M(rows))

    async def _job_callback(
        self, user_id: int, chat_id: int, callback: Any, parts: list[str]
    ) -> None:
        action = parts[1] if len(parts) > 1 else ""
        if action == "noop":
            return
        if action == "page":
            await self._jobs(user_id, chat_id, int(parts[2]))
            return
        job_id = parts[2] if len(parts) > 2 else ""
        job = await self.repos.jobs.get(user_id, job_id)
        if not job:
            await self.sender.answer_callback(callback.id, "Job not found", alert=True)
            return
        if action == "view":
            await self._screen(
                user_id,
                chat_id,
                fmt.job_details_text(job),
                job_actions(job_id, bool(job.get("enabled"))),
            )
        elif action == "edit":
            try:
                config = TransferConfig.from_dict(job["config"])
                config.force_download_upload()
            except Exception as exc:
                await self.sender.answer_callback(callback.id, f"Invalid job: {exc}", alert=True)
                return
            await self.wizard.start_new(
                user_id, chat_id, job_id=job_id, config=config,
                message_id=self._screens.get(user_id),
            )
            state = self.conversations.get(user_id)
            if state and state.card_message_id:
                self._screens[user_id] = state.card_message_id
        elif action == "run":
            await self._run_job(user_id, chat_id, job)
        elif action == "delete":
            label = TransferConfig.from_dict(job["config"]).label
            await self._screen(
                user_id,
                chat_id,
                f"<b>Delete job?</b>\n\n{html_escape(label)}\n\nThis removes the saved configuration only.",
                confirm_delete_job(job_id),
            )
        elif action == "delete_yes":
            await self.repos.jobs.delete(user_id, job_id)
            await self._jobs(user_id, chat_id, 0)
        elif action == "toggle":
            enabled = not bool(job.get("enabled"))
            next_run = None
            config = TransferConfig.from_dict(job["config"])
            config.force_download_upload()
            if enabled and config.schedule:
                next_run = config.schedule.next_run_after(utcnow())
            await self.repos.jobs.save(
                user_id,
                config,
                job_id=job_id,
                next_run_at=next_run,
                enabled=enabled,
            )
            job = await self.repos.jobs.get(user_id, job_id)
            await self._screen(
                user_id,
                chat_id,
                fmt.job_details_text(job or {}),
                job_actions(job_id, enabled),
            )
        else:
            await self._jobs(user_id, chat_id, 0)

    async def _run_job(self, user_id: int, chat_id: int, job: dict[str, Any]) -> None:
        try:
            config = TransferConfig.from_dict(job["config"])
            config.force_download_upload()
            config.validate()
            if not await self.repos.accounts.get(user_id, config.account_id):
                raise ValueError("The linked account for this job is missing")
            run_id = await self.engine.start(
                config,
                user_id,
                report_chat_id=chat_id,
                job_id=job["job_id"],
                scope=job["job_id"],
            )
            await self.repos.jobs.note_result(job["job_id"], "running", run_id)
        except Exception as exc:
            await self.sender.send_message(
                chat_id,
                f"<b>Could not start this job</b>\n\n{html_escape(str(exc))}",
                allow_during_flood=self.sender.busy,
            )
            return
        await self.sender.send_message(
            chat_id,
            f"<b>Job queued</b>\n\nRun <code>{run_id[:8]}</code> is starting.",
        )

    async def _settings(self, user_id: int, chat_id: int) -> None:
        doc = await self.repos.settings.get(user_id)
        shown = await self._screen(
            user_id,
            chat_id,
            fmt.settings_text(doc, self.settings),
            settings_keyboard(doc, self.settings),
        )
        if shown:
            self.conversations.clear(user_id)

    async def _settings_callback(self, user_id: int, chat_id: int, action: str) -> None:
        if not action:
            await self._settings(user_id, chat_id)
            return
        if action.startswith("history:"):
            try:
                page = max(0, int(action.split(":", 1)[1]))
            except ValueError:
                page = 0
            await self._task_history(user_id, chat_id, page)
            return
        # Older messages can still carry the previous settings callbacks.
        if action.split(":", 1)[0] in {"quick_settings", "quick_caption", "quick_thumbnail"}:
            self.conversations.clear(user_id)
            doc = await self.repos.settings.get(user_id)
            error = ""
            parts = action.split(":")
            updates = {}
            try:
                if parts[0] == "quick_caption" and len(parts) > 1:
                    if len(parts) != 2 or parts[1] not in QUICK_CAPTION_MODES:
                        raise ValueError("Choose one of the caption options below.")
                    updates["quick_caption_mode"] = parts[1]
                elif parts[0] == "quick_settings" and len(parts) == 3 and parts[1] == "thumbnail":
                    if parts[2] not in {"preserve", "first_frame", "best_frame"}:
                        raise ValueError("Choose one of the thumbnail options below.")
                    updates["quick_thumbnail_mode"] = parts[2]
                    updates["quick_preserve_thumbnail"] = parts[2] == "preserve"
                    updates["quick_generate_thumbnail"] = True
                elif len(parts) > 1:
                    fields = {"preserve": "quick_preserve_thumbnail", "first_frame": "quick_generate_thumbnail"}
                    allowed = set(fields) if parts[0] == "quick_thumbnail" else {*fields, "original", "custom"}
                    if len(parts) != 3 or parts[1] not in allowed or parts[2] not in {"0", "1"}:
                        raise ValueError("Choose one of the switches below.")
                    field, enabled = parts[1], parts[2] == "1"
                    if field in fields:
                        updates[fields[field]] = enabled
                        updates["quick_thumbnail_mode"] = resolve_thumbnail_mode(
                            None,
                            preserve_thumbnail=bool(updates.get(
                                "quick_preserve_thumbnail",
                                doc.get("quick_preserve_thumbnail", True),
                            )),
                            generate_thumbnail=bool(updates.get(
                                "quick_generate_thumbnail",
                                doc.get("quick_generate_thumbnail", True),
                            )),
                        )
                    else:
                        original, saved = quick_caption_flags(doc)
                        if field == "original":
                            original = enabled
                        else:
                            saved = enabled
                        updates["quick_caption_mode"] = (
                            "append" if original and saved else "keep" if original else "replace" if saved else "remove"
                        )
                if "quick_caption_mode" in updates:
                    quick_caption_options({**doc, **updates})
                if updates:
                    await self.repos.settings.save(user_id, updates)
                    doc.update(updates)
            except ValueError as exc:
                error = html_escape(str(exc)) + "\n\n"
            await self._screen(user_id, chat_id,
                "<b>Batch / DW settings</b>\nFor /batch and /dw\n\n" + error
                + "<b>Captions</b>\n"
                "Keep original caption keeps the source caption. Use saved caption adds your saved text. "
                "With both On, the saved caption follows the original. With both Off, captions are removed.\n"
                "Set or edit the saved text using Custom caption in the main settings menu.\n"
                + f"Saved caption: <b>{'Set' if doc.get('custom_caption') else 'Not set'}</b>\n\n"
                + "<b>Thumbnails</b>\n"
                "Choose one: preserve the source thumbnail with a random best-frame fallback, "
                "use the first frame, or choose the sharpest of five random frames. "
                "The random option checks frames from different points in the video.\n\n"
                "These are the starting choices for /batch and /dw; each command asks before starting "
                "so you can change them for that run. Existing transfers keep their saved choices.",
                quick_settings_keyboard(doc))
            return
        if action == "caption_clear":
            await self.repos.settings.save(user_id, {"custom_caption": None})
            await self._settings(user_id, chat_id)
            return
        if action.startswith("delay:"):
            try:
                value = float(action.split(":", 1)[1])
                if not math.isfinite(value) or not 0 <= value <= 3600:
                    raise ValueError("Delay must be between 0 and 3600 seconds")
            except ValueError as exc:
                await self.sender.send_message(chat_id, html_escape(str(exc)))
                return
            await self.repos.settings.save(user_id, {"default_delay_seconds": value})
            await self._settings(user_id, chat_id)
            return
        if action.startswith("retry:"):
            value = parse_int(action.split(":", 1)[1], "Retry count", 0, 10)
            await self.repos.settings.save(user_id, {"retry_count": value})
            await self._settings(user_id, chat_id)
            return
        if action == "delay":
            choices = [0, .5, 1, 2, 3, 4, 5, 6, 8, 10, 15, 20, 30, 45, 60]
            rows = [[B(f"{value:g}s", callback_data=f"set:delay:{value}")] for value in choices]
            rows.append([B("Back to settings", callback_data="menu:settings")])
            await self._screen(user_id, chat_id, "<b>Default delay</b>\n\nChoose the pause between transferred messages.", M(rows))
            return
        if action == "retry":
            rows = [[B("Unlimited" if value == 0 else f"{value} times", callback_data=f"set:retry:{value}")] for value in range(0, 11)]
            rows.append([B("Back to settings", callback_data="menu:settings")])
            await self._screen(user_id, chat_id, "<b>Retry count</b>\n\nChoose how many times transient errors are retried.", M(rows))
            return
        state = ConversationState(name="settings", data={"chat_id": chat_id})
        prompts = {
            "caption": (
                "set_caption",
                "<b>Custom caption</b>\n\nSend HTML for the caption. Allowed tags: b, i, u, s, "
                "code, pre, a, blockquote, tg-spoiler. Only http, https, tg, and mailto links "
                "are accepted. Send a single dash (-) to remove the saved caption.",
            ),
            "delay": (
                "set_delay",
                "<b>Default delay</b>\n\nSend seconds between items (0–3600), for example 0.5.",
            ),
            "retry": (
                "set_retry",
                "<b>Retry count</b>\n\nSend how many times transient failures are retried (0–10).",
            ),
            "timezone": (
                "set_timezone",
                "<b>Timezone</b>\n\nSend an IANA timezone such as Europe/Berlin or UTC. "
                "Schedules are stored in UTC and displayed in this timezone.",
            ),
        }
        if action not in prompts:
            await self._settings(user_id, chat_id)
            return
        awaiting, text = prompts[action]
        state.awaiting = awaiting
        self.conversations.set(user_id, state)
        await self._screen(user_id, chat_id, text, back_close("menu:settings"))

    async def _task_history(self, user_id: int, chat_id: int, page: int = 0) -> None:
        page_size = 8
        total = await self.repos.runs.count_user(user_id)
        pages = max(1, (total + page_size - 1) // page_size)
        page = max(0, min(page, pages - 1))
        runs = await self.repos.runs.list_user(user_id, limit=page_size, offset=page * page_size)
        lines = [f"<b>Task History</b> · {page + 1}/{pages}", ""]
        for index, run in enumerate(runs, start=page * page_size + 1):
            mode = run.active_mode or run.config.mode.label
            started = run.started_at or run.created_at
            lines.extend([
                f"<b>Task {index} · {html_escape(run.config.label)}</b>",
                f"{html_escape(run.status.value.title())} · {html_escape(mode)} · {started.astimezone().strftime('%Y-%m-%d %H:%M')}",
                f"{html_escape(run.config.source.title)} → {html_escape(', '.join(d.label for d in run.config.destinations))}",
                "",
            ])
        if not runs:
            lines.append("No previous tasks yet.")
        rows = []
        nav = []
        if page > 0:
            nav.append(B("‹ Previous", callback_data=f"set:history:{page - 1}"))
        if pages > 1:
            nav.append(B(f"{page + 1}/{pages}", callback_data=f"set:history:{page}"))
        if page + 1 < pages:
            nav.append(B("Next ›", callback_data=f"set:history:{page + 1}"))
        if nav:
            rows.append(nav)
        rows.append([B("‹ Back to settings", callback_data="menu:settings")])
        await self._screen(user_id, chat_id, "\n".join(lines), M(rows))

    async def _settings_input(
        self, user_id: int, chat_id: int, state: ConversationState, text: str
    ) -> None:
        awaiting = state.awaiting
        state.awaiting = None
        try:
            if awaiting == "set_caption":
                raw = text.strip()
                if raw == "-":
                    await self.repos.settings.save(user_id, {"custom_caption": None})
                else:
                    caption = sanitize_custom_caption(raw)
                    if not caption:
                        raise ValueError("The caption is empty after sanitizing")
                    if not valid_caption_length(caption):
                        raise ValueError("Caption must be 1024 characters or fewer")
                    await self.repos.settings.save(user_id, {"custom_caption": caption})
            elif awaiting == "set_delay":
                value = float(text.strip())
                if not math.isfinite(value) or value < 0 or value > 3600:
                    raise ValueError("Delay must be between 0 and 3600 seconds")
                await self.repos.settings.save(user_id, {"default_delay_seconds": value})
            elif awaiting == "set_retry":
                value = parse_int(text, "Retry count", 0, 10)
                await self.repos.settings.save(user_id, {"retry_count": value})
            elif awaiting == "set_timezone":
                name = text.strip()
                try:
                    ZoneInfo(name)
                except (ZoneInfoNotFoundError, ValueError) as exc:
                    raise ValueError("Unknown timezone. Use an IANA name such as Europe/Berlin") from exc
                await self.repos.settings.save(user_id, {"timezone": name})
        except Exception as exc:
            state.awaiting = awaiting
            await self.sender.send_message(
                chat_id, f"<b>Setting not saved</b>\n\n{html_escape(str(exc))}"
            )
            return
        self.conversations.clear(user_id)
        await self._settings(user_id, chat_id)

    async def _cleanup_prompt(self, user_id: int, chat_id: int) -> None:
        count = await self.repos.dedup.count(user_id)
        await self._screen(
            user_id,
            chat_id,
            "<b>Reset deduplication</b>\n\n"
            f"Your account has <b>{count}</b> deduplication records. Removing them means "
            "previously transferred messages can be transferred again.\n\n"
            "Only your records are removed. This cannot be undone.",
            M(
                [
                    [B("Yes, clear my records", callback_data="cleanup:yes")],
                    [B("Cancel", callback_data="menu:main")],
                ]
            ),
        )

    async def _cleanup_callback(
        self, user_id: int, chat_id: int, callback: Any, action: str
    ) -> None:
        if action != "yes":
            await self._main_menu(user_id, chat_id)
            return
        removed = await self.repos.dedup.clear(user_id)
        await self._screen(
            user_id,
            chat_id,
            f"<b>Deduplication cleared</b>\n\nRemoved {removed} records.",
            M([[B("Main menu", callback_data="menu:main")]]),
        )

    async def _stats(self, user_id: int, chat_id: int) -> None:
        stats = await self.repos.stats.for_user(user_id)
        rows = [[B("Main menu", callback_data="menu:main")]]
        if self.access.is_admin(user_id):
            rows.insert(0, [B("Global statistics", callback_data="stats:global")])
        await self._screen(
            user_id,
            chat_id,
            fmt.stats_text(stats, "Your statistics"),
            M(rows),
        )

    async def _stats_callback(self, user_id: int, chat_id: int, action: str) -> None:
        if action == "global" and self.access.is_admin(user_id):
            stats = await self.repos.stats.global_stats()
            await self._screen(
                user_id,
                chat_id,
                fmt.stats_text(stats, "Global statistics"),
                M(
                    [
                        [B("My statistics", callback_data="stats:user")],
                        [B("Main menu", callback_data="menu:main")],
                    ]
                ),
            )
        else:
            await self._stats(user_id, chat_id)

    async def _progress_callback(
        self, user_id: int, chat_id: int, callback: Any, parts: list[str]
    ) -> None:
        action = parts[1] if len(parts) > 1 else ""
        run_id = parts[2] if len(parts) > 2 else ""
        snapshots = self.progress.active_snapshots(user_id)
        if action == "noop":
            await self.progress.refresh(user_id, chat_id)
            return
        if action in {"prev", "next"}:
            if snapshots:
                index = self._current_index(user_id, snapshots)
                delta = -1 if action == "prev" else 1
                index = max(0, min(len(snapshots) - 1, index + delta))
                self.progress.set_index(user_id, index)
            await self.progress.refresh(user_id, chat_id)
            return
        if action == "refresh":
            await self.progress.refresh(user_id, chat_id)
            return
        if action == "return":
            if callback.message and self._detail_screens.get(user_id) == callback.message.id:
                await self.sender.delete_message(chat_id, callback.message.id)
                self._detail_screens.pop(user_id, None)
            target_id = parts[2] if len(parts) > 2 else ""
            current = self.progress.active_snapshots(user_id)
            target_index = next(
                (index for index, item in enumerate(current) if item.run_id == target_id),
                None,
            )
            if target_index is not None:
                self.progress.set_index(user_id, target_index)
            await self.progress.refresh(user_id, chat_id)
            return
        if action == "details":
            snapshot = self.progress.get_snapshot(user_id, run_id)
            if not snapshot:
                await self.sender.answer_callback(
                    callback.id, "This task has finished. Check Task History in Settings.", alert=True
                )
                return
            page = int(parts[3]) if len(parts) > 3 else 0
            page_size = 8
            total_pages = max(1, (len(snapshot.skipped_items) + page_size - 1) // page_size)
            page = max(0, min(page, total_pages - 1))
            rows = []
            if total_pages > 1:
                rows.append(
                    [
                        B("Prev", callback_data=f"pg:details:{run_id}:{max(0, page - 1)}"),
                        B(f"{page + 1}/{total_pages}", callback_data=f"pg:details:{run_id}:{page}"),
                        B("Next", callback_data=f"pg:details:{run_id}:{min(total_pages - 1, page + 1)}"),
                    ]
                )
            rows.append([B("Back to progress", callback_data=f"pg:return:{run_id}")])
            text = fmt.task_details(snapshot, page, page_size)
            details_id = self._detail_screens.get(user_id)
            if not details_id or not await self.sender.edit_message_text(
                chat_id, details_id, text, reply_markup=M(rows)
            ):
                message = await self.sender.send_message(chat_id, text, reply_markup=M(rows))
                if message:
                    self._detail_screens[user_id] = message.id
            return
        if action == "pause_all":
            await self.engine.pause_all(user_id)
            await self.progress.refresh(user_id, chat_id)
            return
        if action == "resume_all":
            await self.engine.resume_all(user_id)
            await self.progress.refresh(user_id, chat_id)
            return
        runtime = self.engine.get_runtime(run_id)
        if not runtime or runtime.user_id != user_id:
            await self.sender.answer_callback(callback.id, "Task not found", alert=True)
            return
        if action == "pause":
            await self.engine.pause(run_id)
        elif action == "resume":
            await self.engine.resume(run_id)
        elif action == "skip":
            await self.engine.skip_current(run_id)
        elif action == "stop":
            await self.engine.stop(run_id)
        await self.progress.refresh(user_id, chat_id)

    def _current_index(self, user_id: int, snapshots: list[TaskSnapshot]) -> int:
        return max(0, min(self.progress.current_index(user_id), len(snapshots) - 1))

    async def _users(self, user_id: int, chat_id: int) -> None:
        users = await self.access.authorized_user_ids(limit=100)
        lines = ["<b>Authorized users</b>", ""]
        if not users:
            lines.append("No database-authorized users. Admins always have access.")
        for doc in users:
            lines.append(
                f"• <code>{doc['user_id']}</code>"
                + (f" since {doc.get('authorized_at')}" if doc.get("authorized_at") else "")
            )
        lines.append("")
        lines.append("Admins: " + ", ".join(str(value) for value in sorted(self.settings.admin_ids)))
        await self._screen(
            user_id,
            chat_id,
            "\n".join(lines),
            M(
                [
                    [B("Authorize user", callback_data="menu:authorize")],
                    [B("Admin", callback_data="menu:admin"), B("Main menu", callback_data="menu:main")],
                ]
            ),
        )

    async def _authorize(self, user_id: int, chat_id: int, args: list[str]) -> None:
        if not args:
            await self._screen(
                user_id,
                chat_id,
                "<b>Authorize a user</b>\n\nSend the numeric Telegram user ID.",
                back_close("menu:users"),
            )
            state = ConversationState(name="admin", data={"chat_id": chat_id})
            state.awaiting = "authorize"
            self.conversations.set(user_id, state)
            return
        target = parse_int(args[0], "User ID", 1)
        await self.repos.users.authorize(target, by=user_id)
        await self._users(user_id, chat_id)
        await self.sender.send_message(chat_id, f"User <code>{target}</code> authorized.")

    async def _revoke(self, user_id: int, chat_id: int, args: list[str]) -> None:
        if not args:
            await self._screen(
                user_id,
                chat_id,
                "<b>Revoke a user</b>\n\nSend the numeric Telegram user ID.",
                back_close("menu:users"),
            )
            state = ConversationState(name="admin", data={"chat_id": chat_id})
            state.awaiting = "revoke"
            self.conversations.set(user_id, state)
            return
        target = parse_int(args[0], "User ID", 1)
        await self._revoke_user(target, user_id)
        await self._users(user_id, chat_id)
        await self.sender.send_message(chat_id, f"User <code>{target}</code> revoked.")

    async def _revoke_user(self, target: int, by: int) -> None:
        await self.repos.users.revoke(target)
        for runtime in list(self.engine.active_for_user(target)):
            await self.engine.stop(runtime.run.run_id)
        await self.repos.jobs.disable_for_user(target, "Authorization revoked")
        log.info("revoked user authorization", extra={"user_id": target, "by": by})

    async def _admin_input(
        self, user_id: int, chat_id: int, state: ConversationState, text: str
    ) -> None:
        awaiting = state.awaiting
        state.awaiting = None
        try:
            target = parse_int(text, "User ID", 1)
        except Exception as exc:
            state.awaiting = awaiting
            await self.sender.send_message(chat_id, f"<b>Invalid user ID</b>\n\n{html_escape(str(exc))}")
            return
        if awaiting == "authorize":
            await self.repos.users.authorize(target, by=user_id)
            await self.sender.send_message(chat_id, f"User <code>{target}</code> authorized.")
        elif awaiting == "revoke":
            await self._revoke_user(target, user_id)
            await self.sender.send_message(chat_id, f"User <code>{target}</code> revoked.")
        self.conversations.clear(user_id)
        await self._users(user_id, chat_id)
