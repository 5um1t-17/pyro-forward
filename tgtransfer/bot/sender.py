from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

from pyrogram import errors
from pyrogram.enums import ParseMode
from pyrogram.types import Message

from tgtransfer.bot.icons import button_style_matrix
from tgtransfer.bot.rich_messages import BotApiError, TelegramRichMessages
from tgtransfer.db.repositories import Repositories
from tgtransfer.utils import utcnow

log = logging.getLogger("tgtransfer.bot.sender")


class SafeBotSender:
    def __init__(
        self,
        client: Any,
        repos: Repositories,
        min_interval: float = 0.5,
        *,
        rich_messages: TelegramRichMessages | None = None,
    ):
        self.client = client
        self.repos = repos
        self.min_interval = max(0.2, min_interval)
        self._lock = asyncio.Lock()
        self._last_request = 0.0
        self._last_chat_edit: dict[int, float] = {}
        self._last_callback_answer = 0.0
        self._last_flood_bypass = 0.0
        self.floodwait_until: datetime | None = None
        self._keyboard_styles: dict[tuple[int, int], tuple[tuple[Any, ...], ...]] = {}
        self.rich_messages = rich_messages
        self._rich_message_ids: set[tuple[int, int]] = set()

    def button_styles(self, chat_id: int, message_id: int):
        return self._keyboard_styles.get((int(chat_id), int(message_id)))

    def _remember_keyboard_styles(self, chat_id: int, message_id: int, reply_markup: Any) -> None:
        key = (int(chat_id), int(message_id))
        styles = button_style_matrix(reply_markup)
        if styles:
            self._keyboard_styles[key] = styles
        else:
            self._keyboard_styles.pop(key, None)

    @property
    def busy(self) -> bool:
        return bool(self.floodwait_until and self.floodwait_until > utcnow())

    async def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_markup: Any = None,
        disable_web_page_preview: bool = True,
        allow_during_flood: bool = False,
    ) -> Message | None:
        async with self._lock:
            if not self._may_request_during_flood(allow_during_flood):
                log.debug("bot send suppressed during active FloodWait", extra={"chat_id": chat_id})
                return None
            await self._throttle()
            try:
                if reply_markup is not None and self.rich_messages and self.rich_messages.enabled:
                    try:
                        result = await self.rich_messages.send_rich_message(chat_id, text, reply_markup)
                        message_id = int(result["message_id"])
                        self._rich_message_ids.add((int(chat_id), message_id))
                        self._remember_keyboard_styles(chat_id, message_id, reply_markup)
                        return SimpleNamespace(
                            id=message_id,
                            chat=SimpleNamespace(id=int(chat_id), type="private"),
                        )
                    except BotApiError as exc:
                        if exc.retry_after:
                            await self._note_floodwait(SimpleNamespace(value=exc.retry_after))
                        log.warning("Rich Message send failed, using standard inline keyboard: %s", exc)
                    except Exception:
                        log.warning("Rich Message transport unavailable, using standard inline keyboard", exc_info=True)
                message = await self.client.send_message(
                    chat_id,
                    text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=reply_markup,
                    disable_web_page_preview=disable_web_page_preview,
                )
                if message:
                    self._remember_keyboard_styles(chat_id, message.id, reply_markup)
                return message
            except errors.MessageNotModified:
                return None
            except errors.FloodWait as exc:
                await self._note_floodwait(exc)
                return None
            except (errors.ChatWriteForbidden, errors.UserIsBlocked, errors.PeerIdInvalid):
                log.warning("bot cannot send to chat", extra={"chat_id": chat_id})
                return None
            except Exception:
                log.exception("bot send_message failed", extra={"chat_id": chat_id})
                return None

    async def send_media(self, chat_id: int, *, file_id=None, media=None, caption=""):
        """Send an attachment response with the same bot pacing and cooldown."""
        async with self._lock:
            if not self._may_request_during_flood(False):
                return None
            await self._throttle()
            try:
                if media is not None:
                    return await self.client.send_media_group(chat_id, media)
                return await self.client.send_cached_media(chat_id, file_id, caption=caption, parse_mode=ParseMode.HTML)
            except errors.FloodWait as exc:
                await self._note_floodwait(exc)
            except Exception:
                log.warning("direct media reply failed", exc_info=True)
            return None

    async def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: Any = None,
        allow_during_flood: bool = False,
    ) -> bool:
        async with self._lock:
            if not self._may_request_during_flood(allow_during_flood):
                log.debug("bot edit suppressed during active FloodWait", extra={"chat_id": chat_id})
                return False
            # Enforce at least 1.5s between edits in the exact same chat
            loop = asyncio.get_running_loop()
            now = loop.time()
            last_edit = self._last_chat_edit.get(chat_id, 0.0)
            chat_wait = 1.5 - (now - last_edit)
            if chat_wait > 0:
                await asyncio.sleep(chat_wait)
            await self._throttle()
            self._last_chat_edit[chat_id] = loop.time()
            try:
                rich_key = (int(chat_id), int(message_id))
                if self.rich_messages and self.rich_messages.enabled and (reply_markup is not None or rich_key in self._rich_message_ids):
                    try:
                        await self.rich_messages.edit_rich_message(
                            chat_id, message_id, text, reply_markup
                        )
                        self._remember_keyboard_styles(chat_id, message_id, reply_markup)
                        return True
                    except BotApiError as exc:
                        if exc.retry_after:
                            await self._note_floodwait(SimpleNamespace(value=exc.retry_after))
                        log.warning("Rich Message edit failed, using standard message edit: %s", exc)
                    except Exception:
                        log.warning("Rich Message edit transport unavailable, using standard message edit", exc_info=True)
                await self.client.edit_message_text(
                    chat_id,
                    message_id,
                    text,
                    parse_mode=ParseMode.HTML,
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                )
                self._remember_keyboard_styles(chat_id, message_id, reply_markup)
                return True
            except errors.MessageNotModified:
                return True
            except errors.FloodWait as exc:
                await self._note_floodwait(exc)
                return False
            except errors.MessageIdInvalid:
                return False
            except Exception:
                log.debug("bot edit_message_text failed", exc_info=True)
                return False

    async def delete_message(self, chat_id: int, message_id: int) -> bool:
        async with self._lock:
            if not self._may_request_during_flood(False):
                return False
            await self._throttle()
            try:
                rich_key = (int(chat_id), int(message_id))
                if self.rich_messages and self.rich_messages.enabled and rich_key in self._rich_message_ids:
                    try:
                        deleted = await self.rich_messages.delete_message(chat_id, message_id)
                        self._rich_message_ids.discard(rich_key)
                        self._keyboard_styles.pop(rich_key, None)
                        return deleted
                    except BotApiError as exc:
                        if exc.retry_after:
                            await self._note_floodwait(SimpleNamespace(value=exc.retry_after))
                        log.warning("Rich Message delete failed, trying MTProto delete: %s", exc)
                    except Exception:
                        log.warning("Rich Message delete transport unavailable, trying MTProto delete", exc_info=True)
                await self.client.delete_messages(chat_id, message_id)
                return True
            except errors.FloodWait as exc:
                await self._note_floodwait(exc)
                return False
            except Exception:
                return False

    async def answer_callback(
        self, callback_id: str, text: str | None = None, *, alert: bool = False
    ) -> None:
        async with self._lock:
            if not self._may_request_during_flood(False):
                return
            loop = asyncio.get_running_loop()
            callback_wait = 0.2 - (loop.time() - self._last_callback_answer)
            if callback_wait > 0:
                await asyncio.sleep(callback_wait)
            self._last_callback_answer = loop.time()
            try:
                if self.rich_messages and self.rich_messages.enabled and self.rich_messages.is_rich_callback(str(callback_id)):
                    await self.rich_messages.answer_callback(str(callback_id), text, alert)
                    return
                await self.client.answer_callback_query(
                    callback_id, text, show_alert=alert
                )
            except BotApiError as exc:
                if exc.retry_after:
                    await self._note_floodwait(SimpleNamespace(value=exc.retry_after))
                log.debug("callback answer failed", exc_info=True)
            except errors.FloodWait as exc:
                await self._note_floodwait(exc)
            except Exception:
                pass

    async def _throttle(self) -> None:
        loop = asyncio.get_running_loop()
        now = loop.time()
        wait = self.min_interval - (now - self._last_request)
        if wait > 0:
            await asyncio.sleep(wait)
        self._last_request = loop.time()

    def _may_request_during_flood(self, allow_during_flood: bool) -> bool:
        if not self.busy:
            return True
        if not allow_during_flood:
            return False
        # Allow occasional deliberate /status refreshes while a cooldown is active.
        loop = asyncio.get_running_loop()
        if loop.time() - self._last_flood_bypass < 3.0:
            return False
        self._last_flood_bypass = loop.time()
        log.info(
            "allowing one explicit bot request during FloodWait",
            extra={"remaining_seconds": int((self.floodwait_until - utcnow()).total_seconds())},
        )
        return True

    async def _note_floodwait(self, exc: errors.FloodWait) -> None:
        seconds = int(getattr(exc, "value", 1) or 1)
        until = utcnow() + timedelta(seconds=seconds)
        try:
            persisted_until = await self.repos.floodwaits.set("bot", "bot", seconds, "bot API")
            if persisted_until > until:
                until = persisted_until
        except Exception:
            pass
        self.floodwait_until = max(self.floodwait_until, until) if self.floodwait_until else until
        remaining = max(0, int((self.floodwait_until - utcnow()).total_seconds() + 0.999))
        expires_at = self.floodwait_until.astimezone().isoformat(timespec="seconds")
        log.warning(
            "bot FloodWait active: wait=%ss remaining=%ss expires_at=%s",
            seconds,
            remaining,
            expires_at,
        )

    async def recover_cooldown(self) -> None:
        doc = await self.repos.floodwaits.get("bot", "bot")
        if doc and doc.get("until"):
            self.floodwait_until = doc["until"]
            remaining = max(0, int((self.floodwait_until - utcnow()).total_seconds() + 0.999))
            expires_at = self.floodwait_until.astimezone().isoformat(timespec="seconds")
            log.warning(
                "Recovered active bot FloodWait: remaining=%ss expires_at=%s",
                remaining,
                expires_at,
            )
