from __future__ import annotations

import asyncio
import html
import logging
from types import SimpleNamespace
from typing import Any, Awaitable, Callable

import aiohttp

log = logging.getLogger("tgtransfer.bot.rich_messages")


class BotApiError(RuntimeError):
    def __init__(self, method: str, description: str, retry_after: int | None = None):
        super().__init__(f"Telegram Bot API {method} failed: {description}")
        self.method = method
        self.description = description
        self.retry_after = retry_after


class TelegramRichMessages:
    """Bot API transport for Rich Messages and their callback updates."""

    def __init__(self, token: str):
        self.base_url = f"https://api.telegram.org/bot{token}"
        self._session: aiohttp.ClientSession | None = None
        self._callback_ids: set[str] = set()
        self.enabled = False

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=45, connect=10, sock_read=40)
            self._session = aiohttp.ClientSession(timeout=timeout)
        return self._session

    async def request(self, method: str, payload: dict[str, Any]) -> Any:
        session = await self._get_session()
        async with session.post(f"{self.base_url}/{method}", json=payload) as response:
            result = await response.json(content_type=None)
        if not result.get("ok"):
            params = result.get("parameters") or {}
            raise BotApiError(
                method,
                str(result.get("description", "unknown error")),
                int(params["retry_after"]) if params.get("retry_after") else None,
            )
        return result.get("result")

    async def prepare(self) -> bool:
        """Enable rich buttons only when Bot API callback polling is available."""
        try:
            webhook = await self.request("getWebhookInfo", {})
        except Exception:
            log.warning("Bot API unavailable, keeping standard inline buttons", exc_info=True)
            return False
        if webhook.get("url"):
            log.warning("Bot API webhook is configured, keeping standard inline buttons")
            return False
        self.enabled = True
        log.info("Telegram Rich Messages enabled")
        return True

    @staticmethod
    def rich_html(text: str, reply_markup: Any = None) -> str:
        body = (text or " ").replace("\r\n", "\n").replace("\r", "\n")
        body = body.replace("\n", "<br/>")
        pieces = [f"<p>{body}</p>"]
        rows = getattr(reply_markup, "inline_keyboard", None) or ()
        keyboard_rows = []

        def full_width(button: Any) -> bool:
            label = str(getattr(button, "text", "Button")).strip()
            callback_data = str(getattr(button, "callback_data", "") or "")
            return (
                label.casefold() in {"close", "❌ close", "cancel"}
                or len(label) > 24
                or callback_data.endswith(":noop")
            )

        def append_group(buttons: list[Any]) -> None:
            rendered = []
            for button in buttons:
                raw_label = str(getattr(button, "text", "Button")).strip()
                # Rich Message rows expose no gap field, so en spaces provide
                # a wider visual inset between paired button pills.
                label = html.escape(f"\u2002\u2002{raw_label}\u2002\u2002", quote=False)
                callback_data = getattr(button, "callback_data", None)
                url = getattr(button, "url", None)
                if callback_data is not None:
                    kind, attr_name, value = "callback_data", "data", callback_data
                elif url:
                    kind, attr_name, value = "url", "url", url
                else:
                    log.warning("skipping unsupported rich-message button", extra={"label": label[:40]})
                    continue
                style = getattr(button, "style", None)
                style_name = getattr(style, "name", None) or getattr(style, "value", None) or style
                style_attr = f' style="{html.escape(str(style_name).casefold(), quote=True)}"' if style_name else ""
                value_attr = html.escape(str(value), quote=True)
                rendered.append(
                    f'<tg-button type="{kind}"{style_attr} {attr_name}="{value_attr}">{label}</tg-button>'
                )
            if rendered:
                keyboard_rows.append(
                    '<tg-button-row align="center">' + " ".join(rendered) + "</tg-button-row>"
                )

        pending: list[Any] = []

        def flush_pending() -> None:
            while pending:
                append_group(pending[:2])
                del pending[:2]

        for row in rows:
            if len(row) > 1 and all(not full_width(button) for button in row):
                flush_pending()
                for start in range(0, len(row), 2):
                    group = list(row[start:start + 2])
                    if len(group) == 1 and not full_width(group[0]):
                        pending.extend(group)
                    else:
                        append_group(group)
            else:
                for button in row:
                    if full_width(button):
                        flush_pending()
                        append_group([button])
                    else:
                        pending.append(button)
                        if len(pending) == 2:
                            flush_pending()
        flush_pending()
        if keyboard_rows:
            pieces.append("<hr/>")
            pieces.extend(keyboard_rows)
        return "".join(pieces)

    async def send_rich_message(self, chat_id: int, text: str, reply_markup: Any) -> dict[str, Any]:
        return await self.request(
            "sendRichMessage",
            {"chat_id": chat_id, "rich_message": {"html": self.rich_html(text, reply_markup)}},
        )

    async def edit_rich_message(
        self, chat_id: int, message_id: int, text: str, reply_markup: Any = None
    ) -> Any:
        return await self.request(
            "editMessageText",
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "rich_message": {"html": self.rich_html(text, reply_markup)},
            },
        )

    async def delete_message(self, chat_id: int, message_id: int) -> bool:
        return bool(await self.request("deleteMessage", {"chat_id": chat_id, "message_id": message_id}))

    async def answer_callback(self, callback_id: str, text: str | None = None, alert: bool = False) -> None:
        payload: dict[str, Any] = {"callback_query_id": callback_id, "show_alert": alert}
        if text:
            payload["text"] = text[:200]
        try:
            await self.request("answerCallbackQuery", payload)
        finally:
            self._callback_ids.discard(str(callback_id))

    def is_rich_callback(self, callback_id: str) -> bool:
        return str(callback_id) in self._callback_ids

    async def poll_callbacks(
        self,
        handler: Callable[[Any, Any], Awaitable[None]],
        stop_event: asyncio.Event,
    ) -> None:
        offset: int | None = None
        delay = 2.0
        while not stop_event.is_set():
            try:
                payload: dict[str, Any] = {"timeout": 30, "allowed_updates": ["callback_query"]}
                if offset is not None:
                    payload["offset"] = offset
                updates = await self.request("getUpdates", payload)
                delay = 2.0
                for update in updates or []:
                    offset = int(update["update_id"]) + 1
                    raw = update.get("callback_query")
                    if not raw:
                        continue
                    self._callback_ids.add(str(raw["id"]))
                    message_data = raw.get("message") or {}
                    chat_data = message_data.get("chat") or {}
                    user_data = raw.get("from") or {}
                    if chat_data.get("type") != "private":
                        await self.answer_callback(str(raw["id"]), "Use the bot in its private chat.", alert=True)
                        continue
                    message = SimpleNamespace(
                        id=message_data.get("message_id"),
                        chat=SimpleNamespace(id=chat_data.get("id"), type="private"),
                        reply_markup=None,
                    )
                    user = SimpleNamespace(
                        id=user_data.get("id"),
                        first_name=user_data.get("first_name", ""),
                        username=user_data.get("username"),
                    )
                    callback = SimpleNamespace(
                        id=str(raw["id"]),
                        data=raw.get("data", ""),
                        from_user=user,
                        message=message,
                    )
                    await handler(None, callback)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Rich Message callback polling failed: %s", exc)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
                delay = min(delay * 2, 30.0)

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
