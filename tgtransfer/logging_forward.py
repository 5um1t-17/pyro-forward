from __future__ import annotations

import asyncio
import logging
from collections import deque
from typing import Any

from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.logging_setup import TerminalFormatter, sanitize_text
from tgtransfer.utils import html_escape, utcnow

log = logging.getLogger("tgtransfer.bot.logforward")


class ChannelLogHandler(logging.Handler):
    def __init__(self, queue: deque[str], level: int = logging.INFO):
        super().__init__(level)
        self.queue = queue

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if record.name.startswith("tgtransfer.bot.logforward"):
                return
            is_app_log = record.name.startswith("tgtransfer.")
            is_telegram_warning = record.name.startswith("pyrogram") and record.levelno >= logging.WARNING
            if not (is_app_log or is_telegram_warning):
                return
            formatter = self.formatter or TerminalFormatter(
                "%(asctime)s %(levelname)-7s %(name)s | %(message)s"
            )
            message = sanitize_text(formatter.format(record))[:1200]
            run_id = getattr(record, "run_id", None)
            if run_id and f"run_id={run_id}" not in message:
                message += f" run_id={run_id}"
            self.queue.append(message)
        except Exception:
            self.handleError(record)


class LogChannelForwarder:
    def __init__(
        self,
        settings: Any,
        sender: SafeBotSender,
        *,
        max_lines: int = 500,
        max_batch_chars: int = 3500,
    ):
        self.settings = settings
        self.sender = sender
        self.max_batch_chars = max_batch_chars
        self.queue: deque[str] = deque(maxlen=max_lines)
        self.handler = ChannelLogHandler(self.queue)
        self.handler.setFormatter(
            TerminalFormatter("%(asctime)s %(levelname)-7s %(name)s | %(message)s")
        )
        self._task: asyncio.Task | None = None
        self._closed = False
        self._sending = False

    def install(self) -> None:
        root = logging.getLogger()
        root.addHandler(self.handler)
        if self.settings.log_channel_id:
            self._task = asyncio.create_task(self._loop())

    async def _loop(self) -> None:
        while not self._closed:
            try:
                await asyncio.sleep(self.settings.log_forward_interval)
                await self.flush()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.debug("log forwarding cycle failed", exc_info=True)

    async def flush(self) -> None:
        if not self.settings.log_channel_id or not self.queue or self._sending:
            return
        if self.sender.busy:
            return
        self._sending = True
        try:
            chunks: list[str] = []
            current: list[str] = []
            length = 0
            while self.queue:
                line = self.queue.popleft()
                line = line[:800]
                if length + len(line) + 1 > self.max_batch_chars and current:
                    chunks.append("\n".join(current))
                    current = []
                    length = 0
                current.append(line)
                length += len(line) + 1
            if current:
                chunks.append("\n".join(current))
            for chunk in chunks[:5]:
                text = f"<pre>{html_escape(chunk)}</pre>"
                await self.sender.send_message(
                    self.settings.log_channel_id, text, disable_web_page_preview=False
                )
            if len(chunks) > 5:
                log.warning("log forwarding backlog truncated", extra={"chunks": len(chunks) - 5})
        finally:
            self._sending = False

    async def stop(self) -> None:
        self._closed = True
        if self._task and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        try:
            await self.flush()
        except Exception:
            pass
        logging.getLogger().removeHandler(self.handler)
