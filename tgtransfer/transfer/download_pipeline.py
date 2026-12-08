from __future__ import annotations

import asyncio
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Awaitable, Callable, Iterable

from tgtransfer.transfer.models import MessageRef


def media_key(message: MessageRef) -> tuple[int, int, int]:
    return message.chat_id, message.message_id, message.file_size


@dataclass
class PrefetchedDownload:
    message: MessageRef
    path: str
    task: asyncio.Task | None = None
    current: int = 0
    total: int = 0
    started_at: float = 0.0
    finished_at: float = 0.0
    retry_after: datetime | None = None
    status: str = "queued"
    error: str | None = None
    _report: Callable | None = None
    _changed: Callable[[], None] | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def progress(self, current: int, total: int) -> None:
        with self._lock:
            self.current, self.total = current, total
            if self._report:
                self._report(current, total)
            changed = self._changed
        if changed:
            changed()

    def attach(self, report: Callable) -> tuple[int, int, float, float]:
        with self._lock:
            self._report = report
            return self.current, self.total, self.started_at, self.finished_at

    def detach(self) -> None:
        with self._lock:
            self._report = None


class DownloadPipeline:
    """Bounded download lookahead; only the caller performs ordered uploads."""

    def __init__(self, messages: Iterable[MessageRef], workers: int,
                 path_for: Callable[[MessageRef], str],
                 download: Callable[[PrefetchedDownload], Awaitable[None]],
                 cleanup: Callable[[str], None],
                 on_change: Callable[[], None] | None = None):
        self.workers = workers
        self._messages = iter(message for message in messages if message.has_media)
        self._path_for = path_for
        self._download = download
        self._cleanup = cleanup
        self._on_change = on_change
        self._slots = asyncio.Semaphore(workers)
        self._entries: dict[tuple[int, int, int], PrefetchedDownload] = {}
        self._claimed: dict[tuple[int, int, int], PrefetchedDownload] = {}
        self._exhausted = False
        self._retired: set[tuple[int, int]] = set()

    def start(self) -> None:
        # The current item plus at most `workers` upcoming media files.
        self._fill(self.workers + 1)

    def _fill(self, limit: int) -> None:
        while not self._exhausted and len(self._entries) < limit:
            message = next(self._messages, None)
            if message is None:
                self._exhausted = True
                break
            if (message.chat_id, message.message_id) in self._retired:
                continue
            entry = PrefetchedDownload(message, self._path_for(message), total=message.file_size)
            entry._changed = self._on_change
            self._entries[media_key(message)] = entry
            entry.task = asyncio.create_task(self._run(entry))
        self._changed()

    def _changed(self) -> None:
        if self._on_change:
            self._on_change()

    def items(self) -> list[PrefetchedDownload]:
        entries = list(self._entries.values()) + list(self._claimed.values())
        return sorted(entries, key=lambda entry: entry.message.message_id)

    async def skip_message(self, message_id: int) -> bool:
        matches = [
            (key, entry)
            for key, entry in self._entries.items()
            if entry.message.message_id == message_id
        ]
        if not matches:
            return False
        entries = []
        for key, entry in matches:
            self._entries.pop(key, None)
            self._retired.add(key[:2])
            entry.status = "skipped"
            entries.append(entry)
        self._changed()
        await self._dispose(entries)
        self._fill(self.workers)
        return True

    async def _run(self, entry: PrefetchedDownload) -> None:
        entry.status = "waiting"
        self._changed()
        try:
            async with self._slots:
                entry.status = "starting"
                self._changed()
                await self._download(entry)
            entry.status = "ready"
            if entry.total:
                entry.current = entry.total
        except asyncio.CancelledError:
            entry.status = "skipped" if (entry.message.chat_id, entry.message.message_id) in self._retired else "cancelled"
            raise
        except Exception as exc:
            entry.status = "failed"
            entry.error = str(exc) or type(exc).__name__
            raise
        finally:
            entry.finished_at = time.monotonic()
            self._changed()

    def take(self, message: MessageRef) -> PrefetchedDownload | None:
        key = media_key(message)
        entry = self._entries.pop(key, None)
        if entry:
            self._claimed[key] = entry
        self._fill(self.workers)
        return entry

    def release(self, entry: PrefetchedDownload) -> None:
        entry.detach()
        self._claimed.pop(media_key(entry.message), None)

    async def discard(self, messages: list[MessageRef]) -> None:
        ids = {(message.chat_id, message.message_id) for message in messages}
        self._retired.update(ids)
        entries = [entry for key, entry in self._entries.items() if key[:2] in ids]
        for entry in entries:
            self._entries.pop(media_key(entry.message), None)
            self._retired.add((entry.message.chat_id, entry.message.message_id))
            entry.status = "skipped"
        await self._dispose(entries)
        self._fill(self.workers)

    async def _dispose(self, entries: list[PrefetchedDownload]) -> None:
        for entry in entries:
            entry.detach()
            if entry.task and not entry.task.done():
                entry.task.cancel()
        await asyncio.gather(*(entry.task for entry in entries if entry.task), return_exceptions=True)
        for entry in entries:
            self._cleanup(entry.path)

    async def close(self) -> None:
        self._exhausted = True
        entries = list(self._entries.values()) + list(self._claimed.values())
        self._entries.clear()
        self._claimed.clear()
        await self._dispose(entries)
