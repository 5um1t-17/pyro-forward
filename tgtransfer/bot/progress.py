from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from dataclasses import replace

from tgtransfer.bot import format as fmt
from tgtransfer.bot.retry_reports import selectable_items, retryable_ids
from tgtransfer.bot.keyboards import task_card_keyboard
from tgtransfer.bot.icons import button as B, markup as M
from tgtransfer.bot.sender import SafeBotSender
from tgtransfer.db.repositories import Repositories
from tgtransfer.transfer.models import RunStatus, TaskSnapshot
from tgtransfer.utils import html_escape, progress_bar

log = logging.getLogger("tgtransfer.bot.progress")


@dataclass
class _UserCard:
    chat_id: int
    message_id: int | None = None
    index: int = 0
    pending: asyncio.Task | None = None
    last_edit: float = 0.0
    last_text: str = ""


@dataclass
class _PendingReport:
    snapshot: TaskSnapshot
    messages: list[str]
    next_message: int = 0


class ProgressSink:
    def __init__(
        self,
        sender: SafeBotSender,
        repos: Repositories,
        *,
        interval: float = 3.0,
    ):
        self.sender = sender
        self.repos = repos
        self.interval = interval
        self._active: dict[int, dict[str, TaskSnapshot]] = {}
        self._cards: dict[int, _UserCard] = {}
        self._snapshot_times: dict[tuple[int, str], float] = {}
        self._ticker: asyncio.Task | None = None
        self._lock = asyncio.Lock()
        self._report_lock = asyncio.Lock()
        self._pending_reports: dict[str, _PendingReport] = {}
        self._closed = False

    def active_snapshots(self, user_id: int) -> list[TaskSnapshot]:
        entries = self._active.get(user_id, {})
        return sorted(entries.values(), key=lambda item: item.task_number)

    def get_snapshot(self, user_id: int, run_id: str) -> TaskSnapshot | None:
        return self._active.get(user_id, {}).get(run_id)

    def set_index(self, user_id: int, index: int) -> None:
        card = self._cards.get(user_id)
        if card:
            card.index = index

    def current_index(self, user_id: int) -> int:
        card = self._cards.get(user_id)
        return card.index if card else 0

    async def refresh(self, user_id: int, chat_id: int | None = None) -> None:
        card = self._cards.get(user_id)
        if card is None and chat_id:
            card = _UserCard(chat_id=chat_id)
            self._cards[user_id] = card
        if card:
            await self._refresh_card(user_id, force=True, empty_text=None)

    async def update(self, snapshot: TaskSnapshot) -> None:
        if self._closed:
            return
        user_id = snapshot.user_id
        entries = self._active.setdefault(user_id, {})
        entries[snapshot.run_id] = snapshot
        self._snapshot_times[(user_id, snapshot.run_id)] = time.monotonic()
        if self._ticker is None or self._ticker.done():
            self._ticker = asyncio.create_task(self._heartbeat())
        card = self._cards.setdefault(
            user_id,
            _UserCard(chat_id=snapshot.report_chat_id or user_id),
        )
        if card.index >= len(entries):
            card.index = max(0, len(entries) - 1)
        await self._schedule_card(user_id, card)

    async def final(self, snapshot: TaskSnapshot, report: str | list[str]) -> None:
        user_id = snapshot.user_id
        entries = self._active.get(user_id)
        if entries:
            entries.pop(snapshot.run_id, None)
            self._snapshot_times.pop((user_id, snapshot.run_id), None)
            if not entries:
                self._active.pop(user_id, None)
        card = self._cards.get(user_id)
        if card:
            if card.index >= len(entries or {}):
                card.index = max(0, len(entries or {}) - 1)
        await self.send_report(snapshot, report)
        await self._refresh_card(user_id, force=True, empty_text=self._pending_report_text(user_id))
        await self._note_job_result(snapshot)

    async def send_report(self, snapshot: TaskSnapshot, report: str | list[str]) -> None:
        messages = [report] if isinstance(report, str) else list(report)
        if not messages:
            return
        self._pending_reports[snapshot.run_id] = _PendingReport(snapshot, messages)
        await self._flush_reports()
        if self._pending_reports and (self._ticker is None or self._ticker.done()):
            self._ticker = asyncio.create_task(self._heartbeat())

    async def _flush_reports(self) -> None:
        if self.sender.busy:
            return
        async with self._report_lock:
            for run_id, pending in list(self._pending_reports.items()):
                while pending.next_message < len(pending.messages):
                    message = await self.sender.send_message(
                        pending.snapshot.report_chat_id or pending.snapshot.user_id,
                        pending.messages[pending.next_message],
                        reply_markup=M([
                            *([[B("Continue transfer", callback_data=f"report:continue:{run_id}")]]
                              if pending.snapshot.status in {RunStatus.CANCELLED, RunStatus.INTERRUPTED, RunStatus.FAILED} else []),
                            *([[B("Retry retryable", callback_data=f"retry:auto:{run_id}")]] if retryable_ids(pending.snapshot.skipped_items) else []),
                            *([[B("Select messages to retry", callback_data=f"retry:select:{run_id}")]] if selectable_items(pending.snapshot.skipped_items) else []),
                            [B("Save as job", callback_data=f"report:save:{run_id}")],
                            [B("Main menu", callback_data="menu:main")],
                            [B("Close", callback_data="menu:close")],
                        ], style_scope=f"report:{run_id}:{pending.next_message}") if pending.next_message == 0 else None,
                    )
                    if not message:
                        break
                    pending.next_message += 1
                if pending.next_message == len(pending.messages):
                    self._pending_reports.pop(run_id, None)

    def _pending_report_text(self, user_id: int) -> str | None:
        reports = [
            pending.messages[pending.next_message]
            for pending in self._pending_reports.values()
            if pending.snapshot.user_id == user_id
            and pending.next_message < len(pending.messages)
        ]
        return reports[-1] if reports else None

    async def notice(self, user_id: int, chat_id: int, text: str) -> None:
        await self.sender.send_message(chat_id or user_id, text)

    async def _schedule_card(self, user_id: int, card: _UserCard) -> None:
        if card.pending and not card.pending.done():
            return
        delay = max(0.0, self.interval - (time.monotonic() - card.last_edit))
        card.pending = asyncio.create_task(self._delayed_refresh(user_id, delay))

    async def _delayed_refresh(self, user_id: int, delay: float) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
            await self._refresh_card(user_id, force=False, empty_text=None)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.debug("progress card refresh failed", exc_info=True)

    async def _refresh_card(
        self,
        user_id: int,
        *,
        force: bool,
        empty_text: str | None,
    ) -> None:
        if self._closed and not force:
            return
        if self.sender.busy:
            return
        async with self._lock:
            card = self._cards.get(user_id)
            if not card:
                return
            snapshots = self.active_snapshots(user_id)
            now = time.monotonic()
            refreshed_snapshots = []
            for snapshot in snapshots:
                age = max(
                    0.0,
                    now - self._snapshot_times.get((user_id, snapshot.run_id), now),
                )
                download_active = snapshot.download_total > snapshot.download_current
                upload_active = snapshot.upload_total > snapshot.upload_current
                refreshed_snapshots.append(
                    replace(
                        snapshot,
                        elapsed_seconds=snapshot.elapsed_seconds + age,
                        download_speed_bps=(
                            0.0 if download_active and age > 5.0 else snapshot.download_speed_bps
                        ),
                        upload_speed_bps=(
                            0.0 if upload_active and age > 5.0 else snapshot.upload_speed_bps
                        ),
                        download_elapsed_seconds=(
                            snapshot.download_elapsed_seconds + age
                            if download_active else snapshot.download_elapsed_seconds
                        ),
                        upload_elapsed_seconds=(
                            snapshot.upload_elapsed_seconds + age
                            if upload_active else snapshot.upload_elapsed_seconds
                        ),
                    )
                )
            snapshots = refreshed_snapshots
            keyboard = None
            if snapshots:
                card.index = max(0, min(card.index, len(snapshots) - 1))
                text = fmt.task_card(snapshots[card.index], card.index, len(snapshots))
                keyboard = task_card_keyboard(
                    snapshots[card.index].run_id,
                    index=card.index,
                    total=len(snapshots),
                    paused=snapshots[card.index].paused,
                    multiple=len(snapshots) > 1,
                )
            elif empty_text or self._pending_report_text(user_id):
                text = empty_text or self._pending_report_text(user_id)
            else:
                if card.message_id:
                    await self.sender.delete_message(card.chat_id, card.message_id)
                card.message_id = None
                card.last_text = ""
                return
            if text == card.last_text:
                return
            if card.last_edit and time.monotonic() - card.last_edit < self.interval:
                await self._schedule_card(user_id, card)
                return
            if card.message_id:
                ok = await self.sender.edit_message_text(
                    card.chat_id, card.message_id, text, reply_markup=keyboard
                )
                if not ok:
                    if self.sender.busy:
                        return
                    message = await self.sender.send_message(
                        card.chat_id, text, reply_markup=keyboard
                    )
                    if message:
                        card.message_id = message.id
                    else:
                        # Both edit and send failed — preserve old card state.
                        # Heartbeat will retry on the next tick.
                        return
            else:
                message = await self.sender.send_message(
                    card.chat_id, text, reply_markup=keyboard
                )
                if message:
                    card.message_id = message.id
            card.last_edit = time.monotonic()
            card.last_text = text

    async def _note_job_result(self, snapshot: TaskSnapshot) -> None:
        try:
            run = await self.repos.runs.get(snapshot.run_id)
            if run and run.job_id:
                await self.repos.jobs.note_result(
                    run.job_id, snapshot.status.value, snapshot.run_id
                )
        except Exception:
            log.debug("could not record job result", exc_info=True)

    async def _heartbeat(self) -> None:
        """Keep active cards fresh during slow Telegram fetches and transfers."""
        try:
            while not self._closed and (
                self._active
                or self._pending_reports
            ):
                await asyncio.sleep(max(0.5, self.interval))
                users = set(self._active) | {
                    pending.snapshot.user_id for pending in self._pending_reports.values()
                }
                await self._flush_reports()
                for user_id in users:
                    await self._refresh_card(
                        user_id, force=False, empty_text=self._pending_report_text(user_id)
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.debug("progress card heartbeat failed", exc_info=True)

    async def shutdown(self) -> None:
        self._closed = True
        if self._ticker and not self._ticker.done():
            self._ticker.cancel()
            await asyncio.gather(self._ticker, return_exceptions=True)
        for card in self._cards.values():
            if card.pending and not card.pending.done():
                card.pending.cancel()
        for card in self._cards.values():
            if card.pending:
                await asyncio.gather(card.pending, return_exceptions=True)
        self._cards.clear()
        self._active.clear()
        self._snapshot_times.clear()
        self._pending_reports.clear()
