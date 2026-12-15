from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from html import escape

from tgtransfer.bot.icons import button as B, markup as M
from tgtransfer.bot.retry_reports import retryable_ids

from tgtransfer.transfer.models import RunStatus, TaskSnapshot
from tgtransfer.utils import format_bytes, format_duration, html_escape, message_link, progress_bar

log = logging.getLogger("tgtransfer.bot.saved_progress")


def compact_card(
    snapshot: TaskSnapshot,
    parallel_items: list[dict] | None = None,
    selected_message_id: int | None = None,
) -> tuple[str, str]:
    is_batch = snapshot.workflow == "batch"
    destination = html_escape(", ".join(snapshot.destinations) or "Saved Messages")
    processed = snapshot.completed + snapshot.skipped + snapshot.failed + snapshot.filtered
    lines = []
    if snapshot.status.terminal:
        if snapshot.status is RunStatus.CANCELLED:
            label = "■ Batch cancelled" if is_batch else "■ Transfer cancelled"
        elif snapshot.status is RunStatus.FAILED or snapshot.failed:
            label = "✕ Transfer failed" if not snapshot.completed else "! Finished with errors"
        elif snapshot.completed:
            label = "✓ Batch Processing Completed!" if is_batch else "✓ File successfully uploaded!"
        elif snapshot.skipped:
            label = "No messages saved · skipped"
        else:
            label = "No transferable messages found"
        lines.extend([f"<b>{label}</b>", ""])
        if is_batch:
            lines.append(f"✉ Successfully processed <b>{snapshot.completed}</b> messages.")
            lines.append(f"Messages: {processed} / {snapshot.total}")
        if snapshot.completed:
            if snapshot.destinations == ["Saved Messages"] or not snapshot.destinations:
                lines.append("▣ You can find " + ("them" if is_batch else "it") + " in your <b>Saved Messages</b> folder.")
            else:
                lines.append(f"▣ Destination: <b>{destination}</b>")
        if snapshot.skipped or snapshot.failed:
            lines.append(f"Skipped: {snapshot.skipped} · Failed: {snapshot.failed}")
        if snapshot.filtered:
            lines.append(f"Unavailable/filtered: {snapshot.filtered}")
        reason = snapshot.error or (snapshot.skipped_items[-1].reason if (snapshot.failed or snapshot.skipped) and snapshot.skipped_items else None)
        if reason:
            lines.append(html_escape(reason[:400]))
        if is_batch:
            lines.extend(["", "↻ Need another batch? Just send /batch"])
        return "finished", "\n".join(lines)
    if snapshot.current_file_name:
        lines.append(f"<b>Filename:</b> <code>{html_escape(snapshot.current_file_name[:200])}</code>")
    current_id = snapshot.current_message_id or snapshot.range_start_id
    link = snapshot.current_link or (message_link(snapshot.source_chat_id, current_id) if current_id else None)
    if link:
        lines.append(f'<b>Link:</b> <a href="{escape(link, quote=True)}">{html_escape(link)}</a>')
    if is_batch:
        lines.append(f"Messages: {processed} / {snapshot.total} · To: {destination}")
        if parallel_items:
            selected_index = next(
                (index for index, item in enumerate(parallel_items)
                 if item["message"].message_id == selected_message_id),
                0,
            )
            item = parallel_items[selected_index]
            message = item["message"]
            item_status = item["status"]
            if item_status == "waiting":
                item_label = "Waiting for a download slot"
            elif item_status == "starting":
                item_label = "Starting download"
            elif item_status == "ready":
                item_label = "Ready for its turn"
            elif item_status == "failed":
                item_label = "Download failed"
            elif item_status == "uploading":
                item_label = "Uploading"
            elif item_status == "downloading":
                item_label = "Downloading"
            else:
                item_label = item_status.replace("_", " ").title()
            item_total = item["total"] or message.file_size
            is_current = message.message_id == snapshot.current_message_id
            current_status = (snapshot.item_status or "").casefold() if is_current else item_status
            download_total = (snapshot.download_total or item_total) if is_current else item_total
            download_current = snapshot.download_current if is_current else item["current"]
            if item_status == "ready" or current_status.startswith(("downloaded", "uploaded", "transferred")):
                download_current = download_total
            download_current = min(download_current, download_total) if download_total else download_current
            download_percent = max(0, min(100, download_current * 100 / download_total)) if download_total else 0
            upload_total = (snapshot.upload_total or message.file_size) if is_current else message.file_size
            upload_current = snapshot.upload_current if is_current else 0
            sent = is_current and current_status in {"uploaded", "transferred", "sent"}
            uploading = is_current and current_status.startswith("upload") and not sent
            if sent:
                upload_current = upload_total
            upload_current = min(upload_current, upload_total) if upload_total else upload_current
            upload_percent = max(0, min(100, upload_current * 100 / upload_total)) if upload_total else 0
            item_name = message.file_name or f"{getattr(message.kind, 'value', 'media')} · message {message.message_id}"
            item_link = message.link or message_link(snapshot.source_chat_id, message.message_id)
            visible_status = "Message sent" if sent else ("Uploading" if uploading else item_label)
            upload_note = (
                "✅ Message sent" if sent else
                "Uploading now" if uploading else
                "Not sent · download failed" if item_status == "failed" else
                "Not sent · skipped" if item_status in {"skipped", "cancelled"} else
                "Upload starts when this message reaches its turn"
            )
            lines.extend([
                "",
                f"<b>Parallel message {selected_index + 1}/{len(parallel_items)}</b>",
                f"File: <code>{html_escape(item_name[:160])}</code>",
                f"Message: <a href=\"{escape(item_link, quote=True)}\">{message.message_id}</a> · {visible_status}",
                f"↓ Download · {download_percent:.1f}%",
                f"<code>{progress_bar(download_current, download_total, 12)}</code> · {format_bytes(download_current)} / {format_bytes(download_total)}",
                f"↑ Upload · {upload_percent:.1f}%",
                f"<code>{progress_bar(upload_current, upload_total, 12)}</code> · {format_bytes(upload_current)} / {format_bytes(upload_total)}",
            ])
            lines.append(upload_note)
            if item.get("error"):
                lines.append(f"<i>{html_escape(item['error'][:160])}</i>")
    status = (snapshot.item_status or "").casefold()
    if snapshot.paused:
        lines.extend(["", "Paused"])
        return "paused", "\n".join(lines)
    if status.startswith("skipping"):
        lines.extend(["", "⏭ <b>Skipping current message…</b>"])
        return "skipping", "\n".join(lines)
    if "floodwait" in status or "cooldown" in status or "reconnect" in status:
        lines.extend(["", html_escape(snapshot.item_status[:200])])
        return "waiting", "\n".join(lines)
    if status.startswith("downloading"):
        stage, current, total, speed = "Downloading", snapshot.download_current, snapshot.download_total, snapshot.download_speed_bps
        elapsed = snapshot.download_elapsed_seconds
    elif status.startswith("upload") or status.startswith("downloaded"):
        stage = "Uploading"
        if status.startswith("downloaded"):
            current, total, speed = 0, snapshot.download_total, 0
        else:
            current, total, speed = snapshot.upload_current, snapshot.upload_total, snapshot.upload_speed_bps
        elapsed = snapshot.upload_elapsed_seconds if not status.startswith("downloaded") else 0
    elif status in {"transferring", "transferred"}:
        lines.extend(["", "Sending message…"])
        return "sending", "\n".join(lines)
    else:
        lines.extend(["", "Trying to download…"])
        return "trying", "\n".join(lines)
    percent = max(0, min(100, current * 100 / total)) if total else 0
    icon = "↓" if stage == "Downloading" else "↑"
    lines.extend(["", f"{icon} <b>{stage} Started…</b>",
        f"<code>│ {progress_bar(current, total, 12)}</code>", "",
        "╭────(Progress Bar)──➢",
        f"├➢ ▤ : {format_bytes(current)} / {format_bytes(total)}",
        f"├➢ ◴ : {percent:.2f}%",
        f"├➢ ϟ : {format_bytes(speed)}/s",
        f"├➢ ◷ : {format_duration(elapsed)} elapsed"])
    if speed > 0 and current < total:
        lines.append(f"├➢ ◴ : {format_duration((total - current) / speed)} remaining")
    lines.append("╰────────────────➢")
    return stage.casefold(), "\n".join(lines)


@dataclass
class _Card:
    snapshot: TaskSnapshot
    message_id: int | None = None
    text: str = ""
    stage: str = ""
    last_edit: float = 0.0
    terminal: bool = False
    needs_persist: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    pending: asyncio.Task | None = None


class SavedProgressSink:
    """One independently edited compact card per /dw or /batch run."""

    def __init__(self, sender, repos, *, interval: float = 3.0):
        self.sender = sender
        self.repos = repos
        self.interval = max(0.01, interval)
        self.engine = None
        self._cards: dict[str, _Card] = {}
        self._closed = False

    async def large_file_prompt(self, user_id, chat_id, run_id, message, timeout_seconds=60):
        source_link = message.link or message_link(message.chat_id, message.message_id)
        name = message.file_name or f"message {message.message_id}"
        text = (
            "⚠️ <b>Large file: over 200 MB</b>\n\n"
            f"File: <code>{html_escape(name[:160])}</code>\n"
            f"Size: <b>{format_bytes(message.file_size)}</b>\n"
            f"Source: <a href=\"{escape(source_link, quote=True)}\">open message</a>\n\n"
            f"Skip within {timeout_seconds} seconds. If you don't respond, this file will download and transfer automatically.\n"
            f"You can also send <code>/skip {html_escape(source_link)}</code>."
        )
        prompt = await self.sender.send_message(
            chat_id,
            text,
            reply_markup=M([[
                B("Skip this message ⏭", callback_data=f"saved:skiplarge:{run_id}:{message.message_id}"),
                B("Continue ▶", callback_data=f"saved:continuelarge:{run_id}:{message.message_id}"),
            ]], style_scope=f"large:{run_id}:{message.message_id}"),
        )
        return prompt.id if prompt else None

    async def finish_large_file_prompt(
        self, chat_id, prompt_message_id, message, skipped, continued=False
    ):
        outcome = (
            "⏭ <b>Message skipped</b>; it will not be downloaded." if skipped else
            "▶ <b>Continuing</b>; download and transfer are starting now." if continued else
            "⏱ <b>60 seconds elapsed</b>; continuing with download and transfer."
        )
        await self.sender.edit_message_text(
            chat_id, prompt_message_id, f"{outcome}\nSource message: {message.message_id}",
            reply_markup=None,
        )

    async def update(self, snapshot: TaskSnapshot) -> None:
        if self._closed:
            return
        card = self._cards.setdefault(snapshot.run_id, _Card(snapshot, snapshot.progress_message_id))
        if card.terminal:
            return
        card.snapshot = snapshot
        card.terminal = snapshot.status.terminal
        await self._publish(card)

    async def refresh(self, snapshot: TaskSnapshot) -> None:
        if self._closed:
            return
        card = self._cards.setdefault(snapshot.run_id, _Card(snapshot, snapshot.progress_message_id))
        if not card.terminal:
            card.snapshot = snapshot
            card.terminal = snapshot.status.terminal
        await self._publish(card, force=True)

    async def final(self, snapshot: TaskSnapshot, _report: str | list[str]) -> None:
        if self._closed:
            return
        card = self._cards.setdefault(snapshot.run_id, _Card(snapshot, snapshot.progress_message_id))
        card.snapshot = snapshot
        card.terminal = True
        await self._publish(card, force=True)
        if len(self._cards) > 200:
            for run_id, candidate in list(self._cards.items()):
                if candidate is not card and candidate.terminal and not candidate.needs_persist and (
                    candidate.pending is None or candidate.pending.done()
                ):
                    self._cards.pop(run_id, None)
                    if len(self._cards) <= 200:
                        break

    async def _remember(self, card: _Card) -> None:
        snapshot = card.snapshot
        if self.engine:
            runtime = self.engine.get_runtime(snapshot.run_id)
            if runtime:
                runtime.run.progress_message_id = card.message_id
        try:
            await self.repos.runs.update(snapshot.run_id, {"progress_message_id": card.message_id})
            card.needs_persist = False
        except Exception:
            log.warning("Could not persist compact card ID; retrying", exc_info=True)
            self._schedule(card)

    async def _publish(self, card: _Card, *, force: bool = False) -> None:
        async with card.lock:
            if self.sender.busy:
                self._schedule(card)
                return
            if card.needs_persist:
                await self._remember(card)
            runtime = self.engine.get_runtime(card.snapshot.run_id) if self.engine else None
            parallel_items = self.engine.parallel_download_items(runtime) if runtime else []
            selected_id = runtime.selected_download_message_id if runtime else None
            stage, text = compact_card(card.snapshot, parallel_items, selected_id)
            if card.text == text:
                return
            if card.last_edit and time.monotonic() - card.last_edit < self.interval:
                self._schedule(card)
                return
            snapshot = card.snapshot
            keyboard_rows = []
            if not card.terminal:
                keyboard_rows.extend([
                    [
                        B("Skip current ⏭", callback_data=f"saved:skip:{snapshot.run_id}"),
                        B("Refresh ↻", callback_data=f"saved:refresh:{snapshot.run_id}"),
                    ],
                    [B("Stop ■", callback_data=f"saved:stop:{snapshot.run_id}")],
                ])
            elif snapshot.workflow == "batch":
                retry_count = len(retryable_ids(snapshot.skipped_items))
                if retry_count:
                    keyboard_rows.extend([
                        [B(f"Retry failed · {retry_count} ↻", callback_data=f"retry:auto:{snapshot.run_id}")],
                        [B("Main menu", callback_data="menu:main"), B("Close", callback_data="menu:close")],
                    ])
            keyboard = M(keyboard_rows, style_scope=f"transfer:{snapshot.run_id}") if keyboard_rows else None
            chat_id = snapshot.report_chat_id or snapshot.user_id
            edited = card.message_id and await self.sender.edit_message_text(
                chat_id, card.message_id, text, reply_markup=keyboard)
            if not edited:
                if self.sender.busy:
                    self._schedule(card)
                    return
                message = await self.sender.send_message(chat_id, text, reply_markup=keyboard)
                if not message:
                    self._schedule(card)
                    return
                old_id = card.message_id
                card.message_id = message.id
                card.needs_persist = True
                await self._remember(card)
                if old_id and old_id != message.id:
                    await self.sender.delete_message(chat_id, old_id)
            card.text, card.stage, card.last_edit = text, stage, time.monotonic()
            runtime = self.engine.get_runtime(card.snapshot.run_id) if self.engine else None
            latest_items = self.engine.parallel_download_items(runtime) if runtime else []
            latest_selected = runtime.selected_download_message_id if runtime else None
            if compact_card(card.snapshot, latest_items, latest_selected)[1] != text:
                self._schedule(card)

    def _schedule(self, card: _Card) -> None:
        if not self._closed and (card.pending is None or card.pending.done()):
            wait = max(self.interval, self.sender.floodwait_remaining + 0.5)
            card.pending = asyncio.create_task(self._retry(card, wait))

    async def _retry(self, card: _Card, wait: float) -> None:
        try:
            await asyncio.sleep(wait)
            card.pending = None
            await self._publish(card, force=card.terminal)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("Compact transfer card update failed", exc_info=True)
            card.pending = None
            self._schedule(card)

    async def shutdown(self) -> None:
        self._closed = True
        tasks = [card.pending for card in self._cards.values() if card.pending and not card.pending.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._cards.clear()


class TransferProgressRouter:
    def __init__(self, standard, saved):
        self.standard = standard
        self.saved = saved

    def _sink(self, snapshot):
        return self.saved if snapshot.workflow in {"batch", "dw"} else self.standard

    async def update(self, snapshot):
        await self._sink(snapshot).update(snapshot)

    async def final(self, snapshot, report):
        sink = self._sink(snapshot)
        await sink.final(snapshot, report)
        if sink is self.saved and (
            snapshot.failed or any(item.reason.startswith("Failed:") for item in snapshot.skipped_items)
        ):
            await self.standard.send_report(snapshot, report)

    async def refresh(self, snapshot):
        if snapshot.workflow in {"batch", "dw"}:
            await self.saved.refresh(snapshot)

    async def notice(self, user_id, chat_id, text):
        await self.standard.notice(user_id, chat_id, text)

    async def large_file_prompt(self, user_id, chat_id, run_id, message, timeout_seconds=60):
        return await self.saved.large_file_prompt(
            user_id, chat_id, run_id, message, timeout_seconds
        )

    async def finish_large_file_prompt(
        self, chat_id, prompt_message_id, message, skipped, continued=False
    ):
        await self.saved.finish_large_file_prompt(
            chat_id, prompt_message_id, message, skipped, continued
        )

    async def shutdown(self):
        try:
            await self.standard.shutdown()
        finally:
            await self.saved.shutdown()
