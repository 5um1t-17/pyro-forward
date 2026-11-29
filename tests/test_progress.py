from __future__ import annotations

from dataclasses import dataclass, replace

import pytest

from tgtransfer.bot.progress import ProgressSink
from tgtransfer.transfer.models import (
    RunRecord,
    RunStatus,
    SkippedItem,
    final_report,
    snapshot_from_run,
)
from tests.conftest import make_config


@dataclass
class SentMessage:
    id: int


class FakeSender:
    def __init__(self):
        self.sent: list[tuple[int, str, object]] = []
        self.edits: list[tuple[int, int, str, object]] = []
        self.deleted: list[tuple[int, int]] = []
        self.next_id = 100

    async def send_message(
        self, chat_id, text, *, reply_markup=None, disable_web_page_preview=True,
        allow_during_flood=False,
    ):
        self.next_id += 1
        self.sent.append((chat_id, text, reply_markup))
        return SentMessage(self.next_id)

    async def edit_message_text(
        self, chat_id, message_id, text, *, reply_markup=None, allow_during_flood=False
    ):
        self.edits.append((chat_id, message_id, text, reply_markup))
        return True

    async def delete_message(self, chat_id, message_id):
        self.deleted.append((chat_id, message_id))
        return True


def snapshot(user_id: int, run_id: str, task_number: int, status=RunStatus.RUNNING):
    config = make_config(count=1)
    run = RunRecord(
        run_id=run_id,
        user_id=user_id,
        config=config,
        status=status,
        resolved_start_id=1,
        resolved_end_id=1,
        report_chat_id=user_id,
        active_mode="Copy",
    )
    return snapshot_from_run(run, task_number=task_number)


@pytest.mark.asyncio
async def test_shared_card_and_independent_final_reports(repos):
    sender = FakeSender()
    sink = ProgressSink(sender, repos, interval=100)
    first = snapshot(20, "run-a", 1)
    second = snapshot(20, "run-b", 2)
    await sink.update(first)
    await sink.update(second)
    await sink.refresh(20, chat_id=20)
    assert sender.sent or sender.edits
    card_text = sender.edits[-1][2] if sender.edits else sender.sent[-1][1]
    assert "1/2" in card_text
    sink.set_index(20, 1)
    await sink.refresh(20)
    assert "2/2" in sender.edits[-1][2]
    await sink.final(first, "report A")
    await sink.final(second, "report B")
    reports = [text for _, text, _ in sender.sent if text.startswith("report")]
    assert reports == ["report A", "report B"]
    assert sender.deleted
    await sink.shutdown()


def test_reference_transfer_card(monkeypatch):
    from dataclasses import replace
    from tgtransfer.bot.format import task_card
    from tgtransfer.bot.keyboards import task_card_keyboard

    monkeypatch.setenv("DEPLOYMENT_ENV", "Local")
    item = replace(snapshot(20, "run-a", 1), total=4, completed=1,
        fetching_window="11940-11943", current_message_id=11940,
        current_kind="video", current_file_name="IMG_<11>.mp4",
        current_link="https://t.me/c/123/11940", item_status="Uploading",
        download_current=100, download_total=100, upload_current=1, upload_total=100,
        elapsed_seconds=82, download_elapsed_seconds=37, upload_elapsed_seconds=3,
        download_speed_bps=10, upload_speed_bps=1)
    text = task_card(item, 0, 1)
    assert "<b>Transfer progress</b>" in text
    assert "Health: <b>🟢 Active</b>" in text
    assert "<b><i>Progress:</i></b>" in text and "<b>25%</b>" in text
    assert "Messages: <b>1 / 4</b>" in text
    assert "11940" in text and "Status: Uploading" in text
    assert "<b>DOWNLOADED</b>" in text and "100 B of 100 B" in text
    assert "<b>UPLOADING</b>" in text and "1 B of 100 B" in text
    assert "<b><i>Route</i></b>" in text and "Download Mode" in text
    assert "Paused" in task_card(replace(item, paused=True), 0, 1)
    assert "Waiting for Telegram" in task_card(replace(item, item_status="FloodWait 30s"), 0, 1)
    keyboard = task_card_keyboard("run-a", index=0, total=1, paused=False, multiple=False)
    labels = [[button.text for button in row] for row in keyboard.inline_keyboard]
    assert len(labels) == 3 and len(labels[0]) == 2 and len(labels[1]) == 2 and len(labels[2]) == 1
    assert any("Pause" in text for text in labels[0])
    assert any("Skip" in text for text in labels[0])
    assert any("Stop" in text for text in labels[1])
    assert "details" in labels[2][0].lower()

@pytest.mark.asyncio
async def test_failed_progress_update_keeps_existing_card(repos):
    from unittest.mock import AsyncMock
    sender = FakeSender()
    sink = ProgressSink(sender, repos, interval=100)
    item = snapshot(20, 'run-a', 1)
    await sink.update(item)
    await sink.refresh(20, 20)
    card = sink._cards[20]
    old_id, old_text = card.message_id, card.last_text
    sender.edit_message_text = AsyncMock(return_value=False)
    sender.send_message = AsyncMock(return_value=None)
    await sink.refresh(20)
    assert card.message_id == old_id
    assert card.last_text == old_text
    assert sender.deleted == []
    await sink.shutdown()


@pytest.mark.asyncio
async def test_final_report_retries_after_temporary_send_failure(repos):
    from dataclasses import replace
    from tests.conftest import wait_for

    class IntermittentSender(FakeSender):
        unavailable = False
        async def send_message(self, *args, **kwargs):
            if self.unavailable:
                return None
            return await super().send_message(*args, **kwargs)
        async def edit_message_text(self, *args, **kwargs):
            if self.unavailable:
                return False
            return await super().edit_message_text(*args, **kwargs)

    sender = IntermittentSender()
    sink = ProgressSink(sender, repos, interval=0.01)
    item = snapshot(20, 'run-a', 1)
    await sink.update(item)
    await sink.refresh(20, 20)
    card_id = sink._cards[20].message_id
    sender.unavailable = True
    await sink.final(replace(item, status=RunStatus.COMPLETED), 'final report')
    await sink.refresh(20)
    assert sink._pending_reports
    assert sink._cards[20].message_id == card_id
    assert sender.deleted == []
    sender.unavailable = False
    await wait_for(lambda: not sink._pending_reports, timeout=2)
    assert [text for _, text, _ in sender.sent if text == 'final report'] == ['final report']
    await sink.shutdown()


@pytest.mark.asyncio
async def test_final_report_sends_all_failed_message_links_in_telegram_sized_parts(repos):
    sender = FakeSender()
    sink = ProgressSink(sender, repos, interval=100)
    failed = [
        SkippedItem(
            message_id=index,
            link=f"https://t.me/source/{index}",
            reason="Failed: upload unavailable",
            destination="Destination",
        )
        for index in range(1, 121)
    ]
    item = replace(snapshot(20, "failed-run", 1, RunStatus.COMPLETED), skipped_items=failed)
    reports = final_report(item)
    assert len(reports) > 1
    assert all(len(report.encode("utf-16-le")) // 2 <= 4096 for report in reports)

    await sink.final(item, reports)

    sent_reports = [text for _, text, _ in sender.sent if "Failed messages" in text]
    assert sent_reports == reports
    all_sent_reports = "\n".join(sent_reports)
    assert all(f"https://t.me/source/{index}" in all_sent_reports for index in range(1, 121))
    await sink.shutdown()


