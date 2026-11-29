from __future__ import annotations

import pytest

from tgtransfer.telegram.gateway import TransientError
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import MediaKind, RunStatus
from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, message, run_engine


async def _no_sleep(seconds: float) -> None:
    import asyncio

    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_transient_failure_retries_then_succeeds(settings, repos):
    gateway = FakeGateway([message(1, text="a")])
    gateway.copy_error = TransientError("temporary network fault")
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=_no_sleep)
    run_id = await engine.start(make_config(count=1), user_id=30, report_chat_id=30)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert len(gateway.copy_calls) == 2
    assert runtime.run.counters_with_defaults()["completed"] == 1


@pytest.mark.asyncio
async def test_transient_exhaustion_marks_item_failed_and_continues(settings, repos):
    gateway = FakeGateway([message(1, text="a"), message(2, text="b")])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=_no_sleep)
    original = gateway.copy_messages
    calls = {"count": 0}

    async def flaky(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] <= settings.default_retry_count + 1:
            raise TransientError("always failing")
        return await original(*args, **kwargs)

    gateway.copy_messages = flaky
    run_id = await engine.start(make_config(count=2), user_id=31, report_chat_id=31)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    counters = runtime.run.counters_with_defaults()
    assert counters["failed"] == 1
    assert counters["completed"] == 1
    assert any("Network/Telegram error" in item["reason"] for item in runtime.run.skipped_items)


@pytest.mark.asyncio
async def test_album_copy_passes_caption_options(settings, repos):
    first = message(1, kind=MediaKind.PHOTO, media_group_id="g", caption="one")
    second = message(2, kind=MediaKind.PHOTO, media_group_id="g", caption="two")
    gateway = FakeGateway([first, second])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=_no_sleep)
    config = make_config(
        count=2,
        options={"caption": {"preserve_source": True, "custom_caption": "<b>tail</b>"}},
    )
    run_id = await engine.start(config, user_id=32, report_chat_id=32)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.copy_calls == [(-1001, -2002, [1, 2])]
    captions = gateway.copy_captions[0]
    assert [item.text for item in captions] == ["one\n\n<b>tail</b>", "two\n\n<b>tail</b>"]


@pytest.mark.asyncio
async def test_media_only_does_not_remove_captions(settings, repos):
    item = message(1, kind=MediaKind.PHOTO, caption="keep me")
    gateway = FakeGateway([item])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=_no_sleep)
    config = make_config(count=1, filter_value="media")
    run_id = await engine.start(config, user_id=33, report_chat_id=33)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.copy_captions[0] is None

@pytest.mark.asyncio
@pytest.mark.parametrize('retry_count, expected_attempts', [(0, 1), (1, 2), (None, 3)])
@pytest.mark.parametrize('failure_stage', ['metadata', 'download'])
async def test_user_retry_setting_applies_to_metadata_and_download(settings, repos, retry_count, expected_attempts, failure_stage):
    await repos.settings.save(30, {'retry_count': retry_count})

    class FailingGateway(FakeGateway):
        attempts = 0

        async def get_messages(self, *args, **kwargs):
            if failure_stage == 'metadata':
                self.attempts += 1
                raise TransientError('temporary metadata failure')
            return await super().get_messages(*args, **kwargs)

        async def download_media(self, *args, **kwargs):
            self.attempts += 1
            raise TransientError('temporary download failure')

    gateway = FailingGateway([message(1, kind=MediaKind.VIDEO, file_size=1)])
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=_no_sleep)
    run_id = await engine.start(make_config(count=1, mode='download_upload'), user_id=30)
    runtime = await run_engine(engine, run_id)
    assert gateway.attempts == expected_attempts
    assert runtime.run.status.terminal
    await engine.shutdown()
