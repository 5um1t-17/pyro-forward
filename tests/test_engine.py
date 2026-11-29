from __future__ import annotations

import asyncio
import os
from dataclasses import replace

import pytest

from tgtransfer.telegram.gateway import (
    ExpiredFileReferenceError,
    FloodWaitError,
    NonCopyableError,
)
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import MediaKind, RunStatus
from tests.conftest import (
    FakeGateway,
    FakeProvider,
    FakeSink,
    make_config,
    message,
    run_engine,
    wait_for,
)


def engine_for(settings, repos, gateway, sink=None):
    return TransferEngine(settings, repos, FakeProvider(gateway), sink or FakeSink(), sleep=_no_sleep)


async def _no_sleep(seconds: float) -> None:
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_copy_mode_preserves_order(settings, repos, tmp_path):
    gateway = FakeGateway([message(1, text="a"), message(2, text="b"), message(3, text="c")])
    sink = FakeSink()
    engine = engine_for(settings, repos, gateway, sink)
    run_id = await engine.start(make_config(count=3), user_id=5, report_chat_id=5)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.copy_calls == [(-1001, -2002, [1]), (-1001, -2002, [2]), (-1001, -2002, [3])]
    counters = runtime.run.counters_with_defaults()
    assert counters["completed"] == 3
    assert counters["failed"] == 0
    assert sink.finals and "Task finished" in sink.finals[0][1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source_type", "expected_links"),
    [
        ("bot", ["https://t.me/c/2002/9001", "https://t.me/c/2002/9002"]),
        ("channel", []),
    ],
)
async def test_bot_source_sends_only_destination_links(settings, repos, source_type, expected_links):
    class TypedSourceGateway(FakeGateway):
        async def resolve_chat(self, reference):
            return replace(
                await super().resolve_chat(reference),
                chat_type=source_type,
            )

    gateway = TypedSourceGateway([message(1, text="a"), message(2, text="b")])
    sink = FakeSink()
    engine = engine_for(settings, repos, gateway, sink)
    config = make_config(count=2)

    run_id = await engine.start(config, user_id=5, report_chat_id=5)
    runtime = await run_engine(engine, run_id)

    assert runtime.run.status is RunStatus.COMPLETED
    assert [notice[2] for notice in sink.notices] == expected_links


@pytest.mark.asyncio
async def test_forward_mode_uses_native_forward(settings, repos):
    gateway = FakeGateway([message(1, text="a")])
    engine = engine_for(settings, repos, gateway)
    config = make_config(count=1, mode="forward")
    run_id = await engine.start(config, user_id=6, report_chat_id=6)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.forward_calls == [(-1001, -2002, [1])]
    assert not gateway.copy_calls
    assert runtime.run.active_mode == "Forward"


@pytest.mark.asyncio
async def test_download_upload_mode_and_album_upload(settings, repos):
    gateway = FakeGateway(
        [
            message(1, kind=MediaKind.PHOTO, media_group_id="g1", file_size=10),
            message(2, kind=MediaKind.PHOTO, media_group_id="g1", file_size=12),
        ]
    )
    engine = engine_for(settings, repos, gateway)
    config = make_config(
        count=2,
        mode="download_upload",
        options={"preserve_thumbnail": False, "generate_thumbnail": False},
    )
    run_id = await engine.start(config, user_id=7, report_chat_id=7)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.download_calls == [1, 2]
    assert gateway.album_calls == 1
    assert runtime.run.counters_with_defaults()["completed"] == 2
    temp_dir = os.path.join(settings.download_dir, run_id)
    assert not os.path.exists(temp_dir)


@pytest.mark.asyncio
async def test_download_upload_mode_sends_text_even_when_caption_removal_is_on(settings, repos):
    gateway = FakeGateway([message(1, text="keep this text")])
    engine = engine_for(settings, repos, gateway)
    config = make_config(
        count=1,
        mode="download_upload",
        options={"caption": {"preserve_source": False}},
    )
    run_id = await engine.start(config, user_id=71, report_chat_id=71)
    runtime = await run_engine(engine, run_id)

    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.text_calls == [(-2002, "keep this text")]
    assert gateway.download_calls == []
    assert gateway.upload_calls == []


@pytest.mark.asyncio
async def test_copy_falls_back_to_reupload_and_reports_mode(settings, repos):
    gateway = FakeGateway([message(1, kind=MediaKind.DOCUMENT, file_size=5)])
    gateway.copy_error = NonCopyableError("protected content")
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(
        make_config(
            count=1,
            mode="copy",
            options={"preserve_thumbnail": False, "generate_thumbnail": False},
        ),
        user_id=8,
        report_chat_id=8,
    )
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert runtime.active_mode.startswith("Copy (fallback:")
    assert gateway.download_calls == [1]
    assert gateway.upload_calls == [1]
    assert "fallback" in runtime.run.active_mode.lower()


@pytest.mark.asyncio
async def test_expired_reference_refetches_and_retries(settings, repos):
    gateway = FakeGateway([message(1, text="a")])
    gateway.copy_error = ExpiredFileReferenceError("expired")
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=1), user_id=9, report_chat_id=9)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert len(gateway.copy_calls) == 2
    assert gateway.copy_calls[1][2] == [1]


@pytest.mark.asyncio
async def test_dedupe_skips_already_transferred(settings, repos):
    gateway = FakeGateway([message(1, text="a"), message(2, text="b")])
    engine = engine_for(settings, repos, gateway)
    first = await engine.start(make_config(count=2), user_id=10, report_chat_id=10)
    await run_engine(engine, first)
    assert len(gateway.copy_calls) == 2
    second = await engine.start(make_config(count=2), user_id=10, report_chat_id=10)
    runtime = await run_engine(engine, second)
    assert len(gateway.copy_calls) == 2
    assert runtime.run.counters_with_defaults()["skipped"] == 2
    assert runtime.run.skipped_items


@pytest.mark.asyncio
async def test_floodwait_is_honored_and_cleared(settings, repos):
    gateway = FakeGateway([message(1, text="a")])
    gateway.forward_error = FloodWaitError(2, "user", "acc-1", "forward")
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=1, mode="forward"), user_id=11, report_chat_id=11)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert len(gateway.forward_calls) == 2
    assert await repos.floodwaits.remaining("user", "acc-1") == 0


@pytest.mark.asyncio
async def test_pause_resume_and_skip_in_flight(settings, repos):
    gateway = FakeGateway([message(1, text="a")])
    gateway.copy_gate = asyncio.Event()
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=1), user_id=12, report_chat_id=12)
    await asyncio.wait_for(gateway.copy_started.wait(), timeout=2)
    assert await engine.pause(run_id)
    assert runtime_status(engine, run_id) is RunStatus.PAUSED
    assert await engine.resume(run_id)
    assert await engine.skip_current(run_id)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.COMPLETED
    assert runtime.run.counters_with_defaults()["skipped"] == 1
    assert runtime.run.skipped_items[0]["reason"] == "Skipped by user"


@pytest.mark.asyncio
async def test_stop_cancels_task_and_persists_resume_point(settings, repos):
    gateway = FakeGateway([message(1, text="a"), message(2, text="b")])
    gateway.copy_gate = asyncio.Event()
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=2, delay=0.0), user_id=13, report_chat_id=13)
    await asyncio.wait_for(gateway.copy_started.wait(), timeout=2)
    assert await engine.stop(run_id)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.CANCELLED
    stored = await repos.runs.get(run_id)
    assert stored is not None
    assert stored.status is RunStatus.CANCELLED
    assert stored.error == "Stopped by user"


def runtime_status(engine, run_id):
    runtime = engine.get_runtime(run_id)
    return runtime.run.status if runtime else None


@pytest.mark.asyncio
async def test_restart_recovery_resumes_after_last_committed(settings, repos):
    from datetime import datetime, timezone

    from tgtransfer.transfer.models import RunRecord

    gateway = FakeGateway([message(1, text="a"), message(2, text="b"), message(3, text="c")])
    config = make_config(count=None, start_id=1, end_id=3)
    run = RunRecord(
        run_id="recover-1",
        user_id=14,
        config=config,
        status=RunStatus.RUNNING,
        resolved_start_id=1,
        resolved_end_id=3,
        last_committed_id=2,
        report_chat_id=14,
        started_at=datetime.now(timezone.utc),
        active_mode="Copy",
    )
    await repos.runs.create(run)
    engine = engine_for(settings, repos, gateway)
    resumed = await engine.recover()
    assert resumed == ["recover-1"]
    runtime = await run_engine(engine, "recover-1")
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.text_calls == [(-2002, "c")]
    assert gateway.copy_calls == []


@pytest.mark.asyncio
async def test_paused_run_stays_paused_after_recovery(settings, repos):
    from datetime import datetime, timezone

    from tgtransfer.transfer.models import RunRecord

    gateway = FakeGateway([message(1, text="a")])
    config = make_config(count=1)
    run = RunRecord(
        run_id="recover-paused",
        user_id=15,
        config=config,
        status=RunStatus.PAUSED,
        resolved_start_id=1,
        resolved_end_id=1,
        report_chat_id=15,
        started_at=datetime.now(timezone.utc),
        active_mode="Copy",
    )
    await repos.runs.create(run)
    engine = engine_for(settings, repos, gateway)
    await engine.recover()
    await asyncio.sleep(0.05)
    runtime = engine.get_runtime("recover-paused")
    assert runtime is not None
    assert runtime.run.status is not RunStatus.COMPLETED
    assert not runtime.pause_event.is_set()
    await engine.resume("recover-paused")
    runtime = await run_engine(engine, "recover-paused")
    assert runtime.run.status is RunStatus.COMPLETED

@pytest.mark.asyncio
async def test_incomplete_video_is_never_uploaded(settings, repos):
    class TruncatedGateway(FakeGateway):
        async def download_media(self, message, path, **kwargs):
            self.download_calls.append(message.message_id)
            with open(path, 'wb') as downloaded:
                downloaded.write(b'truncated')
            return path

    gateway = TruncatedGateway([message(1, kind=MediaKind.VIDEO, file_size=100)])
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=1, mode='download_upload'), user_id=5, report_chat_id=5)
    runtime = await run_engine(engine, run_id)
    assert gateway.download_calls
    assert gateway.upload_calls == []
    assert runtime.run.counters_with_defaults()['failed'] == 1
    assert any('size mismatch' in item['reason'] for item in runtime.run.skipped_items)
    await engine.shutdown()

@pytest.mark.asyncio
@pytest.mark.parametrize('returned_ids', [[], [9001], [9001, 9001], [9001, 0]])
async def test_invalid_album_result_does_not_mark_completed_or_dedupe(settings, repos, returned_ids):
    class InvalidAlbumGateway(FakeGateway):
        async def upload_media_group(self, *args, **kwargs):
            return returned_ids

    gateway = InvalidAlbumGateway([
        message(index, kind=MediaKind.PHOTO, file_size=1, media_group_id='album')
        for index in (1, 2)
    ])
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(count=2, mode='download_upload'), user_id=5)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.counters_with_defaults()['completed'] == 0
    assert runtime.run.counters_with_defaults()['failed'] == 2
    assert not await repos.dedup.seen(5, -1001, 1, -2002)
    assert await repos.mappings.recent_for_scope(run_id, 10) == []
    await engine.shutdown()

@pytest.mark.asyncio
@pytest.mark.parametrize('range_end, expected_album_calls, expected_downloads', [
    (1, 0, [1]), (2, 1, [1, 2]), (4, 1, [1, 2, 3, 4]),
])
async def test_album_crosses_fetch_window_without_exceeding_range(settings, repos, range_end, expected_album_calls, expected_downloads):
    from dataclasses import replace
    gateway = FakeGateway([
        message(1, kind=MediaKind.PHOTO, file_size=1, media_group_id='album'),
        message(2, kind=MediaKind.PHOTO, file_size=1, media_group_id='album'),
        message(3, kind=MediaKind.PHOTO, file_size=1),
        message(4, kind=MediaKind.PHOTO, file_size=1),
    ])
    engine = engine_for(replace(settings, fetch_window=1), repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', start_id=1, end_id=range_end), user_id=5)
    runtime = await run_engine(engine, run_id)
    assert gateway.album_calls == expected_album_calls
    assert gateway.download_calls == expected_downloads
    assert runtime.run.counters_with_defaults()['completed'] == range_end
    assert runtime.run.last_committed_id == range_end
    await engine.shutdown()

@pytest.mark.asyncio
@pytest.mark.parametrize('cancelled', [False, True])
async def test_stopping_or_cancelling_floodwait_preserves_account_cooldown(settings, repos, cancelled):
    from tgtransfer.transfer.models import RunRecord
    from tgtransfer.transfer.engine import TaskStopped

    sleeping = asyncio.Event()
    async def blocked_sleep(_seconds):
        sleeping.set()
        await asyncio.Future()

    engine = TransferEngine(settings, repos, FakeProvider(FakeGateway()), FakeSink(), sleep=blocked_sleep)
    config = make_config(count=1)
    runtime = engine.make_runtime(RunRecord('cooldown', 5, config), config, scope='cooldown', persist=False)
    task = asyncio.create_task(engine._handle_floodwait(runtime, FloodWaitError(120, 'user', 'acc-1')))
    await sleeping.wait()
    if cancelled:
        task.cancel()
    else:
        runtime.stop_event.set()
    result = (await asyncio.gather(task, return_exceptions=True))[0]
    assert isinstance(result, asyncio.CancelledError if cancelled else TaskStopped)
    assert await repos.floodwaits.remaining('user', 'acc-1') > 110


@pytest.mark.asyncio
async def test_shorter_floodwait_cannot_replace_or_clear_longer_cooldown(settings, repos):
    from tgtransfer.transfer.models import RunRecord

    await repos.floodwaits.set('user', 'acc-1', 120)
    engine = engine_for(settings, repos, FakeGateway())
    config = make_config(count=1)
    runtime = engine.make_runtime(RunRecord('cooldown', 5, config), config, scope='cooldown', persist=False)
    await engine._handle_floodwait(runtime, FloodWaitError(2, 'user', 'acc-1'))
    assert await repos.floodwaits.remaining('user', 'acc-1') > 110

@pytest.mark.asyncio
async def test_stop_inflight_does_not_count_as_destination_failure(settings, repos):
    from tgtransfer.transfer.models import RunRecord
    from tgtransfer.transfer.engine import TaskStopped
    gateway = FakeGateway([message(1, text='hello')])
    gateway.copy_gate = asyncio.Event()
    engine = engine_for(settings, repos, gateway)
    config = make_config(count=1)
    runtime = engine.make_runtime(RunRecord('stop-test', 1, config), config, scope='test', persist=False)
    runtime.pause_event.set()
    task = asyncio.create_task(engine.deliver_unit(runtime, gateway, [gateway.messages[1]]))
    await asyncio.wait_for(gateway.copy_started.wait(), timeout=2)
    runtime.stop_event.set()
    with pytest.raises(TaskStopped):
        await task
    assert runtime.run.counters_with_defaults()['failed'] == 0
    assert runtime.run.skipped_items == []

@pytest.mark.asyncio
@pytest.mark.parametrize('album', [False, True])
async def test_download_is_reused_across_destinations_and_upload_retries(settings, repos, album):
    from tgtransfer.telegram.gateway import TransientError
    items = [message(1, kind=MediaKind.VIDEO, file_size=10, media_group_id='album' if album else None)]
    if album:
        items.append(message(2, kind=MediaKind.VIDEO, file_size=11, media_group_id='album'))
    class Gateway(FakeGateway):
        attempted = False
        async def upload_media_group(self, *args, **kwargs):
            if not self.attempted:
                self.attempted = True
                raise TransientError('temporary upload failure')
            return await super().upload_media_group(*args, **kwargs)
    gateway = Gateway(items)
    if not album:
        gateway.upload_error = TransientError('temporary upload failure')
    engine = engine_for(settings, repos, gateway)
    config = make_config(destinations=[-2002, -2003, -2004], mode='download_upload', count=len(items))
    run_id = await engine.start(config, user_id=5)
    runtime = await run_engine(engine, run_id)
    assert gateway.download_calls == [item.message_id for item in items]
    assert len(gateway.sent) == 3
    assert runtime.run.counters_with_defaults()['completed'] == len(items)
    assert not os.path.exists(runtime.temp_dir)
    await engine.shutdown()


@pytest.mark.asyncio
async def test_invalid_cached_download_is_redownloaded_before_upload_retry(settings, repos):
    from tgtransfer.telegram.gateway import TransientError
    class Gateway(FakeGateway):
        attempted = False
        async def upload_media(self, destination, path, *args, **kwargs):
            if not self.attempted:
                self.attempted = True
                with open(path, 'wb') as output:
                    output.write(b'bad')
                raise TransientError('upload failed')
            assert os.path.getsize(path) == 10
            return await super().upload_media(destination, path, *args, **kwargs)
    gateway = Gateway([message(1, kind=MediaKind.VIDEO, file_size=10)])
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=1), user_id=5)
    runtime = await run_engine(engine, run_id)
    assert gateway.download_calls == [1, 1]
    assert runtime.run.counters_with_defaults()['completed'] == 1
    assert not os.path.exists(runtime.temp_dir)
    await engine.shutdown()

@pytest.mark.asyncio
async def test_stopping_upload_cleans_reusable_download(settings, repos):
    started = asyncio.Event()
    class Gateway(FakeGateway):
        async def upload_media(self, *args, **kwargs):
            started.set()
            await asyncio.Future()
    gateway = Gateway([message(1, kind=MediaKind.VIDEO, file_size=10)])
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=1), user_id=5)
    await asyncio.wait_for(started.wait(), timeout=2)
    assert await engine.stop(run_id)
    runtime = await run_engine(engine, run_id)
    assert runtime.run.status is RunStatus.CANCELLED
    await asyncio.wait_for(runtime.task, timeout=2)
    assert runtime.media_cache is None
    assert not os.path.exists(runtime.temp_dir)
    await engine.shutdown()

@pytest.mark.asyncio
async def test_cached_file_path_survives_filename_change_on_reference_refresh(settings, repos):
    class Gateway(FakeGateway):
        attempted = False
        async def upload_media(self, destination, path, item, *args, **kwargs):
            if not self.attempted:
                self.attempted = True
                item.file_name = 'renamed.mkv'
                raise ExpiredFileReferenceError('expired reference')
            assert os.path.isfile(path)
            assert os.path.getsize(path) == 10
            return await super().upload_media(destination, path, item, *args, **kwargs)
    gateway = Gateway([message(1, kind=MediaKind.VIDEO, file_size=10)])
    engine = engine_for(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=1), user_id=5)
    runtime = await run_engine(engine, run_id)
    assert gateway.download_calls == [1]
    assert runtime.run.counters_with_defaults()['completed'] == 1
    assert not os.path.exists(runtime.temp_dir)
    await engine.shutdown()
