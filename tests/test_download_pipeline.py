from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pytest

from tgtransfer.telegram.gateway import FloodWaitError, PermanentError, TransientError
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import MediaKind, RunStatus
from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, message, run_engine, wait_for


class PipelineGateway(FakeGateway):
    def __init__(self, items):
        super().__init__(items)
        self.download_gates = {}
        self.upload_gates = {}
        self.download_done = []
        self.download_cancelled = []
        self.upload_order = []
        self.active_downloads = self.max_downloads = 0
        self.active_uploads = self.max_uploads = 0
        self.failures = {}
        self.discarded = []
        self.thumbnails = []

    async def ensure_source_member(self, _chat_id):
        pass

    @staticmethod
    def payload(item):
        return bytes([item.message_id]) * item.file_size

    async def download_media(self, item, path, progress=None, parallel=False):
        self.download_calls.append(item.message_id)
        self.active_downloads += 1
        self.max_downloads = max(self.max_downloads, self.active_downloads)
        try:
            Path(path).write_bytes(b'partial')
            errors = self.failures.get(item.message_id)
            if errors:
                raise errors.pop(0)
            gate = self.download_gates.get(item.message_id)
            if gate:
                await gate.wait()
            await asyncio.sleep(0)
            Path(path).write_bytes(self.payload(item))
            if progress:
                progress(item.file_size, item.file_size)
            self.download_done.append(item.message_id)
            return path
        except asyncio.CancelledError:
            self.download_cancelled.append(item.message_id)
            raise
        finally:
            self.active_downloads -= 1

    async def download_cover(self, item, path):
        Path(path).write_bytes(f'thumb-{item.message_id}'.encode())
        return path

    def discard_download_state(self, path):
        self.discarded.append(path)

    async def upload_media(self, dest, path, item, caption, **kwargs):
        assert Path(path).read_bytes() == self.payload(item)
        if item.kind is MediaKind.VIDEO and kwargs.get('thumb_path'):
            thumb = Path(kwargs['thumb_path']).read_bytes()
            assert thumb == f'thumb-{item.message_id}'.encode()
            self.thumbnails.append(item.message_id)
        self.upload_order.append((dest, [item.message_id]))
        self.active_uploads += 1
        self.max_uploads = max(self.max_uploads, self.active_uploads)
        try:
            gate = self.upload_gates.get(item.message_id)
            if gate:
                await gate.wait()
            return await super().upload_media(dest, path, item, caption, **kwargs)
        finally:
            self.active_uploads -= 1

    async def upload_media_group(self, dest, paths, items, captions, **kwargs):
        assert all(Path(path).read_bytes() == self.payload(item) for path, item in zip(paths, items))
        assert [Path(path).read_bytes() for path in kwargs['thumb_paths']] == [
            f'thumb-{item.message_id}'.encode() for item in items]
        self.upload_order.append((dest, [item.message_id for item in items]))
        return await super().upload_media_group(dest, paths, items, captions, **kwargs)

    async def send_text_message(self, dest, text, **kwargs):
        self.upload_order.append((dest, [int(text.split('-')[-1])]))
        return await super().send_text_message(dest, text, **kwargs)


def media(count):
    return [message(i, kind=MediaKind.VIDEO, file_size=32, caption=f'caption-{i}') for i in range(1, count + 1)]


def make_engine(settings, repos, gateway):
    async def no_sleep(_seconds):
        await asyncio.sleep(0)
    return TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=no_sleep)


@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', ['transfer', 'batch'])
async def test_five_downloads_overlap_one_upload_with_bounded_lookahead_and_exact_order(settings, repos, workflow):
    gateway = PipelineGateway(media(10))
    gateway.download_gates = {i: asyncio.Event() for i in range(1, 6)}
    gateway.upload_gates[1] = asyncio.Event()
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', start_id=1, end_id=10), 5, workflow=workflow)
    try:
        await wait_for(lambda: gateway.active_downloads == 5)
        for i in (5, 4, 3, 2):
            gateway.download_gates[i].set()
        await wait_for(lambda: {2, 3, 4, 5, 6}.issubset(gateway.download_done))
        assert not gateway.upload_order
        gateway.download_gates[1].set()
        await wait_for(lambda: gateway.active_uploads == 1)
        assert gateway.upload_order == [(-2002, [1])]
        assert set(gateway.download_calls) == set(range(1, 7))
        runtime = engine.get_runtime(run_id)
        assert runtime.run.current_message_id == 1 and runtime.run.last_committed_id is None
        gateway.upload_gates[1].set()
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert gateway.upload_order == [(-2002, [i]) for i in range(1, 11)]
        assert gateway.max_downloads == 5 and gateway.max_uploads == 1
        assert Counter(gateway.download_calls) == Counter(range(1, 11))
        assert runtime.run.last_committed_id == 10 and runtime.run.counters['completed'] == 10
        assert runtime.download_pipeline is None and not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_skip_current_keeps_other_prefetched_downloads(settings, repos):
    gateway = PipelineGateway(media(8))
    gateway.download_gates[1] = asyncio.Event()
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=8), 5)
    try:
        await wait_for(lambda: {2, 3, 4, 5, 6}.issubset(gateway.download_done))
        await engine.skip_current(run_id)
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert gateway.upload_order == [(-2002, [i]) for i in range(2, 9)]
        assert gateway.download_cancelled == [1]
        assert Counter(gateway.download_calls) == Counter(range(1, 9))
        assert runtime.run.counters['skipped'] == 1 and runtime.run.counters['completed'] == 7
        assert not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_skip_long_album_does_not_start_its_unqueued_tail(settings, repos):
    items = media(11)
    for item in items[:10]:
        item.media_group_id = 'album'
    gateway = PipelineGateway(items)
    gateway.download_gates = {i: asyncio.Event() for i in range(1, 7)}
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=11), 5)
    try:
        await wait_for(lambda: gateway.active_downloads == 5)
        await engine.skip_current(run_id)
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert not set(range(7, 11)).intersection(gateway.download_calls)
        assert gateway.upload_order == [(-2002, [11])]
        assert runtime.run.counters['skipped'] == 10 and runtime.run.counters['completed'] == 1
        assert gateway.active_downloads == 0 and not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('stage', ['download', 'upload'])
@pytest.mark.parametrize('shutdown', [False, True])
async def test_stop_or_shutdown_cancels_every_worker_and_cleans_files(settings, repos, stage, shutdown):
    gateway = PipelineGateway(media(8))
    gateway.download_gates = {i: asyncio.Event() for i in range(1 if stage == 'download' else 2, 9)}
    gateway.upload_gates[1] = asyncio.Event()
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=8), 5)
    try:
        await wait_for(lambda: gateway.active_downloads == 5)
        if stage == 'upload':
            await wait_for(lambda: gateway.active_uploads == 1)
        runtime = engine.get_runtime(run_id)
        if shutdown:
            await engine.shutdown()
        else:
            await engine.stop(run_id)
        await asyncio.wait_for(asyncio.gather(runtime.task, return_exceptions=True), timeout=2)
        assert gateway.active_downloads == gateway.active_uploads == 0
        assert runtime.download_pipeline is None and runtime.media_cache is None
        assert not Path(runtime.temp_dir).exists()
        assert gateway.discarded
        assert runtime.run.last_committed_id is None
        if not shutdown:
            assert runtime.run.status is RunStatus.CANCELLED
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_pause_blocks_new_downloads_and_ordered_upload_until_resume(settings, repos):
    gateway = PipelineGateway(media(8))
    gateway.download_gates = {i: asyncio.Event() for i in range(1, 6)}
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=8), 5)
    try:
        await wait_for(lambda: gateway.active_downloads == 5)
        await engine.pause(run_id)
        for gate in gateway.download_gates.values():
            gate.set()
        await wait_for(lambda: len(gateway.download_done) == 5)
        await asyncio.sleep(0.03)
        assert not gateway.upload_order and set(gateway.download_calls) == set(range(1, 6))
        await engine.resume(run_id)
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert gateway.upload_order == [(-2002, [i]) for i in range(1, 9)]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [TransientError('temporary'), PermanentError('unavailable')])
async def test_prefetch_error_is_handled_in_source_order_with_existing_retry_policy(settings, repos, failure):
    gateway = PipelineGateway(media(5))
    gateway.failures[2] = [failure]
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=5), 5)
    try:
        runtime = await run_engine(engine, run_id)
        await runtime.task
        expected = [1, 3, 4, 5] if isinstance(failure, PermanentError) else [1, 2, 3, 4, 5]
        assert gateway.upload_order == [(-2002, [i]) for i in expected]
        assert gateway.download_calls.count(2) == (1 if isinstance(failure, PermanentError) else 2)
        assert runtime.run.counters['completed'] == len(expected)
        assert runtime.run.counters['failed'] == 5 - len(expected)
        if isinstance(failure, PermanentError):
            failed_item = next(item for item in runtime.run.skipped_items if item["message_id"] == 2)
            assert failed_item["link"] == gateway.messages[2].link
            assert failed_item["reason"].startswith("Failed:")
        assert not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_album_text_and_multiple_destinations_preserve_source_order_and_thumbnails(settings, repos):
    items = media(4)
    items[0].media_group_id = items[1].media_group_id = 'album'
    items[2] = message(3, text='text-3', reply_to=2)
    gateway = PipelineGateway(items)
    gateway.download_gates[1] = asyncio.Event()
    engine = make_engine(replace(settings, fetch_window=1), repos, gateway)
    run_id = await engine.start(make_config(destinations=[-2002, -2003], mode='download_upload', count=4,
        options={'preserve_thumbnail': True}), 5)
    try:
        await wait_for(lambda: 2 in gateway.download_done)
        assert not gateway.upload_order
        gateway.download_gates[1].set()
        runtime = await run_engine(engine, run_id)
        await runtime.task
        for destination in (-2002, -2003):
            assert [ids for dest, ids in gateway.upload_order if dest == destination] == [[1, 2], [3], [4]]
        assert Counter(gateway.download_calls) == Counter([1, 2, 4])
        assert gateway.album_calls == 2 and runtime.run.counters['completed'] == 4
        assert not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('parallel', [False, True])
async def test_one_worker_setting_or_disabled_parallel_transfer_keeps_sequential_downloads(settings, repos, parallel):
    gateway = PipelineGateway(media(3))
    gateway.upload_gates[1] = asyncio.Event()
    settings = replace(settings, download_prefetch_workers=1 if parallel else 5)
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=3,
        options={'parallel_transfer': parallel}), 5)
    try:
        await wait_for(lambda: gateway.active_uploads == 1)
        assert gateway.download_calls == [1]
        gateway.upload_gates[1].set()
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert gateway.upload_calls == [1, 2, 3] and gateway.max_downloads == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_prefetch_floodwait_pauses_new_requests_and_uploads_without_repeating_elapsed_wait(settings, repos):
    gateway = PipelineGateway(media(8))
    gateway.download_gates[1] = asyncio.Event()
    gateway.failures[2] = [FloodWaitError(1, 'user', gateway.account_id, 'download')]
    engine = make_engine(settings, repos, gateway)
    engine._sleep = asyncio.sleep
    run_id = await engine.start(make_config(mode='download_upload', count=8), 5)
    try:
        async def wait_for_cooldown():
            for _ in range(200):
                if await repos.floodwaits.remaining('user', gateway.account_id) > 0:
                    return
                await asyncio.sleep(0.005)
            raise AssertionError('download worker did not publish the account cooldown')
        await wait_for_cooldown()
        gateway.download_gates[1].set()
        await asyncio.sleep(0.05)
        assert not gateway.upload_order
        assert 6 not in gateway.download_calls
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert gateway.upload_order == [(-2002, [i]) for i in range(1, 9)]
        assert gateway.download_calls.count(2) == 2
        assert await repos.floodwaits.remaining('user', gateway.account_id) == 0
        assert not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_already_delivered_media_are_not_downloaded_or_uploaded_again(settings, repos):
    gateway = PipelineGateway(media(4))
    for i in range(1, 5):
        await repos.dedup.add(5, -1001, i, -2002)
    engine = make_engine(settings, repos, gateway)
    run_id = await engine.start(make_config(mode='download_upload', count=4), 5)
    try:
        runtime = await run_engine(engine, run_id)
        await runtime.task
        assert not gateway.download_calls and not gateway.upload_order
        assert runtime.run.counters['skipped'] == 4
        assert not Path(runtime.temp_dir).exists()
    finally:
        await engine.shutdown()
