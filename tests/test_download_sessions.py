from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyrogram import Client, errors, raw
from pyrogram.file_id import FileType

from tgtransfer.telegram import download_sessions as ds, parallel
from tgtransfer.telegram.download_sessions import DownloadSessionManager
from tgtransfer.telegram.gateway import ExpiredFileReferenceError, TransientError
from tgtransfer.telegram.pyrogram_gateway import PyrogramGateway, to_message_ref
from tgtransfer.telegram.upload import TransferClient
from tests.conftest import message
from tgtransfer.transfer.models import MediaKind


@pytest.mark.asyncio
async def test_transfer_client_floodwait_pauses_subsequent_account_requests(monkeypatch):
    calls = []

    async def invoke(self, query, retries=10, timeout=15, sleep_threshold=None):
        calls.append((query, sleep_threshold, asyncio.get_running_loop().time()))
        if query == "flood":
            raise errors.FloodWait(1)
        return query

    monkeypatch.setattr(Client, "invoke", invoke)
    client = TransferClient("floodwait-test", api_id=123, api_hash="test",
        in_memory=True, floodwait_margin=0)
    try:
        with pytest.raises(errors.FloodWait):
            await client.invoke("flood")
        waiting = asyncio.create_task(client.invoke("after-floodwait"))
        await asyncio.sleep(0.05)
        assert not waiting.done()
        assert await asyncio.wait_for(waiting, timeout=1.5) == "after-floodwait"
        assert calls[0][1] == calls[1][1] == 0
        assert calls[1][2] - calls[0][2] >= 0.9
    finally:
        await client.download_sessions.close()


def decoded(dc_id=4, file_type=FileType.VIDEO):
    return SimpleNamespace(dc_id=dc_id, file_type=file_type, media_id=123,
        access_hash=456, file_reference=b'reference', thumbnail_size='')


@pytest.mark.asyncio
async def test_floodwait_releases_queued_download_requests_gradually(monkeypatch):
    client = SimpleNamespace(wait_for_floodwait=AsyncMock(), note_floodwait=AsyncMock())
    manager = DownloadSessionManager(client, workers=16)
    monkeypatch.setattr(ds, 'DOWNLOAD_FLOODWAIT_RESUME_SPACING', 0.01)
    await manager.note_floodwait(0.01)

    started = []

    async def waiter():
        await manager.wait_for_floodwait()
        started.append(asyncio.get_running_loop().time())

    await asyncio.gather(*(waiter() for _ in range(4)))

    assert started == sorted(started)
    # Timer granularity varies on Windows; one reserved release interval is
    # enough to prove the waiters were not released in one burst.
    assert started[-1] - started[0] >= 0.005


@pytest.mark.asyncio
async def test_download_floodwait_margin_is_not_applied_twice():
    client = SimpleNamespace(
        floodwait_margin=2,
        wait_for_floodwait=AsyncMock(),
        note_floodwait=AsyncMock(),
    )
    manager = DownloadSessionManager(client, workers=16, request_interval=.25)

    await manager.note_floodwait(3)

    # The manager uses its padded deadline locally, while TransferClient owns
    # the same margin for its account-wide deadline.
    client.note_floodwait.assert_awaited_once_with(3.0)


@pytest.mark.asyncio
async def test_download_request_pacing_spaces_new_chunk_requests():
    manager = DownloadSessionManager(SimpleNamespace(), workers=16, request_interval=.01)
    started = []

    async def request():
        await manager.wait_for_request_pace()
        started.append(asyncio.get_running_loop().time())

    await asyncio.gather(*(request() for _ in range(4)))

    assert started[-1] - started[0] >= .02


@pytest.mark.asyncio
async def test_media_floodwait_backs_off_one_burst_without_account_cooldown():
    manager = DownloadSessionManager(SimpleNamespace(), workers=16, request_interval=.2)

    await manager.note_media_floodwait(4)
    await manager.note_media_floodwait(4)

    assert manager._adaptive_request_interval == pytest.approx(.25)
    assert manager._adaptive_until - manager._last_media_backoff_at == pytest.approx(
        ds.DOWNLOAD_MEDIA_BACKOFF_STABLE_SECONDS
    )


def test_message_ref_uses_known_source_when_pyrogram_omits_chat():
    """Partial get_messages results must not crash an entire transfer range."""
    raw = SimpleNamespace(
        chat=None, id=77, link=None, service=None, photo=None, video=None,
        video_note=None, animation=None, document=None, audio=None, voice=None,
        sticker=None, media=None, poll=None, web_page_preview=None, text="post",
        entities=None, caption=None, caption_entities=None, date=None,
        media_group_id=None, reply_to_message_id=None, has_protected_content=False,
    )

    ref = to_message_ref(raw, fallback_chat_id=-1001234567890)

    assert ref.chat_id == -1001234567890
    assert ref.message_id == 77
    assert ref.link.endswith("/77")


class Harness:
    def __init__(self, monkeypatch, payload=bytes(range(126)), *, home_dc=1, workers=16,
                 resume_retries=0, request_timeout=900):
        self.payload = payload
        self.sessions = []
        self.authorized = {b'home-key'}
        self.imports = 0
        self.exports = 0
        self.auth_creates = 0
        self.active = 0
        self.maximum = 0
        self.failure = None
        self.failures_at = {}
        self.completed_offsets = set()
        self.bad_imports = 0
        self.start_failure = False
        self.start_block = False
        self.block = False
        self.blocked_sessions = set()
        self.response_delays = {}
        self.release_sessions = asyncio.Event()
        self.before_response = None
        self.all_requests_started = asyncio.Event()
        self.start_requests = asyncio.Event()
        self.client = SimpleNamespace(storage=SimpleNamespace(dc_id=AsyncMock(return_value=home_dc),
            auth_key=AsyncMock(return_value=b'home-key'), test_mode=AsyncMock(return_value=False)),
            invoke=self.export)
        self.manager = DownloadSessionManager(self.client, workers=workers, request_timeout=request_timeout)
        self.client.download_sessions = self.manager
        monkeypatch.setattr(ds, 'Session', self.session)
        monkeypatch.setattr(ds, 'Auth', lambda *_args: SimpleNamespace(create=self.create_key))
        monkeypatch.setattr(ds, 'CHUNK_SIZE', 4)
        monkeypatch.setattr(parallel, 'PYROGRAM_CHUNK_SIZE', 4)
        monkeypatch.setattr(parallel.FileId, 'decode', staticmethod(lambda _: decoded()))
        monkeypatch.setattr(parallel, 'DOWNLOAD_RESUME_RETRIES', resume_retries)
        monkeypatch.setattr(parallel, 'DOWNLOAD_RESUME_DELAY', 0)

    async def create_key(self):
        self.auth_creates += 1
        await asyncio.sleep(0)
        return f'media-key-{self.auth_creates}'.encode()

    async def export(self, request, **kwargs):
        assert isinstance(request, raw.functions.auth.ExportAuthorization)
        assert kwargs['sleep_threshold'] == 0
        self.exports += 1
        return SimpleNamespace(id=1, bytes=b'authorization')

    def session(self, _client, dc_id, key, _test_mode, *, is_media):
        assert is_media
        harness = self
        class FakeSession:
            connection = True
            def __init__(self):
                self.stopped = False
                self.active = 0
                self.maximum_active = 0
                self.requests = []
                self.results = {}
                self.dc_id = dc_id
                self.key = key
                self.index = len(harness.sessions)
            async def start(self):
                harness.start_requests.set()
                if harness.start_block:
                    await asyncio.Future()
                await asyncio.sleep(0)
                if harness.start_failure:
                    raise ConnectionError('startup failed')
            async def stop(self):
                assert self.active == 0
                self.stopped = True
            async def invoke(self, request, **kwargs):
                assert kwargs['sleep_threshold'] == 0
                if isinstance(request, raw.functions.auth.ImportAuthorization):
                    harness.imports += 1
                    if harness.bad_imports:
                        harness.bad_imports -= 1
                        raise errors.AuthBytesInvalid()
                    harness.authorized.add(key)
                    return True
                assert key in harness.authorized, 'Data requested before authorization completed'
                assert isinstance(request, raw.functions.upload.GetFile)
                assert kwargs['timeout'] == harness.manager.request_timeout
                assert kwargs['retries'] == 0
                assert request.limit == ds.CHUNK_SIZE and request.offset % ds.CHUNK_SIZE == 0
                assert request.cdn_supported
                assert request.offset not in harness.completed_offsets, 'A completed chunk was requested again'
                self.requests.append(request)
                response_token = object()
                self.results[response_token] = True
                self.active += 1
                self.maximum_active = max(self.maximum_active, self.active)
                harness.active += 1
                harness.maximum = max(harness.maximum, harness.active)
                if harness.active >= 8:
                    harness.all_requests_started.set()
                cancelled = False
                try:
                    if harness.block:
                        await asyncio.Future()
                    if self.index in harness.blocked_sessions:
                        await harness.release_sessions.wait()
                    await asyncio.sleep(0.001)
                    failures = harness.failures_at.get(request.offset)
                    if failures:
                        raise failures.pop(0)
                    if harness.failure is not None:
                        failure, harness.failure = harness.failure, None
                        if isinstance(failure, BaseException):
                            raise failure
                        return failure
                    delay = harness.response_delays.get(self.index, 0)
                    if delay:
                        await asyncio.sleep(delay)
                    if harness.before_response is not None:
                        await harness.before_response(self, request)
                    return raw.types.upload.File(type=raw.types.storage.FileUnknown(), mtime=0,
                        bytes=harness.payload[request.offset:request.offset + request.limit])
                except asyncio.CancelledError:
                    cancelled = True
                    raise
                finally:
                    # Match Pyrofork: a cancelled send leaves its waiter for
                    # the pool wrapper to clean up.
                    if not cancelled:
                        self.results.pop(response_token, None)
                    self.active -= 1
                    harness.active -= 1
        session = FakeSession()
        self.sessions.append(session)
        return session

    async def download(self, path, *, workers=16, timeout=1):
        return await parallel.parallel_download(self.client, 'encoded', len(self.payload), str(path),
            workers=workers, stall_timeout=timeout)


@pytest.mark.asyncio
async def test_foreign_dc_authorizes_once_and_all_first_chunks_run_concurrently(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.block = True
    task = asyncio.create_task(harness.download(tmp_path / 'video.mp4'))
    try:
        await asyncio.wait_for(harness.all_requests_started.wait(), timeout=2)
        assert harness.active == 16 and len(harness.sessions) == 4
        assert all(session.maximum_active <= 4 for session in harness.sessions)
        assert harness.exports == harness.imports == harness.auth_creates == 1
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await harness.manager.close()
    assert all(session.stopped for session in harness.sessions)
    assert harness.active == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('home_dc', [1, 4])
async def test_download_pool_preserves_bytes_and_reuses_connections_across_files(tmp_path, monkeypatch, home_dc):
    harness = Harness(monkeypatch, home_dc=home_dc)
    for index in range(2):
        path = tmp_path / f'{index}.mp4'
        assert await harness.download(path) == str(path)
        assert path.read_bytes() == harness.payload
        assert len(harness.sessions) == 4
    assert harness.exports == harness.imports == harness.auth_creates == int(home_dc != 4)
    assert harness.maximum == 16
    assert not any(session.stopped for session in harness.sessions)
    await harness.manager.close()
    assert all(session.stopped for session in harness.sessions)


@pytest.mark.asyncio
async def test_penalizing_one_slow_connection_does_not_quarantine_other_connections(
    tmp_path, monkeypatch,
):
    harness = Harness(monkeypatch)
    await harness.download(tmp_path / 'warmup.mp4')
    pool = harness.manager.pools[4]
    before = pool.cooldown_until.copy()

    pool.avoid_connection(1)

    assert pool.cooldown_until[0] == before[0]
    assert pool.cooldown_until[1] > before[1]
    assert pool.cooldown_until[2:] == before[2:]
    await harness.manager.close()


@pytest.mark.asyncio
async def test_repeated_connection_failures_increase_cooldown_and_success_resets_it(
    tmp_path, monkeypatch,
):
    harness = Harness(monkeypatch)
    await harness.download(tmp_path / 'warmup.mp4')
    pool = harness.manager.pools[4]

    before = ds.time.monotonic()
    pool.avoid_connection(1)
    first_cooldown = pool.cooldown_until[1]
    pool.avoid_connection(1)
    second_cooldown = pool.cooldown_until[1]

    assert first_cooldown - before >= ds.DOWNLOAD_CONNECTION_COOLDOWN
    assert second_cooldown - first_cooldown >= ds.DOWNLOAD_CONNECTION_COOLDOWN
    assert pool.connection_failures[1] == 2
    pool.cooldown_until[1] = 0
    async for _ in pool.get_file(
        decoded(), len(harness.payload), limit=1, offset=0,
        connection_history={0, 2, 3},
    ):
        pass
    assert pool.connection_failures[1] == 0
    assert pool.cooldown_until[1] == 0
    await harness.manager.close()


@pytest.mark.asyncio
async def test_download_scheduler_prefers_connections_with_lower_estimated_work(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, payload=bytes(range(256)), workers=8)
    harness.response_delays = {1: 0.03, 2: 0.03, 3: 0.03}
    path = tmp_path / 'adaptive-scheduler.mp4'

    await harness.download(path, workers=8)

    request_counts = [len(session.requests) for session in harness.sessions]
    assert path.read_bytes() == harness.payload
    assert request_counts[0] > max(request_counts[1:])
    await harness.manager.close()


@pytest.mark.asyncio
async def test_simultaneous_downloads_share_pool_and_account_worker_limit(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    await asyncio.gather(*(harness.download(tmp_path / f'{index}.mp4') for index in range(3)))
    assert harness.maximum == 16 and len(harness.sessions) == 4
    assert harness.exports == harness.imports == harness.auth_creates == 1
    assert all((tmp_path / f'{index}.mp4').read_bytes() == harness.payload for index in range(3))
    await harness.manager.close()


@pytest.mark.asyncio
async def test_expired_foreign_dc_authorization_reopens_pool(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.failure = errors.AuthKeyUnregistered()
    with pytest.raises((ConnectionError, TransientError)):
        await harness.download(tmp_path / 'video.mp4')
    assert all(session.stopped for session in harness.sessions)
    assert not harness.manager.all_pools
    await harness.download(tmp_path / 'video.mp4')
    assert (tmp_path / 'video.mp4').read_bytes() == harness.payload
    assert harness.exports == 2 and len(harness.sessions) == 8
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('bad_imports, succeeds', [(1, True), (10, False)])
async def test_foreign_authorization_retries_with_fresh_export_and_has_a_bound(tmp_path, monkeypatch, bad_imports, succeeds):
    harness = Harness(monkeypatch)
    harness.bad_imports = bad_imports
    if succeeds:
        await harness.download(tmp_path / 'video.mp4')
        assert harness.exports == harness.imports == 2
    else:
        with pytest.raises(TransientError, match='authorize'):
            await harness.download(tmp_path / 'video.mp4')
        assert harness.exports == harness.imports == 3
        assert all(session.stopped for session in harness.sessions)
        assert not harness.manager.all_pools
    await harness.manager.close()


@pytest.mark.asyncio
async def test_pool_start_failure_closes_all_connections_and_retry_can_succeed(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.start_failure = True
    with pytest.raises(ConnectionError, match='startup'):
        await harness.download(tmp_path / 'video.mp4')
    assert len(harness.sessions) == 4 and all(session.stopped for session in harness.sessions)
    harness.start_failure = False
    await harness.download(tmp_path / 'video.mp4')
    assert (tmp_path / 'video.mp4').read_bytes() == harness.payload
    await harness.manager.close()


@pytest.mark.asyncio
async def test_stalled_chunks_cancel_all_requests_and_close_failed_pool(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.block = True
    with pytest.raises(asyncio.TimeoutError):
        await harness.download(tmp_path / 'video.mp4', timeout=0.05)
    assert harness.active == 0 and all(session.stopped for session in harness.sessions)
    assert not harness.manager.all_pools
    (tmp_path / 'video.mp4').unlink()
    await harness.manager.close()


@pytest.mark.asyncio
async def test_cdn_redirect_uses_pyrofork_parallel_path_without_trusting_cdn_bytes(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.failure = raw.types.upload.FileCdnRedirect(dc_id=5, file_token=b'token',
        encryption_key=b'x' * 32, encryption_iv=b'y' * 16, file_hashes=[])
    native_calls = []
    async def native(file_id, size, *, limit, offset):
        native_calls.append((offset, limit))
        for index in range(limit):
            position = (offset + index) * 4
            yield harness.payload[position:position + 4]
    harness.client.get_file = native
    await harness.download(tmp_path / 'video.mp4')
    assert len(native_calls) == 16
    assert (tmp_path / 'video.mp4').read_bytes() == harness.payload
    assert harness.manager.pools[4].invalidated is False
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure, expected', [
    (errors.FileReferenceExpired(), ExpiredFileReferenceError),
])
async def test_pooled_file_reference_errors_reach_gateway_retry_handlers(settings, tmp_path, monkeypatch, failure, expected):
    harness = Harness(monkeypatch)
    harness.failure = failure
    # The configured fixture threshold is intentionally bypassed for this small payload.
    settings = replace(settings, download_parallel_min_file_size=1)
    gateway = PyrogramGateway(harness.client, 'account', settings)
    item = message(1, kind=MediaKind.VIDEO, file_size=len(harness.payload))
    item.raw = SimpleNamespace(video=SimpleNamespace(file_id='encoded'))
    path = Path(settings.download_dir) / 'video.mp4'
    with pytest.raises(expected):
        await gateway.download_media(item, str(path))
    assert not harness.manager.pools[4].invalidated
    await harness.download(path)
    assert harness.exports == 1 and len(harness.sessions) == 4
    await harness.manager.close()


@pytest.mark.asyncio
async def test_client_termination_closes_download_connections_before_pyrofork(monkeypatch):
    client = TransferClient('test', api_id=123, api_hash='test', in_memory=True)
    order = []
    client.download_sessions.close = AsyncMock(side_effect=lambda: order.append('downloads'))
    monkeypatch.setattr(Client, 'terminate', AsyncMock(side_effect=lambda: order.append('pyrofork')))
    await client.terminate()
    assert order == ['downloads', 'pyrofork']


@pytest.mark.asyncio
@pytest.mark.parametrize('request_timeout', [900, 120])
async def test_download_request_timeout_reaches_rpc_and_is_logged(tmp_path, monkeypatch, caplog, request_timeout):
    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, request_timeout=request_timeout)
    await harness.download(tmp_path / 'timeout-config.mp4')
    assert f'request_timeout={float(request_timeout)}s' in caplog.text
    assert 'stall_timeout=1s' in caplog.text
    await harness.manager.close()


@pytest.mark.asyncio
async def test_gateway_passes_configured_slow_chunk_recovery_delays(
    settings, tmp_path, monkeypatch, caplog
):
    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch)
    settings = replace(
        settings,
        download_parallel_min_file_size=1,
        download_speculative_retries=True,
        download_straggler_delay=45,
        download_recovery_retry_delay=60,
    )
    gateway = PyrogramGateway(harness.client, 'account', settings)
    item = message(1, kind=MediaKind.VIDEO, file_size=len(harness.payload))
    item.raw = SimpleNamespace(video=SimpleNamespace(file_id='encoded'))
    path = Path(settings.download_dir) / 'configured-recovery.mp4'

    await gateway.download_media(item, str(path))

    assert 'recovery_after=45s recovery_retry_after=60s' in caplog.text
    await harness.manager.close()


@pytest.mark.asyncio
async def test_client_passes_download_timeout_to_connection_manager():
    client = TransferClient('test-timeout', api_id=123, api_hash='test', in_memory=True,
        download_request_timeout=120)
    assert client.download_sessions.request_timeout == 120
    await client.download_sessions.close()


@pytest.mark.asyncio
async def test_native_fallback_downloads_are_serialized_to_protect_authorization(settings, tmp_path):
    active = 0
    maximum = 0

    async def download_media(_source, *, file_name, progress=None):
        nonlocal active, maximum
        active += 1
        maximum = max(maximum, active)
        try:
            await asyncio.sleep(.01)
            return file_name
        finally:
            active -= 1

    client = SimpleNamespace(
        native_download_lock=asyncio.Lock(),
        download_media=download_media,
    )
    gateway = PyrogramGateway(client, 'account', settings)

    await asyncio.gather(
        gateway._native_download_media('first', str(tmp_path / 'first.bin')),
        gateway._native_download_media('second', str(tmp_path / 'second.bin')),
    )

    assert maximum == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('interrupted', [False, True])
async def test_pooled_26mb_video_is_byte_identical_at_real_chunk_boundaries(tmp_path, monkeypatch, interrupted):
    import hashlib

    payload = hashlib.shake_256(b'pooled download real video boundaries').digest(27_898_979)
    harness = Harness(monkeypatch, payload, resume_retries=3)
    monkeypatch.setattr(ds, 'CHUNK_SIZE', 1024 * 1024)
    monkeypatch.setattr(parallel, 'PYROGRAM_CHUNK_SIZE', 1024 * 1024)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    if interrupted:
        harness.failures_at[10 * 1024 * 1024] = [ConnectionError('interrupted real-size video')]
    path = tmp_path / 'real-size.mp4'
    await harness.download(path)
    assert hashlib.sha256(path.read_bytes()).digest() == hashlib.sha256(payload).digest()
    offsets = [request.offset for session in harness.sessions for request in session.requests]
    assert set(offsets) == set(range(0, len(payload), 1024 * 1024))
    assert len(harness.sessions) == 4 and harness.maximum == 16
    assert harness.imports == harness.exports == harness.auth_creates == 1
    await harness.manager.close()


@pytest.mark.asyncio
async def test_cancelled_pool_startup_closes_connections_and_retries_cleanly(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.start_block = True
    task = asyncio.create_task(harness.download(tmp_path / 'video.mp4'))
    await asyncio.wait_for(harness.start_requests.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert all(session.stopped for session in harness.sessions)
    assert not harness.manager.all_pools
    harness.start_block = False
    await harness.download(tmp_path / 'video.mp4')
    assert (tmp_path / 'video.mp4').read_bytes() == harness.payload
    await harness.manager.close()


@pytest.mark.asyncio
async def test_failure_in_one_run_keeps_shared_connections_until_other_run_finishes(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    harness.failure = ConnectionError('one failed request')
    paths = [tmp_path / f'{index}.mp4' for index in range(2)]
    await asyncio.gather(*(harness.download(path) for path in paths))
    assert all(path.read_bytes() == harness.payload for path in paths)
    assert harness.active == 0 and len(harness.sessions) == 4
    assert len(harness.manager.all_pools) == 1
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [1, 4])
async def test_account_download_limit_is_respected_even_across_concurrent_runs(tmp_path, monkeypatch, workers):
    harness = Harness(monkeypatch, workers=workers)
    await asyncio.gather(*(harness.download(tmp_path / f'{index}.mp4') for index in range(2)))
    assert harness.maximum == workers
    assert len(harness.sessions) == workers
    await harness.manager.close()


@pytest.mark.asyncio
async def test_large_file_tier_uses_16_requests_over_four_connections(tmp_path, monkeypatch):
    harness = Harness(monkeypatch)
    monkeypatch.setattr(parallel, 'LARGE_DOWNLOAD_THRESHOLD', 100)
    await harness.download(tmp_path / 'large.mp4')
    assert harness.maximum == 16 and len(harness.sessions) == 4
    assert (tmp_path / 'large.mp4').read_bytes() == harness.payload
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure, reconnects', [
    (ConnectionError('connection dropped'), False),
    (asyncio.TimeoutError(), False),
    (errors.AuthKeyUnregistered(), True),
    (errors.ServiceUnavailable(), False),
])
async def test_interrupted_download_resumes_only_missing_chunks_and_keeps_progress(
    tmp_path, monkeypatch, caplog, failure, reconnects,
):
    from collections import Counter

    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, resume_retries=3)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    # Each worker has four chunks. Fail after some chunks have already arrived.
    harness.failures_at[40] = [failure]
    path = tmp_path / 'resumed.mp4'
    progress = []
    await parallel.parallel_download(harness.client, 'encoded', len(harness.payload), str(path), workers=16,
        stall_timeout=1, progress=lambda current, total: progress.append(current), message_id=3752)
    assert path.read_bytes() == harness.payload
    requests = Counter(request.offset for session in harness.sessions for request in session.requests)
    assert requests[40] == 2
    assert harness.completed_offsets == set(range(0, len(harness.payload), 4))
    assert progress == sorted(progress) and progress[-1] == len(harness.payload)
    assert len(harness.sessions) == (8 if reconnects else 4)
    assert ('Download interrupted: msg=3752' in caplog.text) is reconnects
    assert ('resuming missing chunks' in caplog.text) is reconnects
    starts = [record for record in caplog.records if record.message.startswith('parallel download start:')]
    assert len(starts) == (2 if reconnects else 1)
    if reconnects:
        assert 'resumed_bytes=0' not in starts[-1].message
    await harness.manager.close()


@pytest.mark.asyncio
async def test_resume_handles_repeated_interruptions_after_progress_without_resetting_file(tmp_path, monkeypatch):
    from collections import Counter

    harness = Harness(monkeypatch, workers=1, resume_retries=1)
    # Each later failure occurs only after the previous chunk was successfully
    # recovered, so this is not a permanently stalled connection.
    harness.failures_at = {offset: [ConnectionError('temporary')] for offset in (8, 24, 44, 68)}
    path = tmp_path / 'multiple.mp4'
    await harness.download(path, workers=1)
    assert path.read_bytes() == harness.payload
    counts = Counter(request.offset for session in harness.sessions for request in session.requests)
    assert all(count == (2 if offset in harness.failures_at else 1) for offset, count in counts.items())
    await harness.manager.close()


@pytest.mark.asyncio
async def test_resume_stops_after_bounded_failures_with_no_progress(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, workers=1, resume_retries=2)
    harness.failures_at[0] = [ConnectionError('offline')] * 10
    with pytest.raises(ConnectionError, match='offline'):
        await harness.download(tmp_path / 'offline.mp4', workers=1)
    assert len(harness.sessions) == 3
    assert all(session.stopped for session in harness.sessions)
    await harness.manager.close()


@pytest.mark.asyncio
async def test_resume_never_marks_partial_or_invalid_chunks_as_completed(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, workers=1, resume_retries=2)
    harness.failure = raw.types.upload.File(type=raw.types.storage.FileUnknown(), mtime=0, bytes=b'ab')
    path = tmp_path / 'invalid-first-chunk.mp4'
    await harness.download(path, workers=1)
    assert path.read_bytes() == harness.payload
    first_requests = [request for session in harness.sessions for request in session.requests if request.offset == 0]
    assert len(first_requests) == 2
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [
    errors.FileReferenceExpired(),
])
async def test_engine_retry_keeps_partial_file_and_uploads_exact_bytes(settings, repos, tmp_path, monkeypatch, caplog, failure):
    from tgtransfer.transfer.engine import TransferEngine
    from tgtransfer.transfer.models import RunStatus
    from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, run_engine

    harness = Harness(monkeypatch, resume_retries=0)
    harness.failures_at[40] = [failure]
    settings = replace(settings, download_parallel_min_file_size=1)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    monkeypatch.setattr(parallel.FileId, 'decode', staticmethod(lambda value: SimpleNamespace(
        **{**vars(decoded()), 'file_reference': value.encode()})))
    item = message(1, kind=MediaKind.VIDEO, file_size=len(harness.payload))
    item.raw = SimpleNamespace(video=SimpleNamespace(file_id='encoded'))
    class ResumingGateway(FakeGateway):
        def __init__(self):
            super().__init__([item])
            self.media = PyrogramGateway(harness.client, self.account_id, settings)
            self.partial_download_bytes = self.media.partial_download_bytes
            self.discard_download_state = self.media.discard_download_state
            self.attempts = 0
            self.uploaded_bytes = None
        async def download_media(self, item, path, **kwargs):
            self.attempts += 1
            return await self.media.download_media(item, path, **kwargs)
        async def get_message(self, *args, **kwargs):
            result = await super().get_message(*args, **kwargs)
            result.raw.video.file_id = 'refreshed-reference'
            return result
        async def upload_media(self, destination, path, *args, **kwargs):
            self.uploaded_bytes = Path(path).read_bytes()
            return await super().upload_media(destination, path, *args, **kwargs)
    gateway = ResumingGateway()
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink(), sleep=lambda _: asyncio.sleep(0))
    caplog.set_level('INFO', logger='tgtransfer.engine')
    run_id = await engine.start(make_config(count=1, mode='download_upload'), user_id=30)
    runtime = await run_engine(engine, run_id)
    await runtime.task
    assert runtime.run.status is RunStatus.COMPLETED
    assert gateway.attempts == 2 and gateway.uploaded_bytes == harness.payload
    assert harness.completed_offsets == set(range(0, len(harness.payload), 4))
    assert 'Download resumed: msg=1' in caplog.text
    assert harness.manager.states == {} and not runtime.download_paths
    assert not Path(runtime.temp_dir).exists()
    await engine.shutdown()
    await harness.manager.close()


@pytest.mark.asyncio
async def test_replaced_source_media_never_reuses_old_partial_bytes(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, resume_retries=0)
    harness.failures_at[40] = [ConnectionError('temporary') for _ in range(3)]
    path = tmp_path / 'replacement.mp4'
    with pytest.raises(ConnectionError):
        await harness.download(path)
    assert parallel.partial_download_bytes(harness.client, str(path)) > 0
    harness.payload = b'R' * len(harness.payload)
    updated = decoded()
    updated.media_id = 124
    monkeypatch.setattr(parallel.FileId, 'decode', staticmethod(lambda _: updated))
    await harness.download(path)
    assert path.read_bytes() == harness.payload
    assert harness.manager.states == {}
    await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [8, 16])
async def test_download_window_refills_while_other_chunks_are_still_running(tmp_path, monkeypatch, workers):
    from tests.conftest import wait_for

    harness = Harness(monkeypatch, payload=bytes(range(254)))
    monkeypatch.setattr(parallel, 'LARGE_DOWNLOAD_THRESHOLD', 100)
    harness.blocked_sessions.add(0)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    path = tmp_path / 'slow-connection.mp4'
    task = asyncio.create_task(harness.download(path, workers=workers, timeout=900))
    try:
        blocked_requests = workers // 4
        total_chunks = (len(harness.payload) + 3) // 4
        await wait_for(
            lambda: len(harness.completed_offsets) == total_chunks - blocked_requests,
            timeout=5,
        )
        assert not task.done()
        pool = harness.manager.pools[4]
        assert pool.loads[0] == blocked_requests and sum(pool.loads[1:]) == 0
        assert len(harness.sessions[0].requests) == blocked_requests
        assert sum(len(session.requests) for session in harness.sessions[1:]) == total_chunks - blocked_requests
        assert sum(len(session.requests) for session in harness.sessions) == total_chunks
        harness.release_sessions.set()
        await task
        assert path.read_bytes() == harness.payload
        assert pool.metrics()['active'] == 0
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await harness.manager.close()


@pytest.mark.asyncio
async def test_progress_logs_report_real_throughput_and_stalled_connection_state(tmp_path, monkeypatch, caplog):
    from tests.conftest import wait_for

    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch)
    harness.block = True
    monkeypatch.setattr(parallel, 'DOWNLOAD_PROGRESS_LOG_INTERVAL', 0.01)
    task = asyncio.create_task(harness.download(tmp_path / 'progress.mp4'))
    try:
        await wait_for(lambda: any('Download progress:' in record.message for record in caplog.records), timeout=2)
        assert 'scheduling=shared_queue' in caplog.text
        assert 'recent=0 B/s pool_active_requests=16' in caplog.text
        assert 'connections=[c1:active=4' in caplog.text
        assert 'oldest_request=' in caplog.text
        assert 'chunks=0/32 remaining_chunks=32 remaining_bytes=126 percent=0.00' in caplog.text
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [8, 16])
@pytest.mark.parametrize('stalled_connections', [{1, 2}, {0, 1, 2}])
async def test_spare_workers_recover_stalled_tail_without_waiting_for_hard_timeout(
    tmp_path, monkeypatch, caplog, workers, stalled_connections,
):
    from collections import Counter

    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, payload=bytes(range(254)), request_timeout=900)
    harness.blocked_sessions = stalled_connections
    monkeypatch.setattr(parallel, 'LARGE_DOWNLOAD_THRESHOLD', 100)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.05)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    writes = Counter()
    original_write = parallel._write_at
    def track_write(fd, data, position):
        writes[position] += 1
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    path = tmp_path / 'recovered-tail.mp4'
    progress = []
    try:
        await asyncio.wait_for(parallel.parallel_download(harness.client, 'encoded', len(harness.payload), str(path),
            workers=workers, stall_timeout=900, progress=lambda current, total: progress.append(current)), timeout=2)
        assert path.read_bytes() == harness.payload
        assert len(writes) == 64 and set(writes.values()) == {1}
        assert progress == sorted(progress) and progress[-1] == len(harness.payload)
        requests = Counter(request.offset for session in harness.sessions for request in session.requests)
        expected_recovered = len(stalled_connections) * (workers // 4)
        assert sum(count == 2 for count in requests.values()) == expected_recovered
        assert max(requests.values()) == 2
        assert harness.maximum <= workers and harness.active == 0
        assert len(harness.sessions) == 4 and harness.exports == 1
        assert not harness.release_sessions.is_set()
        assert not harness.manager.states
        assert harness.manager.pools[4].metrics()['active'] == 0
        assert not any(session.results for session in harness.sessions)
        assert caplog.text.count('Recovering slow download chunk:') == expected_recovered
        assert 'hard_timeout=900s' in caplog.text
        assert 'Download interrupted:' not in caplog.text
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_speculative_retries_can_be_disabled_for_slow_chunks(tmp_path, monkeypatch):
    from collections import Counter

    harness = Harness(monkeypatch, payload=bytes(range(254)), request_timeout=900)
    harness.blocked_sessions = {0}
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.01)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.002)
    path = tmp_path / 'no-speculative-retries.mp4'
    try:
        task = asyncio.create_task(parallel.parallel_download(
            harness.client,
            'encoded',
            len(harness.payload),
            str(path),
            workers=16,
            stall_timeout=900,
            speculative_retries=False,
            straggler_delay=0.01,
            recovery_retry_delay=0.01,
        ))
        await asyncio.sleep(0.05)
        harness.release_sessions.set()
        await asyncio.wait_for(task, timeout=2)

        requests = Counter(
            request.offset
            for session in harness.sessions
            for request in session.requests
        )
        assert path.read_bytes() == harness.payload
        assert len(requests) == 64
        assert set(requests.values()) == {1}
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_non_speculative_mode_replaces_stalled_request_without_waiting_for_rpc_timeout(
    tmp_path, monkeypatch, caplog,
):
    """A stuck tail must move to an idle connection even with copies disabled."""
    caplog.set_level('WARNING', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, payload=bytes(range(254)), request_timeout=900)
    harness.blocked_sessions = {0}
    monkeypatch.setattr(parallel, 'DOWNLOAD_NON_SPECULATIVE_STALL_DELAY', 0.03)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.002)
    path = tmp_path / 'replace-stalled-no-copy.mp4'
    try:
        await asyncio.wait_for(parallel.parallel_download(
            harness.client, 'encoded', len(harness.payload), str(path),
            workers=16, stall_timeout=900, speculative_retries=False,
        ), timeout=3)

        assert path.read_bytes() == harness.payload
        assert harness.maximum <= 16
        assert 'Replacing stalled download chunk without a duplicate request:' in caplog.text
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_recovery_flood_wait_retries_chunk_without_changing_limit(tmp_path, monkeypatch, caplog):
    harness = Harness(monkeypatch)
    harness.client.note_floodwait = AsyncMock()
    harness.client.wait_for_floodwait = AsyncMock()
    harness.blocked_sessions = {0}
    harness.failures_at[0] = [errors.FloodWait(1)]
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.05)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    path = tmp_path / 'recovery-flood.mp4'
    try:
        await asyncio.wait_for(harness.download(path, timeout=900), timeout=3)
        assert path.read_bytes() == harness.payload
        assert harness.manager.request_limit == 16
        assert harness.manager.slots.limit == 16
        assert 'other workers continue' in caplog.text
        harness.client.note_floodwait.assert_not_awaited()
        assert harness.active == 0 and not any(session.results for session in harness.sessions)
        assert not harness.manager.pools[4].invalidated
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_last_deferred_media_wait_retry_is_not_mistaken_for_finished_download(
    tmp_path, monkeypatch,
):
    """The scheduler must wait when its only remaining chunk is deferred."""
    harness = Harness(monkeypatch, payload=b"data")
    harness.failures_at[0] = [errors.FloodWait(1)]
    path = tmp_path / 'last-deferred-media-wait.mp4'
    try:
        await asyncio.wait_for(
            parallel.parallel_download(
                harness.client, 'encoded', len(harness.payload), str(path),
                workers=1, stall_timeout=900, speculative_retries=False,
            ),
            timeout=3,
        )

        assert path.read_bytes() == harness.payload
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_three_media_floodwaits_reconnect_locally_without_account_pause(tmp_path, monkeypatch, caplog):
    """A repeatedly throttled GetFile request must not pause the whole task."""
    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, resume_retries=1)
    harness.client.note_floodwait = AsyncMock()
    harness.client.wait_for_floodwait = AsyncMock()
    harness.failures_at[0] = [errors.FloodWait(1)] * 3
    path = tmp_path / 'three-media-waits.mp4'
    try:
        await asyncio.wait_for(harness.download(path, timeout=900), timeout=3)

        assert path.read_bytes() == harness.payload
        assert 'source media connection kept returning FloodWait' in caplog.text
        assert 'Reconnecting download:' in caplog.text
        harness.client.note_floodwait.assert_not_awaited()
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [errors.FloodWait(1), errors.FloodPremiumWait(1)])
async def test_download_request_limit_stays_at_16_after_floodwait(tmp_path, monkeypatch, failure):
    harness = Harness(monkeypatch)
    harness.failures_at[0] = [failure]
    path = tmp_path / 'adaptive-request-limit.mp4'
    try:
        await harness.download(path)
        assert harness.manager.request_limit == 16
        assert harness.manager.slots.limit == 16
        assert path.read_bytes() == harness.payload
        harness.maximum = 0

        await harness.download(path)
        assert harness.maximum == 16
        assert path.read_bytes() == harness.payload
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_download_refills_window_before_first_slow_chunk_finishes(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, payload=bytes(range(70)))
    harness.blocked_sessions = {0}
    original_write = parallel._write_at

    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)

    monkeypatch.setattr(parallel, '_write_at', track_write)
    tail_started = asyncio.Event()
    first_sixteen_completed_at_tail_start = []

    async def verify_batch_boundary(_session, request):
        if request.offset >= 16 * ds.CHUNK_SIZE:
            first_sixteen_completed_at_tail_start.append(
                {index * ds.CHUNK_SIZE for index in range(16)}
                <= harness.completed_offsets
            )
            tail_started.set()

    harness.before_response = verify_batch_boundary
    path = tmp_path / 'rolling-chunk-window.mp4'
    task = asyncio.create_task(harness.download(path, timeout=900))
    try:
        await asyncio.wait_for(tail_started.wait(), timeout=3)
        assert not all(first_sixteen_completed_at_tail_start)
        assert not task.done()
        harness.release_sessions.set()
        await asyncio.wait_for(task, timeout=3)
        requests = [
            request
            for session in harness.sessions
            for request in session.requests
        ]
        assert path.read_bytes() == harness.payload
        assert len(requests) == 18
        assert sorted(request.offset for request in requests) == [
            index * ds.CHUNK_SIZE for index in range(18)
        ]
        assert harness.maximum == 16
        assert harness.manager.request_limit == 16
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await harness.manager.close()


@pytest.mark.asyncio
async def test_cancelled_rpc_response_cleanup_preserves_other_tasks_waiters():
    from tests.conftest import wait_for

    results = ds._RequestResults()
    gate = asyncio.Event()
    async def request(key):
        results[key] = key
        try:
            await gate.wait()
            return results.pop(key)
        finally:
            results.discard_for(asyncio.current_task())
    first = asyncio.create_task(request('first'))
    second = asyncio.create_task(request('second'))
    try:
        await wait_for(lambda: len(results) == 2, timeout=2)
        first.cancel()
        await asyncio.gather(first, return_exceptions=True)
        assert results == {'second': 'second'}
        gate.set()
        assert await second == 'second'
        assert not results and not results.owners
    finally:
        first.cancel()
        second.cancel()
        await asyncio.gather(first, second, return_exceptions=True)


@pytest.mark.asyncio
async def test_original_and_recovery_response_race_writes_and_counts_each_chunk_once(tmp_path, monkeypatch):
    from collections import Counter

    harness = Harness(monkeypatch)
    harness.blocked_sessions = {0}
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.05)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    # The first two requests on connection zero are offsets 0 and 16.
    gates = {offset: asyncio.Event() for offset in (0, 16)}
    arrivals = Counter()
    async def before_response(session, request):
        if request.offset not in gates:
            return
        arrivals[request.offset] += 1
        if session.index != 0:
            harness.release_sessions.set()
        if arrivals[request.offset] == 2:
            gates[request.offset].set()
        await gates[request.offset].wait()
    harness.before_response = before_response
    writes = Counter()
    original_write = parallel._write_at
    def track_write(fd, data, position):
        writes[position] += 1
        original_write(fd, data, position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    progress = []
    async def report(current, total):
        progress.append(current)
        # Keep the winner in its callback while the other valid copy arrives.
        if any(writes[offset] for offset in gates) and current < total:
            await asyncio.sleep(0.01)
    path = tmp_path / 'racing-responses.mp4'
    try:
        await asyncio.wait_for(parallel.parallel_download(harness.client, 'encoded', len(harness.payload), str(path),
            workers=8, stall_timeout=900, progress=report), timeout=3)
        assert arrivals == {0: 2, 16: 2}
        assert path.read_bytes() == harness.payload
        assert len(writes) == 32 and set(writes.values()) == {1}
        assert progress == sorted(progress) and progress[-1] == len(harness.payload)
        assert not any(session.results for session in harness.sessions)
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_concurrent_tail_recoveries_share_account_limit_and_clean_up(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, payload=bytes(range(254)))
    harness.blocked_sessions = {1, 2}
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.05)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    paths = [tmp_path / f'concurrent-tail-{index}.mp4' for index in range(3)]
    try:
        await asyncio.wait_for(asyncio.gather(*(harness.download(path, workers=8, timeout=900)
            for path in paths)), timeout=5)
        assert all(path.read_bytes() == harness.payload for path in paths)
        assert harness.maximum <= 16 and harness.active == 0
        assert len(harness.sessions) == 4 and harness.exports == 1
        assert not any(session.results for session in harness.sessions)
        assert not harness.manager.states
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_overdue_chunk_recovers_before_the_unassigned_queue_is_empty(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, payload=bytes(range(256)) * 8)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.08)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    attempts = []
    async def before_response(session, request):
        if request.offset == 0:
            attempts.append(len(harness.completed_offsets))
            if len(attempts) == 1:
                await asyncio.Future()
    harness.before_response = before_response
    path = tmp_path / 'early-recovery.mp4'
    try:
        await asyncio.wait_for(harness.download(path, workers=8, timeout=900), timeout=5)
        assert len(attempts) == 2 and attempts[1] < len(harness.payload) // 4 - 8
        assert path.read_bytes() == harness.payload
        assert harness.maximum <= 8 and harness.active == 0
        assert not any(session.results for session in harness.sessions)
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [1, 8, 16])
@pytest.mark.parametrize('recovery_failure', ['stall', 'network'])
async def test_third_chunk_attempt_uses_another_connection_without_resetting_download(
    tmp_path, monkeypatch, caplog, workers, recovery_failure,
):
    from collections import Counter

    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch)
    monkeypatch.setattr(parallel, 'LARGE_DOWNLOAD_THRESHOLD', 100)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.08)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.06)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    connections = []
    async def before_response(session, request):
        if request.offset != 0:
            return
        connections.append(session.index)
        if len(connections) == 1:
            await asyncio.Future()
        if len(connections) == 2:
            if recovery_failure == 'network':
                raise ConnectionError('recovery connection dropped')
            await asyncio.Future()
    harness.before_response = before_response
    writes = Counter()
    original_write = parallel._write_at
    def track_write(fd, data, position):
        writes[position] += 1
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    progress = []
    path = tmp_path / 'third-attempt.mp4'
    try:
        await asyncio.wait_for(parallel.parallel_download(harness.client, 'encoded', len(harness.payload), str(path),
            workers=workers, stall_timeout=900, progress=lambda current, total: progress.append(current)), timeout=3)
        assert len(connections) == len(set(connections)) == 3
        assert path.read_bytes() == harness.payload
        assert set(writes.values()) == {1} and len(writes) == 32
        assert progress == sorted(progress) and progress[-1] == len(harness.payload)
        assert harness.maximum <= workers and harness.active == 0
        assert len(harness.sessions) == 4 and harness.exports == 1
        assert not any(session.results for session in harness.sessions)
        assert 'chunk=0 attempt=2/3' in caplog.text
        if recovery_failure == 'network':
            assert 'retrying on another connection' in caplog.text
        assert 'Download interrupted:' not in caplog.text
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('speculative_retries', [False, True])
async def test_first_chunk_request_network_error_retries_without_restarting_pool(
    tmp_path, monkeypatch, caplog, speculative_retries,
):
    caplog.set_level('WARNING', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch)
    harness.failures_at[0] = [ConnectionError('media connection dropped')]
    path = tmp_path / 'retry-first-request.mp4'
    try:
        await parallel.parallel_download(
            harness.client, 'encoded', len(harness.payload), str(path),
            workers=8, speculative_retries=speculative_retries,
        )
        assert path.read_bytes() == harness.payload
        assert sum(request.offset == 0 for session in harness.sessions for request in session.requests) == 2
        assert len(harness.sessions) == 4
        assert harness.exports == 1
        assert 'Download interrupted:' not in caplog.text
        assert 'retrying on another connection' in caplog.text
        if not speculative_retries:
            assert 'Recovering slow download chunk:' not in caplog.text
        assert harness.active == 0
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_final_speculative_attempt_can_finish_after_retry_delay(tmp_path, monkeypatch, caplog):
    harness = Harness(monkeypatch)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.02)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.02)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.002)
    attempts = []

    async def before_response(_session, request):
        if request.offset != 0:
            return
        attempts.append(len(attempts) + 1)
        if len(attempts) < parallel.DOWNLOAD_MAX_CHUNK_ATTEMPTS:
            await asyncio.Future()
        else:
            await asyncio.sleep(0.12)

    harness.before_response = before_response
    path = tmp_path / 'final-speculative-attempt.mp4'
    try:
        await asyncio.wait_for(harness.download(path, workers=8, timeout=1), timeout=2)
        assert len(attempts) == parallel.DOWNLOAD_MAX_CHUNK_ATTEMPTS
        assert path.read_bytes() == harness.payload
        assert len(harness.sessions) == 4
        assert harness.exports == 1
        assert 'Download interrupted:' not in caplog.text
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_all_workers_stalled_are_retried_then_reconnect_is_bounded(tmp_path, monkeypatch, caplog):
    from collections import Counter

    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, resume_retries=0)
    harness.block = True
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.04)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.04)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    try:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(harness.download(tmp_path / 'all-stalled.mp4', workers=8, timeout=0.1), timeout=2)
        requests = Counter(request.offset for session in harness.sessions for request in session.requests)
        # Connection balancing can leave a final retry queued behind a healthy
        # session; it must remain bounded and never exceed three attempts.
        assert 2 <= max(requests.values()) <= 3
        assert harness.maximum <= 8 and harness.active == 0
        assert not harness.manager.all_pools
        assert all(session.stopped and not session.results for session in harness.sessions)
        assert caplog.text.count('Download interrupted:') == 1
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_failed_three_attempt_cycle_reconnects_and_keeps_completed_chunks(tmp_path, monkeypatch, caplog):
    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch, resume_retries=1)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.08)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.06)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    original_write = parallel._write_at
    def track_write(fd, data, position):
        assert position not in harness.completed_offsets
        original_write(fd, data, position)
        harness.completed_offsets.add(position)
    monkeypatch.setattr(parallel, '_write_at', track_write)
    async def before_response(session, request):
        if session.index < 4 and request.offset == 0:
            await asyncio.Future()
    harness.before_response = before_response
    path = tmp_path / 'reconnected-after-three.mp4'
    try:
        await asyncio.wait_for(harness.download(path, workers=8, timeout=0.3), timeout=3)
        assert path.read_bytes() == harness.payload
        assert len(harness.sessions) == 8 and harness.exports == 2
        first_pool_requests = [request for session in harness.sessions[:4] for request in session.requests]
        assert sum(request.offset == 0 for request in first_pool_requests) == 3
        assert len(harness.completed_offsets) == 32
        assert harness.active == 0 and not any(session.results for session in harness.sessions)
        assert 'error=TimeoutError' in caplog.text
        assert 'keeping ' in caplog.text and 'resuming missing chunks' in caplog.text
    finally:
        await harness.manager.close()


@pytest.mark.asyncio
async def test_waiting_for_account_slot_does_not_consume_recovery_attempts(tmp_path, monkeypatch, caplog):
    caplog.set_level('INFO', logger='tgtransfer.telegram.parallel')
    harness = Harness(monkeypatch)
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.02)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.02)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    for _ in range(16):
        await harness.manager.slots.acquire()
    path = tmp_path / 'queued-at-account-limit.mp4'
    task = asyncio.create_task(harness.download(path, timeout=900))
    released = False
    try:
        await asyncio.sleep(0.12)
        assert not task.done() and harness.active == 0
        assert not any(session.requests for session in harness.sessions)
        assert 'Recovering slow download chunk:' not in caplog.text
        assert 'Download interrupted:' not in caplog.text
        # Restore normal thresholds before allowing actual requests through.
        monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 15)
        for _ in range(16):
            harness.manager.slots.release()
        released = True
        await asyncio.wait_for(task, timeout=3)
        assert path.read_bytes() == harness.payload
        assert 'Recovering slow download chunk:' not in caplog.text
    finally:
        if not released:
            for _ in range(16):
                harness.manager.slots.release()
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await harness.manager.close()


@pytest.mark.asyncio
async def test_concurrent_stalled_runs_recover_even_when_other_requests_are_queued(tmp_path, monkeypatch):
    harness = Harness(monkeypatch, resume_retries=0)
    harness.block = True
    monkeypatch.setattr(parallel, 'DOWNLOAD_STRAGGLER_DELAY', 0.04)
    monkeypatch.setattr(parallel, 'DOWNLOAD_RECOVERY_RETRY_DELAY', 0.04)
    monkeypatch.setattr(parallel, 'DOWNLOAD_SCHEDULER_INTERVAL', 0.005)
    try:
        results = await asyncio.wait_for(asyncio.gather(*(harness.download(tmp_path / f'stalled-{index}.mp4',
            workers=8, timeout=0.15) for index in range(3)), return_exceptions=True), timeout=3)
        assert all(isinstance(result, asyncio.TimeoutError) for result in results)
        assert harness.maximum <= 16 and harness.active == 0
        assert all(session.stopped and not session.results for session in harness.sessions)
        assert not harness.manager.all_pools
    finally:
        await harness.manager.close()
