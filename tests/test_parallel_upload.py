from __future__ import annotations

import asyncio
import io
from math import ceil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyrogram import Client, raw

from tgtransfer.telegram import upload


class FakeSession:
    def __init__(self):
        self.parts = {}
        self.active = 0
        self.maximum = 0
        self.stopped = False
        self.failure = None
        self.block = False
        self.started_part = asyncio.Event()

    async def start(self):
        pass

    async def stop(self):
        assert self.active == 0
        self.stopped = True

    async def invoke(self, request, **kwargs):
        self.active += 1
        self.maximum = max(self.maximum, self.active)
        self.started_part.set()
        try:
            if self.block:
                await asyncio.Future()
            await asyncio.sleep(0.001)
            if request.file_part == 1:
                if self.failure == 'rejected':
                    return False
                if self.failure == 'network':
                    raise ConnectionError('connection lost')
            assert request.file_part not in self.parts
            self.parts[request.file_part] = request.bytes
            return True
        finally:
            self.active -= 1


def client_stub():
    return SimpleNamespace(
        save_file_semaphore=asyncio.Semaphore(1),
        me=SimpleNamespace(is_premium=False), rnd_id=lambda: 12345,
        storage=SimpleNamespace(dc_id=AsyncMock(return_value=1),
            auth_key=AsyncMock(return_value=b'key'), test_mode=AsyncMock(return_value=False)),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [1, 4, 16, 100])
async def test_parallel_upload_preserves_bytes_and_obeys_worker_limit(tmp_path, monkeypatch, workers):
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    monkeypatch.setattr(upload, 'BIG_FILE_THRESHOLD', 8)
    session = FakeSession()
    monkeypatch.setattr(upload, 'Session', lambda *args, **kwargs: session)
    payload = bytes(range(138))
    path = tmp_path / 'video.mp4'
    path.write_bytes(payload)
    progress = []
    async def report(current, total, tag):
        assert tag == 'video'
        progress.append((current, total))
    result = await upload.parallel_upload(client_stub(), path, workers=workers, progress=report, progress_args=('video',))
    assert isinstance(result, raw.types.InputFileBig)
    assert result.parts == ceil(len(payload) / 4)
    assert result.name == 'video.mp4'
    assert b''.join(session.parts[index] for index in sorted(session.parts)) == payload
    assert session.maximum == min(workers, 16)
    assert session.stopped
    assert progress[-1] == (len(payload), len(payload))
    assert [current for current, _ in progress] == sorted(current for current, _ in progress)


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['rejected', 'network'])
async def test_upload_failure_cancels_workers_and_closes_session(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    session = FakeSession()
    session.failure = failure
    monkeypatch.setattr(upload, 'Session', lambda *args, **kwargs: session)
    path = tmp_path / 'video.mp4'
    path.write_bytes(bytes(range(138)))
    with pytest.raises((OSError, ConnectionError)):
        await upload.parallel_upload(client_stub(), path, workers=16)
    assert session.stopped
    assert session.active == 0
    # The source handle is closed even on failure (important on Windows).
    path.unlink()


@pytest.mark.asyncio
async def test_cancelled_upload_waits_for_workers_before_session_stop(tmp_path, monkeypatch):
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    session = FakeSession()
    session.block = True
    monkeypatch.setattr(upload, 'Session', lambda *args, **kwargs: session)
    path = tmp_path / 'video.mp4'
    path.write_bytes(bytes(range(138)))
    task = asyncio.create_task(upload.parallel_upload(client_stub(), path, workers=16))
    await asyncio.wait_for(session.started_part.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert session.stopped
    assert session.active == 0
    path.unlink()


@pytest.mark.asyncio
async def test_transfer_client_dispatches_large_files_and_preserves_repairs(tmp_path, monkeypatch):
    monkeypatch.setattr(upload, 'PARALLEL_UPLOAD_MIN', 8)
    fast = AsyncMock(return_value='fast-file')
    original = AsyncMock(return_value='original-file')
    monkeypatch.setattr(upload, 'parallel_upload', fast)
    monkeypatch.setattr(Client, 'save_file', original)
    path = tmp_path / 'video.mp4'
    path.write_bytes(bytes(range(20)))
    client = upload.TransferClient('test', api_id=123, api_hash='test', in_memory=True, upload_part_workers=100)
    try:
        assert await client.save_file(path) == 'fast-file'
        assert fast.call_args.kwargs['workers'] == 16
        assert await client.save_file(path, file_id=7, file_part=1) == 'original-file'
        assert await client.save_file(io.BytesIO(b'video')) == 'original-file'
        path.write_bytes(b'small')
        assert await client.save_file(path) == 'original-file'
        assert original.await_count == 3
    finally:
        client.executor.shutdown(wait=False)

@pytest.mark.asyncio
async def test_large_upload_preserves_binary_at_real_chunk_boundaries(tmp_path, monkeypatch):
    import hashlib
    session = FakeSession()
    monkeypatch.setattr(upload, 'Session', lambda *args, **kwargs: session)
    payload = hashlib.shake_256(b'large video upload integrity').digest(upload.PART_SIZE * 21 + 137)
    path = tmp_path / 'large.mp4'
    path.write_bytes(payload)
    result = await upload.parallel_upload(client_stub(), path, workers=16)
    assert result.parts == 22
    reconstructed = b''.join(session.parts[index] for index in range(result.parts))
    assert hashlib.sha256(reconstructed).digest() == hashlib.sha256(payload).digest()
    assert session.stopped

@pytest.mark.asyncio
async def test_small_parallel_upload_uses_ordered_md5_and_small_file_parts(tmp_path, monkeypatch):
    import hashlib
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    monkeypatch.setattr(upload, 'BIG_FILE_THRESHOLD', 1024)
    sessions = []
    class SmallSession(FakeSession):
        async def invoke(self, request, **kwargs):
            assert isinstance(request, raw.functions.upload.SaveFilePart)
            return await super().invoke(request, **kwargs)
    def create_session(*args, **kwargs):
        session = SmallSession()
        sessions.append(session)
        return session
    monkeypatch.setattr(upload, 'Session', create_session)
    payload = bytes(range(138))
    path = tmp_path / 'small-video.mp4'
    path.write_bytes(payload)
    result = await upload.parallel_upload(client_stub(), path, workers=16, connections=4)
    assert isinstance(result, raw.types.InputFile)
    assert result.md5_checksum == hashlib.md5(payload).hexdigest()
    parts = {part: chunk for session in sessions for part, chunk in session.parts.items()}
    assert b''.join(parts[index] for index in sorted(parts)) == payload
    assert len(sessions) == 4
    assert all(session.stopped for session in sessions)


@pytest.mark.asyncio
@pytest.mark.parametrize('connections', [1, 2, 4, 100])
async def test_parallel_upload_distributes_workers_over_connections(tmp_path, monkeypatch, connections):
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    sessions = []
    def create_session(*args, **kwargs):
        session = FakeSession()
        sessions.append(session)
        return session
    monkeypatch.setattr(upload, 'Session', create_session)
    payload = bytes(range(138))
    path = tmp_path / 'video.mp4'
    path.write_bytes(payload)
    await upload.parallel_upload(client_stub(), path, workers=16, connections=connections)
    assert len(sessions) == min(connections, 4)
    assert sum(len(session.parts) for session in sessions) == ceil(len(payload) / 4)
    assert all(session.parts and session.stopped for session in sessions)
    assert all(session.maximum <= ceil(16 / len(sessions)) for session in sessions)
    parts = {part: chunk for session in sessions for part, chunk in session.parts.items()}
    assert b''.join(parts[index] for index in sorted(parts)) == payload


@pytest.mark.asyncio
async def test_multiple_files_share_account_wide_inflight_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(upload, 'PART_SIZE', 4)
    active = 0
    maximum = 0
    sessions = []
    class TrackingSession(FakeSession):
        async def invoke(self, request, **kwargs):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            try:
                return await super().invoke(request, **kwargs)
            finally:
                active -= 1
    def create_session(*args, **kwargs):
        session = TrackingSession()
        sessions.append(session)
        return session
    monkeypatch.setattr(upload, 'Session', create_session)
    client = client_stub()
    client.save_file_semaphore = asyncio.Semaphore(2)
    client.upload_part_semaphore = asyncio.Semaphore(16)
    client.rnd_id = iter(range(1, 100)).__next__
    paths = [tmp_path / f'{index}.mp4' for index in (1, 2)]
    for path in paths:
        path.write_bytes(bytes(range(138)))
    await asyncio.gather(*(upload.parallel_upload(client, path, workers=16, connections=4) for path in paths))
    assert maximum == 16
    assert active == 0
    assert all(session.stopped for session in sessions)


@pytest.mark.asyncio
async def test_connection_start_failure_closes_every_started_connection(tmp_path, monkeypatch):
    sessions = []
    class BrokenSession(FakeSession):
        async def start(self):
            raise ConnectionError('cannot open media connection')
    def create_session(*args, **kwargs):
        session = BrokenSession() if not sessions else FakeSession()
        sessions.append(session)
        return session
    monkeypatch.setattr(upload, 'Session', create_session)
    path = tmp_path / 'video.mp4'
    path.write_bytes(b'a' * 2 * upload.PART_SIZE)
    with pytest.raises(ConnectionError, match='cannot open'):
        await upload.parallel_upload(client_stub(), path, workers=16, connections=4)
    assert all(session.stopped for session in sessions)
    path.unlink()
