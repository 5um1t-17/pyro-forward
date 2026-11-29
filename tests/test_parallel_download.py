from __future__ import annotations

import asyncio
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tgtransfer.telegram import parallel as parallel_module


class _FakeClient:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.calls: list[tuple[int, int]] = []
        self.storage = SimpleNamespace(dc_id=AsyncMock(return_value=1))

    async def get_file(self, _file_id, _file_size, *, limit, offset):
        self.calls.append((offset, limit))
        start = offset * parallel_module.PYROGRAM_CHUNK_SIZE
        end = min(start + limit * parallel_module.PYROGRAM_CHUNK_SIZE, len(self.payload))
        for position in range(start, end, parallel_module.PYROGRAM_CHUNK_SIZE):
            yield self.payload[position : position + parallel_module.PYROGRAM_CHUNK_SIZE]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("workers", "chunk_count", "expected_workers"),
    [(4, 27, 4), (20, 35, 16), (20, 135, 16), (16, 1, 1), (1, 27, 1)],
)
async def test_parallel_download_reuses_each_worker_session_for_a_range(
    tmp_path, monkeypatch, workers, chunk_count, expected_workers
):
    monkeypatch.setattr(parallel_module, "PYROGRAM_CHUNK_SIZE", 4)
    monkeypatch.setattr(
        parallel_module,
        "FileId",
        type("FileIdStub", (), {"decode": staticmethod(lambda value: SimpleNamespace(dc_id=2))}),
    )
    payload = bytes(index % 256 for index in range(chunk_count * 4 - 2))  # Short final chunk.
    client = _FakeClient(payload)
    destination = str(tmp_path / "media.bin")

    result = await parallel_module.parallel_download(
        client, "encoded", len(payload), destination, workers=workers
    )

    assert result == destination
    assert os.path.getsize(destination) == len(payload)
    with open(destination, "rb") as downloaded:
        assert downloaded.read() == payload
    assert len(client.calls) == expected_workers
    next_chunk = 0
    for offset, limit in sorted(client.calls):
        assert offset == next_chunk
        assert limit > 0
        next_chunk += limit
    assert next_chunk == chunk_count


@pytest.mark.asyncio
async def test_parallel_download_fails_if_a_worker_returns_incomplete_range(tmp_path, monkeypatch):
    monkeypatch.setattr(parallel_module, "PYROGRAM_CHUNK_SIZE", 4)
    monkeypatch.setattr(
        parallel_module,
        "FileId",
        type("FileIdStub", (), {"decode": staticmethod(lambda value: SimpleNamespace(dc_id=2))}),
    )

    class ShortClient(_FakeClient):
        async def get_file(self, _file_id, _file_size, *, limit, offset):
            self.calls.append((offset, limit))
            if offset == 0:
                yield b"ab"
                return
            async for chunk in super().get_file(
                _file_id, _file_size, limit=limit, offset=offset
            ):
                yield chunk

    client = ShortClient(b"abcdefghijkl")
    destination = str(tmp_path / "media.bin")

    with pytest.raises(Exception, match="download range"):
        await parallel_module.parallel_download(
            client, "encoded", 12, destination, workers=3
        )

    assert os.path.exists(destination)


@pytest.mark.asyncio
@pytest.mark.parametrize('home_dc, expected_concurrent_starts', [(1, 1), (2, 4)])
async def test_parallel_download_only_serializes_foreign_dc_session_startup(tmp_path, monkeypatch, home_dc, expected_concurrent_starts):
    monkeypatch.setattr(parallel_module, "PYROGRAM_CHUNK_SIZE", 4)
    monkeypatch.setattr(
        parallel_module,
        "FileId",
        type("FileIdStub", (), {"decode": staticmethod(lambda value: SimpleNamespace(dc_id=2))}),
    )

    class StartupTrackingClient(_FakeClient):
        def __init__(self, payload):
            super().__init__(payload)
            self.starting = 0
            self.max_starting = 0

        async def get_file(self, _file_id, _file_size, *, limit, offset):
            self.calls.append((offset, limit))
            self.starting += 1
            self.max_starting = max(self.max_starting, self.starting)
            await asyncio.sleep(0.01)
            self.starting -= 1
            start = offset * parallel_module.PYROGRAM_CHUNK_SIZE
            end = min(start + limit * parallel_module.PYROGRAM_CHUNK_SIZE, len(self.payload))
            for position in range(start, end, parallel_module.PYROGRAM_CHUNK_SIZE):
                yield self.payload[position : position + parallel_module.PYROGRAM_CHUNK_SIZE]

    client = StartupTrackingClient(b"a" * 128)
    client.storage.dc_id.return_value = home_dc
    destination = str(tmp_path / "media.bin")
    await parallel_module.parallel_download(
        client, "encoded", len(client.payload), destination, workers=4
    )

    assert len(client.calls) == 4
    assert client.max_starting == expected_concurrent_starts

@pytest.mark.asyncio
@pytest.mark.parametrize('workers', [1, 4, 16])
async def test_parallel_download_preserves_binary_at_real_chunk_boundaries(tmp_path, monkeypatch, workers):
    import hashlib

    monkeypatch.setattr(
        parallel_module, 'FileId',
        type('FileIdStub', (), {'decode': staticmethod(lambda value: SimpleNamespace(dc_id=2))}),
    )
    # Include every byte value and different content on either side of 1 MiB boundaries.
    size = parallel_module.PYROGRAM_CHUNK_SIZE * 5 + 137
    payload = hashlib.shake_256(b'video binary integrity regression').digest(size)

    class InterleavedClient(_FakeClient):
        async def get_file(self, *args, **kwargs):
            async for chunk in super().get_file(*args, **kwargs):
                await asyncio.sleep(0)
                yield chunk

    destination = str(tmp_path / 'video.mp4')
    await parallel_module.parallel_download(
        InterleavedClient(payload), 'encoded', size, destination, workers=workers,
    )
    with open(destination, 'rb') as downloaded:
        assert hashlib.sha256(downloaded.read()).digest() == hashlib.sha256(payload).digest()


@pytest.mark.asyncio
async def test_26mb_download_uses_sixteen_sessions_with_exact_bytes_and_monotonic_progress(tmp_path, monkeypatch):
    import hashlib

    monkeypatch.setattr(parallel_module, 'FileId',
        type('FileIdStub', (), {'decode': staticmethod(lambda _: SimpleNamespace(dc_id=2))}))
    # Match the size of the slow 26.6 MiB transfer reported in the logs.
    payload = hashlib.shake_256(b'medium video download').digest(27_898_979)
    class InterleavedClient(_FakeClient):
        async def get_file(self, *args, **kwargs):
            async for chunk in super().get_file(*args, **kwargs):
                await asyncio.sleep(0)
                yield chunk
    client = InterleavedClient(payload)
    progress = []
    destination = str(tmp_path / 'medium.mp4')
    await parallel_module.parallel_download(client, 'encoded', len(payload), destination,
        workers=16, progress=lambda current, total: progress.append((current, total)))
    assert len(client.calls) == 16
    assert sorted(count for _, count in client.calls) == [1] * 5 + [2] * 11
    with open(destination, 'rb') as downloaded:
        assert hashlib.sha256(downloaded.read()).digest() == hashlib.sha256(payload).digest()
    assert [current for current, _ in progress] == sorted(current for current, _ in progress)
    assert all(0 < current <= total == len(payload) for current, total in progress)
    assert progress[-1] == (len(payload), len(payload))


@pytest.mark.asyncio
async def test_adaptive_download_cancellation_closes_worker_streams_and_file(tmp_path, monkeypatch):
    monkeypatch.setattr(parallel_module, 'PYROGRAM_CHUNK_SIZE', 4)
    monkeypatch.setattr(parallel_module, 'FileId',
        type('FileIdStub', (), {'decode': staticmethod(lambda _: SimpleNamespace(dc_id=1))}))
    started = asyncio.Event()
    active = 0
    closed = 0
    class WaitingClient(_FakeClient):
        async def get_file(self, *args, **kwargs):
            nonlocal active, closed
            active += 1
            if active == 4:
                started.set()
            try:
                await asyncio.Event().wait()
                yield b'never'
            finally:
                closed += 1
    client = WaitingClient(b'x' * 128)
    destination = str(tmp_path / 'cancelled.bin')
    task = asyncio.create_task(parallel_module.parallel_download(client, 'encoded', 128, destination, workers=4))
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert active == closed == 4
    # Windows cannot rename this file while the downloader's descriptor is open.
    os.rename(destination, str(tmp_path / 'closed.bin'))


@pytest.mark.parametrize('size, configured, expected', [
    (1024 * 1024, 16, 1),
    (8 * 1024 * 1024, 16, 8),
    (26 * 1024 * 1024, 16, 16),
    (64 * 1024 * 1024, 16, 16),
    (128 * 1024 * 1024 - 1, 16, 16),
    (128 * 1024 * 1024, 16, 16),
    (128 * 1024 * 1024 + 1, 16, 16),
    (1024 * 1024 * 1024, 100, 16),
    (26 * 1024 * 1024, 4, 4),
    (128 * 1024 * 1024, 4, 4),
])
def test_download_worker_tiers_use_exact_byte_boundary_and_respect_limits(size, configured, expected):
    assert parallel_module.download_worker_count(size, configured) == expected


@pytest.mark.parametrize('size, pooled_files, expected', [
    (26 * 1024 * 1024, 1, 16),
    (26 * 1024 * 1024, 2, 8),
    (26 * 1024 * 1024, 3, 6),
    (26 * 1024 * 1024, 5, 4),
    (128 * 1024 * 1024, 5, 4),
])
def test_pooled_downloads_divide_the_account_request_budget(size, pooled_files, expected):
    assert parallel_module.download_worker_count(
        size, 16, pooled_files=pooled_files, request_limit=16,
    ) == expected
