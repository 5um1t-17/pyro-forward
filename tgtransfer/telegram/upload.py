from __future__ import annotations

import asyncio
import inspect
import hashlib
import logging
import os
import time
from pathlib import PurePath
from contextlib import nullcontext
from typing import Any, Callable

import pyrogram
from pyrogram import errors, raw
from pyrogram.session import Session

from tgtransfer.telegram.limits import MAX_PARALLEL_UPLOAD_CONNECTIONS, MAX_PARALLEL_UPLOAD_TRANSMISSIONS
from tgtransfer.telegram.download_sessions import DownloadSessionManager

PART_SIZE = 512 * 1024
BIG_FILE_THRESHOLD = 10 * 1024 * 1024
PARALLEL_UPLOAD_MIN = 1024 * 1024
log = logging.getLogger("tgtransfer.telegram.upload")


async def parallel_upload(
    client: Any, path: str | PurePath, *, workers: int,
    connections: int = 1, progress: Callable | None = None, progress_args: tuple = (),
) -> raw.types.InputFileBig | raw.types.InputFile:
    """Upload bounded concurrent chunks and acknowledge every part before return."""
    started_at = time.monotonic()
    async with client.save_file_semaphore:
        with open(path, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            limit_mib = 4000 if client.me.is_premium else 2000
            if size <= 0 or size > limit_mib * 1024 * 1024:
                raise ValueError(f"Invalid upload size; maximum is {limit_mib} MiB")
            parts = (size + PART_SIZE - 1) // PART_SIZE
            configured_workers = min(max(1, int(workers)), MAX_PARALLEL_UPLOAD_TRANSMISSIONS, parts)
            worker_count = min(
                configured_workers,
                max(1, int(getattr(client, "upload_effective_workers", configured_workers))),
            )
            connection_count = min(max(1, int(connections)), MAX_PARALLEL_UPLOAD_CONNECTIONS, worker_count)
            file_id = client.rnd_id()
            is_big = size > BIG_FILE_THRESHOLD
            checksum = None if is_big else hashlib.md5()
            dc_id = await client.storage.dc_id()
            auth_key = await client.storage.auth_key()
            test_mode = await client.storage.test_mode()
            sessions = [Session(client, dc_id, auth_key, test_mode, is_media=True) for _ in range(connection_count)]
            tasks: list[asyncio.Task] = []
            next_part = 0
            completed = 0
            last_report = 0.0
            request_latencies: list[float] = []
            request_gate = asyncio.Condition()
            active_requests = 0
            adaptive_limit = worker_count
            saw_floodwait = False

            async def enter_request_slot() -> None:
                nonlocal active_requests
                async with request_gate:
                    while active_requests >= adaptive_limit:
                        await request_gate.wait()
                    active_requests += 1

            async def leave_request_slot() -> None:
                nonlocal active_requests
                async with request_gate:
                    active_requests -= 1
                    request_gate.notify_all()

            async def reduce_upload_concurrency() -> int:
                nonlocal adaptive_limit
                async with request_gate:
                    adaptive_limit = max(1, adaptive_limit // 2)
                    client.upload_effective_workers = min(
                        int(getattr(client, "upload_effective_workers", configured_workers)),
                        adaptive_limit,
                    )
                    request_gate.notify_all()
                    return adaptive_limit

            async def send_parts(session) -> None:
                nonlocal next_part, completed, last_report
                while True:
                    slots = getattr(client, "upload_part_semaphore", None)
                    async with (slots if slots is not None else nullcontext()):
                        if next_part >= parts:
                            return
                        # Keep file reads and checksum updates in part order.
                        # Only acknowledged network requests run concurrently.
                        part = next_part
                        next_part += 1
                        chunk = handle.read(PART_SIZE)
                        expected = min(PART_SIZE, size - part * PART_SIZE)
                        if len(chunk) != expected:
                            raise OSError("Upload source changed or became incomplete")
                        if checksum is not None:
                            checksum.update(chunk)
                        request = (
                            raw.functions.upload.SaveBigFilePart(
                                file_id=file_id, file_part=part, file_total_parts=parts, bytes=chunk,
                            ) if is_big else raw.functions.upload.SaveFilePart(
                                file_id=file_id, file_part=part, bytes=chunk,
                            )
                        )
                    wait_for_floodwait = getattr(client, "wait_for_floodwait", None)
                    while True:
                        if wait_for_floodwait:
                            await wait_for_floodwait()
                        await enter_request_slot()
                        request_started = time.monotonic()
                        retry_after = 0
                        try:
                            async with (slots if slots is not None else nullcontext()):
                                accepted = await session.invoke(request, sleep_threshold=0)
                        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                            retry_after = max(1, int(getattr(exc, "value", 1) or 1))
                            note_floodwait = getattr(client, "note_floodwait", None)
                            if note_floodwait:
                                await note_floodwait(retry_after)
                            new_limit = await reduce_upload_concurrency()
                            saw_floodwait = True
                            log.warning(
                                "Upload part rate-limited: part=%s wait=%ss; retrying same part with workers=%s",
                                part,
                                retry_after,
                                new_limit,
                            )
                        finally:
                            request_latencies.append(time.monotonic() - request_started)
                            await leave_request_slot()
                        if not retry_after:
                            break
                    if not accepted:
                        raise OSError(f"Telegram rejected upload part {part}")
                    completed += len(chunk)
                    now = time.monotonic()
                    if progress and completed < size and now - last_report >= 0.25:
                        last_report = now
                        result = progress(completed, size, *progress_args)
                        if inspect.isawaitable(result):
                            await result

            try:
                async def start_session(session) -> float:
                    connection_started = time.monotonic()
                    await session.start()
                    return time.monotonic() - connection_started

                tasks = [asyncio.create_task(start_session(session)) for session in sessions]
                connection_times = await asyncio.gather(*tasks)
                connection_elapsed = max(connection_times, default=0.0)
                log.info(
                    "Upload connections ready: dc=%s connections=%s startup=%.2fs session_avg=%.2fs session_max=%.2fs",
                    dc_id,
                    connection_count,
                    connection_elapsed,
                    sum(connection_times) / max(1, len(connection_times)),
                    max(connection_times, default=0.0),
                )
                log.info(
                    "Chunk upload started: bytes=%s workers=%s connections=%s parts=%s",
                    size, worker_count, connection_count, parts,
                )
                transfer_started = time.monotonic()
                tasks = [
                    asyncio.create_task(send_parts(sessions[index % connection_count]))
                    for index in range(worker_count)
                ]
                await asyncio.gather(*tasks)
                if completed != size or os.fstat(handle.fileno()).st_size != size:
                    raise OSError("Upload source size changed during transfer")
                if progress:
                    result = progress(size, size, *progress_args)
                    if inspect.isawaitable(result):
                        await result
                elapsed = max(0.001, time.monotonic() - transfer_started)
                total_elapsed = max(0.001, time.monotonic() - started_at)
                if request_latencies:
                    sorted_latencies = sorted(request_latencies)
                    p95_index = max(0, min(
                        len(sorted_latencies) - 1,
                        int(len(sorted_latencies) * 0.95),
                    ))
                    log.info(
                        "Upload RPC latency: dc=%s requests=%s avg=%.3fs p95=%.3fs max=%.3fs",
                        dc_id,
                        len(sorted_latencies),
                        sum(sorted_latencies) / len(sorted_latencies),
                        sorted_latencies[p95_index],
                        sorted_latencies[-1],
                    )
                log.info(
                    "Chunk upload complete: bytes=%s connections=%s duration=%.2fs average=%.2f MiB/s setup=%.2fs total_duration=%.2fs total_average=%.2f MiB/s",
                    size, connection_count, elapsed, size / elapsed / (1024 * 1024),
                    transfer_started - started_at, total_elapsed, size / total_elapsed / (1024 * 1024),
                )
                if is_big:
                    if not saw_floodwait and worker_count < configured_workers:
                        client.upload_effective_workers = min(
                            configured_workers,
                            int(getattr(client, "upload_effective_workers", worker_count)) + 1,
                        )
                    return raw.types.InputFileBig(id=file_id, parts=parts, name=os.path.basename(path))
                if not saw_floodwait and worker_count < configured_workers:
                    client.upload_effective_workers = min(
                        configured_workers,
                        int(getattr(client, "upload_effective_workers", worker_count)) + 1,
                    )
                return raw.types.InputFile(
                    id=file_id, parts=parts, name=os.path.basename(path), md5_checksum=checksum.hexdigest()
                )
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
                stopped = await asyncio.gather(*(
                    session.stop() for session in sessions
                    if getattr(session, "connection", True) is not None
                ), return_exceptions=True)
                for error in stopped:
                    if isinstance(error, BaseException):
                        log.warning("Upload session cleanup failed: %s", type(error).__name__)


class TransferClient(pyrogram.Client):
    def __init__(self, *args, upload_part_workers: int = 16, upload_connections: int = 4,
                 download_part_workers: int = 16, download_request_timeout: float = 30.0,
                 download_request_interval: float = 0.25,
                 floodwait_margin: float = 2.0, **kwargs):
        kwargs.setdefault("sleep_threshold", 0)
        super().__init__(*args, **kwargs)
        self.floodwait_margin = max(0.0, float(floodwait_margin))
        self._floodwait_until = 0.0
        self._floodwait_lock = asyncio.Lock()
        self.upload_part_workers = min(max(1, upload_part_workers), MAX_PARALLEL_UPLOAD_TRANSMISSIONS)
        self.upload_effective_workers = self.upload_part_workers
        self.upload_connections = min(max(1, upload_connections), MAX_PARALLEL_UPLOAD_CONNECTIONS)
        self.upload_part_semaphore = asyncio.Semaphore(self.upload_part_workers)
        # Pyrofork's native download path creates/imports a temporary media
        # authorization per call. Concurrent small-file downloads can race
        # that import and Telegram responds with AUTH_BYTES_INVALID. Large
        # files use DownloadSessionManager; this lock protects only native
        # fallback downloads.
        self.native_download_lock = asyncio.Lock()
        self.download_sessions = DownloadSessionManager(self, workers=download_part_workers,
            request_timeout=download_request_timeout, request_interval=download_request_interval)

    async def wait_for_floodwait(self) -> None:
        while True:
            async with self._floodwait_lock:
                remaining = self._floodwait_until - time.monotonic()
            if remaining <= 0:
                return
            await asyncio.sleep(remaining)

    async def note_floodwait(self, seconds: int | float) -> None:
        until = time.monotonic() + max(1.0, float(seconds)) + self.floodwait_margin
        async with self._floodwait_lock:
            self._floodwait_until = max(self._floodwait_until, until)

    async def invoke(self, query, retries=10, timeout=15, sleep_threshold=None):
        await self.wait_for_floodwait()
        try:
            return await super().invoke(
                query, retries=retries, timeout=timeout, sleep_threshold=0
            )
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            await self.note_floodwait(getattr(exc, "value", 1) or 1)
            raise

    async def terminate(self):
        try:
            await self.download_sessions.close()
        finally:
            await super().terminate()

    async def save_file(self, path, file_id=None, file_part=0, progress=None, progress_args=()):
        # Tiny thumbnails, file-like inputs, and missing-part repairs continue
        # through Pyrofork. Files from 1 MiB use the bounded chunk uploader.
        if (
            file_id is None and file_part == 0 and isinstance(path, (str, PurePath))
            and os.path.isfile(path) and os.path.getsize(path) >= PARALLEL_UPLOAD_MIN
        ):
            return await parallel_upload(
                self, path, workers=self.upload_part_workers,
                connections=self.upload_connections,
                progress=progress, progress_args=progress_args,
            )
        return await super().save_file(
            path, file_id=file_id, file_part=file_part,
            progress=progress, progress_args=progress_args,
        )
