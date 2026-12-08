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
            worker_count = min(max(1, int(workers)), MAX_PARALLEL_UPLOAD_TRANSMISSIONS, parts)
            connection_count = min(max(1, int(connections)), MAX_PARALLEL_UPLOAD_CONNECTIONS, worker_count)
            file_id = client.rnd_id()
            is_big = size > BIG_FILE_THRESHOLD
            checksum = None if is_big else hashlib.md5()
            dc_id = await client.storage.dc_id()
            auth_key = await client.storage.auth_key()
            test_mode = await client.storage.test_mode()
            sessions = [Session(client, dc_id, auth_key, test_mode, is_media=True) for _ in range(connection_count)]
            tasks: list[asyncio.Task] = []
            pending_parts = set(range(parts))
            completed = 0
            last_report = 0.0
            request_latencies: list[float] = []

            # Small uploads need an MD5 checksum. Compute it once so a FloodWait
            # can resume missing parts without changing the file ID.
            if checksum is not None:
                while chunk := handle.read(PART_SIZE):
                    checksum.update(chunk)
                handle.seek(0)

            async def send_parts(session, part_iterator, stop_round, round_error) -> None:
                nonlocal completed, last_report
                while True:
                    if stop_round.is_set():
                        return
                    wait_for_floodwait = getattr(client, "wait_for_floodwait", None)
                    if wait_for_floodwait:
                        await wait_for_floodwait()
                    slots = getattr(client, "upload_part_semaphore", None)
                    async with (slots if slots is not None else nullcontext()):
                        if stop_round.is_set():
                            return
                        try:
                            part = next(part_iterator)
                        except StopIteration:
                            return
                        handle.seek(part * PART_SIZE)
                        chunk = handle.read(PART_SIZE)
                        expected = min(PART_SIZE, size - part * PART_SIZE)
                        if len(chunk) != expected:
                            raise OSError("Upload source changed or became incomplete")
                        request = (
                            raw.functions.upload.SaveBigFilePart(
                                file_id=file_id, file_part=part, file_total_parts=parts, bytes=chunk,
                            ) if is_big else raw.functions.upload.SaveFilePart(
                                file_id=file_id, file_part=part, bytes=chunk,
                            )
                        )
                        request_started = time.monotonic()
                        try:
                            accepted = await session.invoke(request, sleep_threshold=0)
                        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                            if round_error[0] is None:
                                round_error[0] = exc
                                stop_round.set()
                                adapt_upload = getattr(client, "note_upload_floodwait", None)
                                if adapt_upload:
                                    await adapt_upload(getattr(exc, "value", 1) or 1)
                                else:
                                    note_floodwait = getattr(client, "note_floodwait", None)
                                    if note_floodwait:
                                        await note_floodwait(getattr(exc, "value", 1) or 1)
                            return
                        except Exception as exc:
                            if round_error[0] is None:
                                round_error[0] = exc
                                stop_round.set()
                            return
                        finally:
                            request_latencies.append(time.monotonic() - request_started)
                    if not accepted:
                        round_error[0] = OSError(f"Telegram rejected upload part {part}")
                        stop_round.set()
                        return
                    pending_parts.discard(part)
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
                while pending_parts:
                    current_workers = min(
                        max(1, int(getattr(client, "upload_part_workers", worker_count))),
                        MAX_PARALLEL_UPLOAD_TRANSMISSIONS,
                        len(pending_parts),
                    )
                    current_connections = min(
                        max(1, int(getattr(client, "upload_connections", connection_count))),
                        connection_count,
                        current_workers,
                    )
                    stop_round = asyncio.Event()
                    round_error: list[BaseException | None] = [None]
                    part_iterator = iter(sorted(pending_parts))
                    log.info(
                        "Upload part round: remaining=%s workers=%s connections=%s",
                        len(pending_parts), current_workers, current_connections,
                    )
                    tasks = [
                        asyncio.create_task(
                            send_parts(
                                sessions[index % current_connections],
                                part_iterator,
                                stop_round,
                                round_error,
                            )
                        )
                        for index in range(current_workers)
                    ]
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    tasks = []
                    unexpected = next(
                        (result for result in results if isinstance(result, BaseException)),
                        None,
                    )
                    if unexpected is not None:
                        raise unexpected
                    if round_error[0] is not None:
                        if isinstance(round_error[0], (errors.FloodWait, errors.FloodPremiumWait)):
                            log.warning(
                                "Upload part FloodWait; preserving %s/%s acknowledged bytes and resuming missing parts after cooldown",
                                completed,
                                size,
                            )
                            wait_for_floodwait = getattr(client, "wait_for_floodwait", None)
                            if wait_for_floodwait:
                                await wait_for_floodwait()
                            else:
                                await asyncio.sleep(max(1, int(getattr(round_error[0], "value", 1) or 1)))
                            continue
                        raise round_error[0]
                    if pending_parts and not stop_round.is_set():
                        raise OSError("Upload workers stopped before all parts were acknowledged")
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
                upload_succeeded = getattr(client, "note_upload_success", None)
                if upload_succeeded:
                    await upload_succeeded()
                if is_big:
                    return raw.types.InputFileBig(id=file_id, parts=parts, name=os.path.basename(path))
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
        self.upload_connections = min(max(1, upload_connections), MAX_PARALLEL_UPLOAD_CONNECTIONS)
        self._configured_upload_part_workers = self.upload_part_workers
        self._configured_upload_connections = self.upload_connections
        self._upload_floodwait_streak = 0
        self._upload_adapt_lock = asyncio.Lock()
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

    async def note_upload_floodwait(self, seconds: int | float) -> None:
        """Reduce file-part concurrency after Telegram rate-limits uploads."""
        await self.note_floodwait(seconds)
        async with self._upload_adapt_lock:
            old_workers = self.upload_part_workers
            old_connections = self.upload_connections
            self.upload_part_workers = max(1, old_workers // 2)
            self.upload_connections = max(1, old_connections // 2)
            self._upload_floodwait_streak += 1
            self.upload_part_semaphore = asyncio.Semaphore(self.upload_part_workers)
            log.warning(
                "Upload FloodWait; reducing concurrency: workers=%s->%s connections=%s->%s streak=%s",
                old_workers,
                self.upload_part_workers,
                old_connections,
                self.upload_connections,
                self._upload_floodwait_streak,
            )

    async def note_upload_success(self) -> None:
        """Recover upload capacity gradually after a successful file."""
        async with self._upload_adapt_lock:
            old_workers = self.upload_part_workers
            old_connections = self.upload_connections
            self._upload_floodwait_streak = 0
            self.upload_part_workers = min(
                self._configured_upload_part_workers, old_workers + 1
            )
            self.upload_connections = min(
                self._configured_upload_connections, old_connections + 1
            )
            if (
                self.upload_part_workers != old_workers
                or self.upload_connections != old_connections
            ):
                self.upload_part_semaphore = asyncio.Semaphore(self.upload_part_workers)
                log.info(
                    "Upload concurrency recovering after success: workers=%s->%s connections=%s->%s",
                    old_workers,
                    self.upload_part_workers,
                    old_connections,
                    self.upload_connections,
                )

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
