from __future__ import annotations

import asyncio
import inspect
import logging
import os
import time
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import Any, Callable

from pyrogram import errors
from pyrogram.file_id import FileId

from tgtransfer.telegram.gateway import DownloadAuthorizationExpired, TransientError
from tgtransfer.telegram.download_sessions import CDNDownloadRequired
from tgtransfer.telegram.limits import MAX_PARALLEL_DOWNLOAD_SESSIONS
from tgtransfer.utils import format_bytes

PYROGRAM_CHUNK_SIZE = 1024 * 1024
LARGE_DOWNLOAD_THRESHOLD = 128 * 1024 * 1024
DOWNLOAD_RESUME_RETRIES = 3
DOWNLOAD_RESUME_DELAY = 0.5
DOWNLOAD_PROGRESS_LOG_INTERVAL = 10.0
DOWNLOAD_STRAGGLER_DELAY = 8.0
DOWNLOAD_RECOVERY_RETRY_DELAY = 5.0
# When speculative retries are disabled, do not leave a request hanging until
# the much larger RPC timeout.  This is a replacement (the old request is
# cancelled first), never a second concurrent request for the same chunk.
# A single slow media connection otherwise holds the final chunk for 20s even
# when the other pooled connections have completed. Replace that request
# sooner, cancelling it first so no duplicate chunk request is left running.
DOWNLOAD_NON_SPECULATIVE_STALL_DELAY = 10.0
DOWNLOAD_MAX_CHUNK_ATTEMPTS = 3
DOWNLOAD_SCHEDULER_INTERVAL = 0.5
log = logging.getLogger("tgtransfer.telegram.parallel")


def _write_at(fd: int, data: bytes, position: int) -> None:
    """Write a complete chunk at an absolute offset on Unix and Windows."""
    pwrite = getattr(os, "pwrite", None)
    if pwrite is not None:
        view = memoryview(data)
        while view:
            written = pwrite(fd, view, position)
            if written <= 0:
                raise OSError("file write made no progress")
            position += written
            view = view[written:]
        return

    # This function has no await points and is called on the event-loop thread,
    # so seek+write is atomic relative to the other coroutine workers.
    os.lseek(fd, position, os.SEEK_SET)
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("file write made no progress")
        view = view[written:]


class ParallelUnavailable(RuntimeError):
    pass


@dataclass
class _DownloadState:
    received: set[int] = field(default_factory=set)
    completed: int = 0
    initialized: bool = False
    identity: tuple = ()
    started_at: float = 0.0


@dataclass
class _ChunkAttempt:
    position: int
    number: int
    started_at: float | None = None
    connection: int | None = None

    def mark_requested(self, connection: int, started_at: float) -> None:
        self.connection = connection
        self.started_at = started_at


def _retryable_download_error(exc: Exception) -> bool:
    return isinstance(exc, (TransientError, OSError, asyncio.TimeoutError)) or (
        isinstance(exc, errors.RPCError) and int(getattr(exc, "CODE", 0) or 0) >= 500
    )


def _download_identity(decoded, file_id, file_size):
    # A refreshed file_reference may change while the underlying media stays
    # identical. Never reuse bytes for a different media ID, variant, or size.
    return (file_size, decoded.dc_id, getattr(decoded, "file_type", None),
        getattr(decoded, "media_id", file_id), getattr(decoded, "access_hash", None),
        getattr(decoded, "thumbnail_size", None))


def partial_download_bytes(client, path: str) -> int:
    manager = getattr(client, "download_sessions", None)
    state = manager.states.get(path) if manager is not None else None
    if state and state.initialized and os.path.isfile(path) and os.path.getsize(path) == state.identity[0]:
        return state.completed
    return 0


def discard_download_state(client, path: str) -> None:
    manager = getattr(client, "download_sessions", None)
    if manager is not None:
        manager.states.pop(path, None)


def download_worker_count(
    file_size: int,
    configured_workers: int,
    *,
    pooled_files: int = 1,
    request_limit: int = MAX_PARALLEL_DOWNLOAD_SESSIONS,
) -> int:
    """Choose a file's chunk workers without starving other active files."""
    total_chunks = (file_size + PYROGRAM_CHUNK_SIZE - 1) // PYROGRAM_CHUNK_SIZE
    target = MAX_PARALLEL_DOWNLOAD_SESSIONS
    per_file_budget = max(1, (int(request_limit) + max(1, int(pooled_files)) - 1)
        // max(1, int(pooled_files)))
    return min(max(1, int(configured_workers)), target, total_chunks,
        MAX_PARALLEL_DOWNLOAD_SESSIONS, per_file_budget)


async def _call_progress(progress: Callable | None, current: int, total: int) -> None:
    if not progress:
        return
    result = progress(current, total)
    if inspect.isawaitable(result):
        await result


async def parallel_download(
    client: Any,
    file_id: str,
    file_size: int,
    destination: str,
    *,
    workers: int = 4,
    stall_timeout: float = 900.0,
    speculative_retries: bool = True,
    straggler_delay: float | None = None,
    recovery_retry_delay: float | None = None,
    progress: Callable | None = None,
    message_id: int | None = None,
) -> str:
    manager = getattr(client, "download_sessions", None)
    args = dict(
        workers=workers,
        stall_timeout=stall_timeout,
        speculative_retries=speculative_retries,
        straggler_delay=(
            DOWNLOAD_STRAGGLER_DELAY if straggler_delay is None else straggler_delay
        ),
        recovery_retry_delay=(
            DOWNLOAD_RECOVERY_RETRY_DELAY
            if recovery_retry_delay is None else recovery_retry_delay
        ),
        progress=progress,
        message_id=message_id,
    )
    started_at = time.monotonic()
    if manager is not None:
        if not file_id or file_size <= 0:
            raise ParallelUnavailable("file_id or size unavailable")
        try:
            decoded = FileId.decode(file_id)
        except Exception as exc:
            raise ParallelUnavailable(f"unable to decode file_id: {exc}") from exc
        identity = _download_identity(decoded, file_id, file_size)
        state = manager.states.get(destination)
        if state is None or state.identity != identity:
            state = _DownloadState(identity=identity, started_at=started_at)
            manager.states[destination] = state
        started_at = state.started_at
        retries = 0
        last_failed_progress = 0
        while True:
            try:
                async with manager.acquire(decoded.dc_id, timeout=stall_timeout) as pool:
                    result = await _download_ranges(client, file_id, file_size, destination,
                        _pool=pool, _state=state, _started_at=started_at, **args)
                    discard_download_state(client, destination)
                    return result
            except asyncio.CancelledError:
                discard_download_state(client, destination)
                raise
            except CDNDownloadRequired:
                discard_download_state(client, destination)
                # CDN fetches require per-request authorization/hash handling
                # that is not safe to fan out across independent Pyrogram
                # sessions. Let the gateway use its serialized native path.
                log.info(
                    "Download requires CDN verification; handing off to serialized Pyrofork fallback"
                )
                raise
            except Exception as exc:
                if state.completed == 0 and isinstance(
                    exc, (errors.Timeout, asyncio.TimeoutError, TimeoutError)
                ):
                    discard_download_state(client, destination)
                    raise
                if not _retryable_download_error(exc):
                    if not isinstance(exc, (errors.FloodWait, errors.FloodPremiumWait, errors.FileReferenceExpired,
                            errors.FileReferenceInvalid, errors.FileReferenceEmpty)):
                        discard_download_state(client, destination)
                    raise
                # Successful chunks remain in this file. Bound consecutive
                # failures without progress; a later interruption after more
                # bytes were downloaded gets a fresh retry allowance.
                if state.completed > last_failed_progress:
                    retries = 0
                last_failed_progress = state.completed
                retries += 1
                reason = str(exc) or type(exc).__name__
                log.warning(
                    "Download interrupted: msg=%s completed=%s/%s chunks=%s error=%s: %s resume_attempt=%s/%s",
                    message_id, format_bytes(state.completed), format_bytes(file_size), len(state.received),
                    type(exc).__name__, reason, retries, DOWNLOAD_RESUME_RETRIES,
                    extra={"message_id": message_id, "completed_bytes": state.completed,
                        "error_type": type(exc).__name__, "reason": reason},
                )
                if retries > DOWNLOAD_RESUME_RETRIES:
                    raise
                log.info("Reconnecting download: msg=%s; keeping %s completed chunks and resuming missing chunks",
                    message_id, len(state.received))
                await asyncio.sleep(min(DOWNLOAD_RESUME_DELAY * 2 ** (retries - 1), 2))
    return await _download_ranges(client, file_id, file_size, destination, _started_at=started_at, **args)


async def _download_ranges(
    client: Any,
    file_id: str,
    file_size: int,
    destination: str,
    *,
    workers: int = 4,
    stall_timeout: float = 900.0,
    speculative_retries: bool = True,
    straggler_delay: float = DOWNLOAD_STRAGGLER_DELAY,
    recovery_retry_delay: float = DOWNLOAD_RECOVERY_RETRY_DELAY,
    progress: Callable | None = None,
    message_id: int | None = None,
    _pool: Any = None,
    _started_at: float | None = None,
    _state: _DownloadState | None = None,
) -> str:
    if not file_id or file_size <= 0:
        raise ParallelUnavailable("file_id or size unavailable")
    configured_workers = max(1, min(100, int(workers)))
    total_chunks = (file_size + PYROGRAM_CHUNK_SIZE - 1) // PYROGRAM_CHUNK_SIZE
    # Use the configured chunk-worker budget for every file size, while
    # never exceeding the number of available chunks.
    pooled_files = max(1, int(getattr(_pool, "users", 1))) if _pool else 1
    request_limit = int(getattr(getattr(_pool, "manager", None), "request_limit",
        MAX_PARALLEL_DOWNLOAD_SESSIONS))
    # Do not cancel a GetFile RPC before Pyrogram's own configured timeout.
    # Cancelling after the old fixed 10s threshold discarded every in-flight
    # chunk in environments where Telegram's response latency exceeded 10s,
    # even when DOWNLOAD_REQUEST_TIMEOUT was configured to 120s (or more).
    stalled_request_replacement_after = (
        max(DOWNLOAD_NON_SPECULATIVE_STALL_DELAY, float(_pool.manager.request_timeout))
        if _pool else DOWNLOAD_NON_SPECULATIVE_STALL_DELAY
    )
    workers = download_worker_count(file_size, configured_workers,
        pooled_files=pooled_files, request_limit=request_limit)
    try:
        decoded = FileId.decode(file_id)
    except Exception as exc:
        raise ParallelUnavailable(f"unable to decode file_id: {exc}") from exc
    home_dc = await client.storage.dc_id()
    foreign_dc = decoded.dc_id != home_dc
    serialized_start = foreign_dc and _pool is None
    connections = len(_pool.sessions) if _pool else workers
    started_at = _started_at if _started_at is not None else time.monotonic()
    log.info(
        "parallel download start: msg=%s size=%s chunk_size=%s workers=%s (configured=%s) pooled_files=%s request_limit=%s connections=%s total_chunks=%s dc=%s serialized_start=%s pooled=%s resumed_bytes=%s stall_timeout=%ss request_timeout=%ss scheduling=%s speculative_retries=%s recovery_after=%s recovery_retry_after=%s max_chunk_attempts=%s",
        message_id if message_id is not None else "unknown",
        format_bytes(file_size),
        format_bytes(PYROGRAM_CHUNK_SIZE),
        workers,
        configured_workers,
        pooled_files,
        request_limit,
        connections,
        total_chunks,
        decoded.dc_id,
        serialized_start,
        _pool is not None,
        _state.completed if _state else 0,
        stall_timeout,
        _pool.manager.request_timeout if _pool else "native",
        "shared_queue" if _pool else "ranges",
        speculative_retries if _pool else "native",
        (f"{straggler_delay:g}s" if speculative_retries
         else f"replace-after-{stalled_request_replacement_after:g}s") if _pool else "native",
        f"{recovery_retry_delay:g}s" if _pool and speculative_retries else "disabled" if _pool else "native",
        DOWNLOAD_MAX_CHUNK_ATTEMPTS if _pool else "native",
        extra={
            "file_size": file_size,
            "chunks": total_chunks,
            "configured_workers": configured_workers,
            "pooled_files": pooled_files,
            "request_limit": request_limit,
            "media_sessions": connections,
            "download_workers": workers,
            "media_dc": decoded.dc_id,
            "serialized_start": serialized_start,
            "stall_timeout_seconds": stall_timeout,
            "request_timeout_seconds": _pool.manager.request_timeout if _pool else None,
            "speculative_retries": speculative_retries if _pool else None,
        },
    )
    directory = os.path.dirname(destination)
    if directory:
        os.makedirs(directory, exist_ok=True)
    state = _state or _DownloadState()
    resuming = state.initialized and os.path.isfile(destination) and os.path.getsize(destination) == file_size
    if not resuming:
        state.received.clear()
        state.completed = 0
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
    if not resuming:
        flags |= os.O_TRUNC
    fd = os.open(destination, flags, 0o600)
    try:
        os.ftruncate(fd, file_size)
    except BaseException:
        os.close(fd)
        raise
    state.initialized = True
    completed = state.completed
    lock = asyncio.Lock()
    # Only foreign-DC sessions perform ExportAuthorization/
    # ImportAuthorization handshakes. Those can race and Telegram rejects them with
    # AUTH_BYTES_INVALID. Serialize each generator's first request (which
    # establishes and authorizes its session); later chunk requests remain
    # concurrent, preserving parallel transfer throughput.
    # Home-DC sessions reuse the account's auth key and can start together.
    session_start_lock = asyncio.Lock() if serialized_start else nullcontext()

    async def fetch_range(start_chunk: int, chunk_count: int, *,
                          attempt: _ChunkAttempt | None = None, connection_history=None) -> None:
        nonlocal completed
        offset = start_chunk * PYROGRAM_CHUNK_SIZE
        written = 0
        expected = min(chunk_count * PYROGRAM_CHUNK_SIZE, file_size - offset)

        async def consume() -> None:
            nonlocal completed, written
            position = start_chunk
            range_end = start_chunk + chunk_count
            while position < range_end:
                if position in state.received:
                    written += min(PYROGRAM_CHUNK_SIZE, file_size - position * PYROGRAM_CHUNK_SIZE)
                    position += 1
                    continue
                missing_end = position + 1
                while missing_end < range_end and missing_end not in state.received:
                    missing_end += 1
                request_options = {}
                if _pool and attempt is not None:
                    request_options = dict(connection_history=connection_history, on_request=attempt.mark_requested)
                stream = (_pool or client).get_file(decoded, file_size,
                    limit=missing_end - position, offset=position, **request_options)
                iterator = stream.__aiter__()
                first_request = True
                try:
                    while position < missing_end:
                        try:
                            if first_request:
                                async with session_start_lock:
                                    chunk = await asyncio.wait_for(
                                        iterator.__anext__(), timeout=stall_timeout
                                    )
                                first_request = False
                            else:
                                chunk = await asyncio.wait_for(
                                    iterator.__anext__(), timeout=stall_timeout
                                )
                        except StopAsyncIteration:
                            raise TransientError(
                                f"download range {start_chunk}:{range_end} ended before chunk {position}"
                            )
                        expected_chunk = min(PYROGRAM_CHUNK_SIZE, file_size - position * PYROGRAM_CHUNK_SIZE)
                        if len(chunk) != expected_chunk:
                            raise TransientError(
                                f"download range {start_chunk}:{range_end} returned an invalid chunk "
                                f"({len(chunk)}/{expected_chunk} bytes) at chunk {position}"
                            )
                        written += len(chunk)
                        # A spare worker may race a stalled request for this
                        # chunk. Accept exactly one complete copy, with no await
                        # between the membership check and the write/counter.
                        if position in state.received:
                            position += 1
                            continue
                        _write_at(fd, chunk, position * PYROGRAM_CHUNK_SIZE)
                        state.received.add(position)
                        state.completed += len(chunk)
                        completed = state.completed
                        position += 1
                        async with lock:
                            await _call_progress(progress, completed, file_size)
                finally:
                    close = getattr(iterator, "aclose", None)
                    if close:
                        await close()

        await consume()
        if written != expected:
            raise TransientError(
                f"download range {start_chunk}:{start_chunk + chunk_count} "
                f"was incomplete ({written}/{expected} bytes)"
            )

    async def log_progress():
        sampled_at = time.monotonic()
        sampled_bytes = state.completed
        while True:
            await asyncio.sleep(DOWNLOAD_PROGRESS_LOG_INTERVAL)
            now = time.monotonic()
            recent_speed = (state.completed - sampled_bytes) / max(0.001, now - sampled_at)
            metrics = _pool.metrics()
            log.info("Download progress: msg=%s completed=%s/%s chunks=%s/%s remaining_chunks=%s remaining_bytes=%s percent=%.2f recent=%s/s pool_active_requests=%s pool_oldest_request=%.1fs connections=[%s]",
                message_id, format_bytes(state.completed), format_bytes(file_size), len(state.received), total_chunks,
                total_chunks - len(state.received), file_size - state.completed,
                state.completed * 100 / file_size, format_bytes(recent_speed),
                metrics["active"], metrics["oldest"], metrics["connections"])
            sampled_at, sampled_bytes = now, state.completed

    if _pool:
        async def fetch_shared_queue():
            pending_chunks = [
                index for index in range(total_chunks) if index not in state.received
            ]
            active = {}
            latest = {}
            histories = {}
            retry_ready = set()
            media_wait_ready = set()
            retry_not_before = {}
            pending_chunks = iter(pending_chunks)
            exhausted = False

            def start_chunk(position):
                previous = latest.get(position)
                attempt = _ChunkAttempt(position, previous.number + 1 if previous else 1)
                latest[position] = attempt
                task = asyncio.create_task(fetch_range(position, 1, attempt=attempt,
                    connection_history=histories.setdefault(position, set())))
                active[task] = attempt
                retry_ready.discard(position)
                media_wait_ready.discard(position)
                retry_not_before.pop(position, None)

            def delay_for(attempt):
                return straggler_delay if attempt.number == 1 else recovery_retry_delay

            async def cancel_attempt(attempt):
                cancelled = [task for task, current in active.items() if current is attempt]
                for task in cancelled:
                    if task.done():
                        # Do not hide a just-finished RPC error while replacing
                        # an overdue attempt (especially FloodWait/reference errors).
                        task.result()
                    task.cancel()
                    active.pop(task)
                await asyncio.gather(*cancelled, return_exceptions=True)

            try:
                while True:
                    now = time.monotonic()
                    recover = []
                    if speculative_retries:
                        for position, attempt in latest.items():
                            if position in state.received:
                                continue
                            if now < retry_not_before.get(position, 0.0):
                                continue
                            # Queuing for the shared account limit is not a stalled
                            # network request. Start the clock only after a slot and
                            # a media connection have actually been assigned.
                            age = now - attempt.started_at if attempt.started_at is not None else 0
                            if position not in retry_ready and (attempt.started_at is None or age < delay_for(attempt)):
                                continue
                            if attempt.number >= DOWNLOAD_MAX_CHUNK_ATTEMPTS:
                                # The final speculative request is still in flight.
                                # Let its RPC reach stall_timeout before reconnecting;
                                # the retry interval is not a request timeout.
                                continue
                            recover.append((position, attempt, age, position in retry_ready, False,
                                position in media_wait_ready))
                    else:
                        for position in retry_ready:
                            attempt = latest.get(position)
                            if (attempt is not None and position not in state.received
                                    and now >= retry_not_before.get(position, 0.0)):
                                recover.append((position, attempt, 0.0, True, False,
                                    position in media_wait_ready))
                        # Without speculative copies, a request can otherwise sit
                        # forever on one bad media connection while healthy
                        # connections are idle.  Replace it only after cancelling
                        # the original request, so strict worker/account limits and
                        # the "no speculative retries" setting remain intact.
                        for position, attempt in latest.items():
                            if (position in state.received or position in retry_ready
                                    or attempt.started_at is None):
                                continue
                            age = now - attempt.started_at
                            if age >= min(stall_timeout, stalled_request_replacement_after):
                                recover.append((position, attempt, age, False, True, False))
                    for position, attempt, age, failed_request, replace_stalled, media_wait in recover:
                        if replace_stalled:
                            _pool.avoid_connection(attempt.connection)
                            await cancel_attempt(attempt)
                            if attempt.number >= DOWNLOAD_MAX_CHUNK_ATTEMPTS:
                                raise TransientError(
                                    f"download chunk {position} remained stalled after "
                                    f"{attempt.number} replacement attempts"
                                )
                            start_chunk(position)
                            log.warning(
                                "Replacing stalled download chunk without a duplicate request: "
                                "msg=%s chunk=%s attempt=%s/%s age=%.1fs replacement_after=%ss "
                                "remaining_chunks=%s",
                                message_id, position, latest[position].number,
                                DOWNLOAD_MAX_CHUNK_ATTEMPTS, age,
                                min(stall_timeout, stalled_request_replacement_after),
                                total_chunks - len(state.received),
                            )
                            continue
                        # Keep the original running when spare workers exist.
                        # A stalled recovery copy gives up its slot for the next
                        # attempt. If every worker is stalled, also allow one
                        # original to be replaced so recovery cannot deadlock.
                        requested = [current for current in active.values() if current.started_at is not None]
                        all_stalled = bool(requested) and all(now - current.started_at >= delay_for(current)
                            for current in requested)
                        if attempt.number > 1 or (len(active) >= workers and all_stalled):
                            _pool.avoid_connection(attempt.connection)
                            await cancel_attempt(attempt)
                        if len(active) >= workers:
                            continue
                        # GetFile FloodWait already applied its exact cooldown
                        # to this media connection. Adding the generic 10s
                        # failure penalty here turned a short 3–4s wait into
                        # a long stall and concentrated retries elsewhere.
                        if not media_wait:
                            _pool.avoid_connection(attempt.connection)
                        start_chunk(position)
                        if not failed_request:
                            log.info("Recovering slow download chunk: msg=%s chunk=%s attempt=%s/%s age=%.1fs hard_timeout=%ss remaining_chunks=%s",
                                message_id, position, latest[position].number, DOWNLOAD_MAX_CHUNK_ATTEMPTS,
                                age, stall_timeout, total_chunks - len(state.received))
                    # Keep the request window full: replace each completed
                    # chunk immediately rather than waiting at batch barriers.
                    while len(active) < workers and not exhausted:
                        position = next(pending_chunks, None)
                        if position is None:
                            exhausted = True
                        else:
                            start_chunk(position)
                    if not active:
                        if exhausted:
                            # Media-wait retries are deliberately deferred
                            # until Telegram's requested wait expires. They
                            # are still pending work, not a completed file.
                            deferred = [
                                retry_not_before.get(position, 0.0)
                                for position in retry_ready
                                if position not in state.received
                            ]
                            if deferred:
                                delay = max(0.0, min(deferred) - time.monotonic())
                                await asyncio.sleep(min(
                                    DOWNLOAD_SCHEDULER_INTERVAL,
                                    delay if delay > 0 else DOWNLOAD_SCHEDULER_INTERVAL,
                                ))
                                continue
                            return
                        raise TransientError("download scheduler has no active or pending chunks")
                    done, _ = await asyncio.wait(active, timeout=DOWNLOAD_SCHEDULER_INTERVAL,
                        return_when=asyncio.FIRST_COMPLETED)
                    finished = set()
                    for task in done:
                        attempt = active.pop(task)
                        try:
                            task.result()
                        except Exception as exc:
                            # If no chunk from this file has arrived, a timed
                            # out pooled GetFile request indicates the pool/DC
                            # path is not answering. Let the gateway switch to
                            # Pyrofork's native downloader instead of retrying
                            # every chunk across the same silent pool for minutes.
                            if state.completed == 0 and isinstance(
                                exc, (errors.Timeout, asyncio.TimeoutError, TimeoutError)
                            ):
                                raise
                            if isinstance(exc, (errors.FloodWait, errors.FloodPremiumWait)):
                                if attempt.number >= DOWNLOAD_MAX_CHUNK_ATTEMPTS:
                                    # This is a source-media RPC wait, not a
                                    # task/account-level FloodWait. Reopen the
                                    # media pool locally and resume completed
                                    # ranges instead of pausing the whole task.
                                    raise TransientError(
                                        "source media connection kept returning FloodWait "
                                        f"for chunk {attempt.position}"
                                    ) from exc
                                wait_seconds = getattr(exc, "value", 1) or 1
                                _pool.cool_down_connection(attempt.connection, wait_seconds)
                                retry_ready.add(attempt.position)
                                media_wait_ready.add(attempt.position)
                                # Retrying the same missing range before the
                                # media DC's requested delay simply triggers a
                                # second FloodWait burst. Other chunks remain
                                # eligible to fill the released worker slot.
                                retry_not_before[attempt.position] = (
                                    time.monotonic() + float(wait_seconds)
                                )
                                log.warning(
                                    "Download media connection asked to wait; other workers continue: msg=%s chunk=%s attempt=%s/%s wait=%ss",
                                    message_id,
                                    attempt.position,
                                    attempt.number,
                                    DOWNLOAD_MAX_CHUNK_ATTEMPTS,
                                    wait_seconds,
                                )
                                continue
                            if (not isinstance(exc, DownloadAuthorizationExpired)
                                    and attempt.number < DOWNLOAD_MAX_CHUNK_ATTEMPTS
                                    and _retryable_download_error(exc)):
                                _pool.avoid_connection(attempt.connection)
                                retry_ready.add(attempt.position)
                                log.warning("Download chunk request failed; retrying on another connection: msg=%s chunk=%s attempt=%s/%s error=%s: %s",
                                    message_id, attempt.position, attempt.number, DOWNLOAD_MAX_CHUNK_ATTEMPTS,
                                    type(exc).__name__, str(exc) or type(exc).__name__)
                                continue
                            raise
                        finished.add(attempt.position)
                    # Once either copy succeeds, abandon the redundant one.
                    redundant = [task for task, attempt in active.items() if attempt.position in finished]
                    for task in redundant:
                        task.cancel()
                        active.pop(task)
                    await asyncio.gather(*redundant, return_exceptions=True)
                    for position in finished:
                        latest.pop(position, None)
                        histories.pop(position, None)
                        retry_ready.discard(position)
                        media_wait_ready.discard(position)
                        retry_not_before.pop(position, None)
            finally:
                for task in active:
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)

        tasks = [asyncio.create_task(fetch_shared_queue())]
    else:
        # Keep Pyrofork's generator/session reuse for its native CDN path.
        ranges = []
        base, remainder = divmod(total_chunks, workers)
        next_chunk = 0
        for worker_index in range(workers):
            chunk_count = base + (1 if worker_index < remainder else 0)
            ranges.append((next_chunk, chunk_count))
            next_chunk += chunk_count
        tasks = [asyncio.create_task(fetch_range(start, count)) for start, count in ranges]
    progress_task = asyncio.create_task(log_progress()) if _pool else None
    try:
        if resuming:
            await _call_progress(progress, completed, file_size)
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            error = task.exception()
            if error is not None:
                for pending_task in pending:
                    pending_task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                raise error
        await asyncio.gather(*pending, return_exceptions=True)
        if state.completed != file_size or len(state.received) != total_chunks:
            raise TransientError("download finished with missing chunks")
        await _call_progress(progress, file_size, file_size)
        elapsed = max(0.001, time.monotonic() - started_at)
        log.info(
            "parallel download complete: msg=%s size=%s chunks=%s workers=%s connections=%s duration=%.2fs average=%.2f MiB/s",
            message_id if message_id is not None else "unknown",
            format_bytes(file_size),
            total_chunks,
            workers,
            connections,
            elapsed,
            file_size / elapsed / (1024 * 1024),
            extra={"file_size": file_size, "chunks": total_chunks, "media_sessions": connections, "download_workers": workers,
                "duration_seconds": elapsed, "average_bytes_per_second": file_size / elapsed},
        )
        return destination
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        raise
    finally:
        if progress_task:
            progress_task.cancel()
            await asyncio.gather(progress_task, return_exceptions=True)
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        os.close(fd)
