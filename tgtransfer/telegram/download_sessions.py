from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager

from pyrogram import errors, raw, utils
from pyrogram.file_id import FileType, ThumbnailSource
from pyrogram.session import Auth, Session

from tgtransfer.telegram.gateway import DownloadAuthorizationExpired, TransientError
from tgtransfer.telegram.limits import MAX_PARALLEL_DOWNLOAD_CONNECTIONS, MAX_PARALLEL_DOWNLOAD_SESSIONS

log = logging.getLogger("tgtransfer.telegram.download_sessions")
CHUNK_SIZE = 1024 * 1024
# A replaced chunk proves one request was slow, not that the entire media
# session is unusable for minutes.  Long exponential quarantines left two or
# three of four sessions idle and created the visible download pauses.
DOWNLOAD_CONNECTION_COOLDOWN = 2.0
DOWNLOAD_CONNECTION_COOLDOWN_MAX = 12.0
# Four media sessions carry the strict 16-request budget.  Never let retries
# pile all sixteen requests onto one session after another connection cools.
MAX_REQUESTS_PER_DOWNLOAD_CONNECTION = 4
# After Telegram asks us to wait, do not release sixteen queued GetFile calls
# at precisely the same instant. That would immediately trigger another wait.
DOWNLOAD_FLOODWAIT_RESUME_SPACING = 0.20
# Session startup should be quick; a stuck foreign-DC authorization must not
# leave a transfer waiting for the much longer per-file operation timeout.
DOWNLOAD_SESSION_START_TIMEOUT = 60.0
# Back off only source-media request starts after a GetFile wait, then restore
# the configured pace once that media DC has remained stable.
# Keep the adaptive floor in the user's requested 4–5 MiB/s range. A media
# wait lowers a 5 MiB/s start to 4 MiB/s, rather than collapsing throughput to
# the previous 2.2 MiB/s conservative mode.
DOWNLOAD_MEDIA_BACKOFF_MULTIPLIER = 1.25
DOWNLOAD_MEDIA_BACKOFF_MAX_INTERVAL = 0.25
# A DC that has just throttled GetFile traffic needs a sustained quiet period;
# dropping back after one minute caused the same burst/cooldown cycle to recur.
DOWNLOAD_MEDIA_BACKOFF_STABLE_SECONDS = 300.0


class CDNDownloadRequired(Exception):
    """Let Pyrofork handle CDN decryption and hash verification."""


class _RequestResults(dict):
    """Track response waiters so cancelling one RPC cannot leak its result."""

    def __init__(self):
        super().__init__()
        self.owners = {}

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        self.owners[key] = asyncio.current_task()

    def pop(self, key, *default):
        self.owners.pop(key, None)
        return super().pop(key, *default)

    def discard_for(self, task):
        for key, owner in list(self.owners.items()):
            if owner is task:
                self.pop(key, None)


def file_location(file_id):
    if file_id.file_type == FileType.CHAT_PHOTO:
        if file_id.chat_id > 0:
            peer = raw.types.InputPeerUser(user_id=file_id.chat_id, access_hash=file_id.chat_access_hash)
        elif file_id.chat_access_hash == 0:
            peer = raw.types.InputPeerChat(chat_id=-file_id.chat_id)
        else:
            peer = raw.types.InputPeerChannel(channel_id=utils.get_channel_id(file_id.chat_id),
                access_hash=file_id.chat_access_hash)
        return raw.types.InputPeerPhotoFileLocation(peer=peer, photo_id=file_id.media_id,
            big=file_id.thumbnail_source == ThumbnailSource.CHAT_PHOTO_BIG)
    location_type = raw.types.InputPhotoFileLocation if file_id.file_type == FileType.PHOTO else raw.types.InputDocumentFileLocation
    return location_type(id=file_id.media_id, access_hash=file_id.access_hash,
        file_reference=file_id.file_reference, thumb_size=file_id.thumbnail_size)


async def _stop_sessions(sessions):
    results = await asyncio.gather(*(session.stop() for session in sessions
        if getattr(session, "connection", True) is not None), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            log.warning("Download connection cleanup failed: %s", type(result).__name__)


class _Pool:
    def __init__(self, manager, dc_id):
        self.manager = manager
        self.dc_id = dc_id
        self.sessions = []
        self.lock = asyncio.Lock()
        self.users = 0
        self.invalidated = False
        self.closed = False
        self.next_session = 0
        self.foreign_dc = False
        self.loads = []
        self.request_counts = []
        self.request_seconds = []
        self.inflight = {}
        self.cooldown_until = []
        self.connection_failures = []

    async def start(self):
        async with self.lock:
            if self.closed or self.invalidated:
                raise TransientError("Download connections need to be reopened")
            if self.sessions:
                return
            client = self.manager.client
            started_at = time.monotonic()
            pending = []
            sessions = []
            try:
                home_dc = await client.storage.dc_id()
                test_mode = await client.storage.test_mode()
                foreign_dc = self.dc_id != home_dc
                self.foreign_dc = foreign_dc
                log.info(
                    "Opening download connections: dc=%s foreign_dc=%s connections=%s",
                    self.dc_id,
                    foreign_dc,
                    self.manager.connections,
                )
                key = (await Auth(client, self.dc_id, test_mode).create() if foreign_dc
                    else await client.storage.auth_key())
                sessions = [Session(client, self.dc_id, key, test_mode, is_media=True)
                    for _ in range(self.manager.connections)]
                for session in sessions:
                    # Pyrofork 2.3.69 leaves response waiters behind when send()
                    # is cancelled. Track ownership only on our media sessions
                    # so redundant chunk cleanup never removes another RPC.
                    if isinstance(getattr(session, "results", None), dict):
                        session.results = _RequestResults()
                pending = [asyncio.create_task(session.start()) for session in sessions]
                await asyncio.gather(*pending)
                if foreign_dc:
                    # Authorize this one key once; all media sessions share it.
                    # Only the authorization exchange is serialized, never GetFile.
                    log.info("Authorizing download connections: dc=%s", self.dc_id)
                    async with self.manager.authorization_lock:
                        for attempt in range(3):
                            exported = await client.invoke(raw.functions.auth.ExportAuthorization(dc_id=self.dc_id),
                                sleep_threshold=0)
                            try:
                                await sessions[0].invoke(raw.functions.auth.ImportAuthorization(
                                    id=exported.id, bytes=exported.bytes), sleep_threshold=0)
                                break
                            except errors.AuthBytesInvalid as exc:
                                if attempt == 2:
                                    raise TransientError("Could not authorize download connections; retrying") from exc
                self.sessions = sessions
                self.loads = [0] * len(sessions)
                self.request_counts = [0] * len(sessions)
                self.request_seconds = [0.0] * len(sessions)
                self.cooldown_until = [0.0] * len(sessions)
                self.connection_failures = [0] * len(sessions)
                log.info("Download connections ready: dc=%s connections=%s startup=%.2fs shared_authorization=True",
                    self.dc_id, len(sessions), time.monotonic() - started_at)
            except BaseException:
                self.invalidated = True
                for task in pending:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                await _stop_sessions(sessions)
                raise

    async def get_file(self, file_id, file_size, *, limit, offset,
                       connection_history=None, on_request=None):
        if self.closed or not self.sessions:
            raise TransientError("Download connection is no longer available")
        location = file_location(file_id)
        for index in range(limit):
            position = (offset + index) * CHUNK_SIZE
            if position >= file_size:
                break
            await self.manager.wait_for_floodwait()
            await self.manager.wait_for_request_pace()
            async with self.manager.slots:
                await self.manager.wait_for_floodwait()
                # A slow connection keeps its outstanding requests, while
                # faster connections can serve the next chunks immediately.
                count = len(self.sessions)
                now = time.monotonic()
                # Keep the request window balanced: each of four connections
                # may carry at most four of the account's sixteen requests.
                # In particular, never overload one connection just because
                # every other connection is cooling or busy.
                while True:
                    now = time.monotonic()
                    capacity = [index for index in range(count)
                        if self.loads[index] < MAX_REQUESTS_PER_DOWNLOAD_CONNECTION]
                    available = [index for index in capacity if self.cooldown_until[index] <= now]
                    unused = [index for index in available if index not in (connection_history or ())]
                    candidates = unused or available
                    if candidates:
                        break
                    # A one-connection pool has no alternate route for an
                    # ordinary connection error. Keep it usable; multi-
                    # connection pools wait for a healthy connection instead
                    # of piling retries onto a cooling one.
                    if count == 1 and capacity:
                        candidates = capacity
                        break
                    # A session may finish before a cooled connection is ready.
                    # Poll briefly rather than overloading the sole remaining
                    # connection or holding a request until a long cooldown.
                    await asyncio.sleep(0.02)
                total_requests = sum(self.request_counts)
                average_request_time = (
                    sum(self.request_seconds) / total_requests if total_requests else 1.0
                )

                def estimated_work(index):
                    completed = self.request_counts[index]
                    request_time = (
                        self.request_seconds[index] / completed
                        if completed else average_request_time
                    )
                    return (
                        self.loads[index] * request_time,
                        (index - self.next_session) % count,
                    )

                connection = min(candidates, key=estimated_work)
                if connection_history is not None:
                    connection_history.add(connection)
                self.next_session = (connection + 1) % count
                session = self.sessions[connection]
                self.loads[connection] += 1
                token = object()
                started_at = time.monotonic()
                self.inflight[token] = (connection, started_at)
                request_task = asyncio.current_task()
                try:
                    if on_request is not None:
                        on_request(connection, started_at)
                    response = await session.invoke(raw.functions.upload.GetFile(
                        location=location, offset=position, limit=CHUNK_SIZE, cdn_supported=True),
                        # The download scheduler owns the retry budget.
                        retries=0, sleep_threshold=0, timeout=self.manager.request_timeout)
                except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                    # A media-session GetFile wait is local to this raw media
                    # connection.  Do not turn one rejected chunk into an
                    # account-wide pause that also stops the other download
                    # sessions (or an unrelated upload).
                    wait_seconds = getattr(exc, "value", 1) or 1
                    self.cool_down_connection(connection, wait_seconds)
                    await self.manager.note_media_floodwait(wait_seconds)
                    raise
                except errors.AuthKeyUnregistered as exc:
                    if not self.foreign_dc:
                        raise
                    raise DownloadAuthorizationExpired(
                        "Download authorization expired; reopening connections"
                    ) from exc
                finally:
                    results = getattr(session, "results", None)
                    if isinstance(results, _RequestResults):
                        results.discard_for(request_task)
                    self.loads[connection] -= 1
                    self.inflight.pop(token, None)
                    self.request_counts[connection] += 1
                    self.request_seconds[connection] += time.monotonic() - started_at
            if isinstance(response, raw.types.upload.FileCdnRedirect):
                raise CDNDownloadRequired()
            if not isinstance(response, raw.types.upload.File):
                raise TransientError("Telegram returned an unexpected download response")
            self.connection_failures[connection] = 0
            self.cooldown_until[connection] = 0.0
            yield response.bytes

    def avoid_connection(self, connection):
        if connection is None or connection >= len(self.cooldown_until):
            return
        failures = self.connection_failures[connection] + 1
        self.connection_failures[connection] = failures
        cooldown = min(
            DOWNLOAD_CONNECTION_COOLDOWN * 2 ** (failures - 1),
            DOWNLOAD_CONNECTION_COOLDOWN_MAX,
        )
        self.cooldown_until[connection] = max(
            self.cooldown_until[connection],
            time.monotonic() + cooldown,
        )

    def cool_down_connection(self, connection, seconds):
        """Apply Telegram's short wait to just the media connection that got it."""
        if connection is None or connection >= len(self.cooldown_until):
            return
        cooldown = max(0.0, float(seconds))
        self.cooldown_until[connection] = max(
            self.cooldown_until[connection], time.monotonic() + cooldown,
        )

    def clear_idle_cooldowns(self):
        """A completed download must not throttle an unrelated next file."""
        if not any(self.loads):
            self.cooldown_until = [0.0] * len(self.cooldown_until)

    def metrics(self):
        now = time.monotonic()
        oldest = [0.0] * len(self.loads)
        for connection, started_at in self.inflight.values():
            oldest[connection] = max(oldest[connection], now - started_at)
        details = []
        for index, active in enumerate(self.loads):
            count = self.request_counts[index]
            average = self.request_seconds[index] / count if count else 0
            details.append(f"c{index + 1}:active={active},done={count},avg={average:.2f}s,oldest={oldest[index]:.1f}s")
        return {"active": sum(self.loads), "oldest": max(oldest, default=0), "connections": " | ".join(details)}

    async def close(self):
        async with self.lock:
            self.closed = True
            sessions, self.sessions = self.sessions, []
            await _stop_sessions(sessions)


class _RequestSlots:
    def __init__(self, limit):
        self.limit = limit
        self.active = 0
        self.lock = asyncio.Lock()
        self.waiters = []

    async def acquire(self):
        while True:
            async with self.lock:
                if self.active < self.limit:
                    self.active += 1
                    return True
                waiter = asyncio.Event()
                self.waiters.append(waiter)
            await waiter.wait()

    def release(self):
        self.active -= 1
        if self.active < 0:
            raise ValueError("Request slot released too many times")
        waiters, self.waiters = self.waiters, []
        for waiter in waiters:
            waiter.set()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        self.release()


class DownloadSessionManager:
    """Per-account media connections, reused across files and concurrent runs."""

    def __init__(self, client, *, workers=16, request_timeout=30, request_interval=0.0):
        self.client = client
        self.request_timeout = float(request_timeout)
        self.request_interval = max(0.0, float(request_interval))
        self.connections = min(MAX_PARALLEL_DOWNLOAD_CONNECTIONS, max(1, int(workers)))
        self.request_limit = min(MAX_PARALLEL_DOWNLOAD_SESSIONS, max(1, int(workers)))
        self.slots = _RequestSlots(self.request_limit)
        self.authorization_lock = asyncio.Lock()
        self.pools = {}
        self.all_pools = set()
        self.states = {}
        self.closed = False
        self._floodwait_until = 0.0
        self._floodwait_ramp_until = 0.0
        self._next_resume_request_at = 0.0
        self._floodwait_lock = asyncio.Lock()
        self._request_pace_lock = asyncio.Lock()
        self._next_request_at = 0.0
        self._adaptive_request_interval = self.request_interval
        self._adaptive_until = 0.0
        self._last_media_backoff_at = 0.0

    async def wait_for_request_pace(self) -> None:
        """Space new requests while retaining all configured in-flight workers."""
        if not self.request_interval:
            return
        async with self._request_pace_lock:
            now = time.monotonic()
            if self._adaptive_request_interval > self.request_interval and now >= self._adaptive_until:
                self._adaptive_request_interval = max(
                    self.request_interval,
                    self._adaptive_request_interval / DOWNLOAD_MEDIA_BACKOFF_MULTIPLIER,
                )
                self._adaptive_until = (
                    now + DOWNLOAD_MEDIA_BACKOFF_STABLE_SECONDS
                    if self._adaptive_request_interval > self.request_interval else 0.0
                )
                log.info("Download media pacing recovered: interval=%.2fs", self._adaptive_request_interval)
            allowed_at = max(now, self._next_request_at)
            self._next_request_at = allowed_at + self._adaptive_request_interval
        delay = allowed_at - now
        if delay > 0:
            await asyncio.sleep(delay)

    async def note_media_floodwait(self, seconds: int | float) -> None:
        """Temporarily reduce only GetFile request pressure after a DC wait."""
        if not self.request_interval:
            return
        now = time.monotonic()
        burst_window = max(2.0, float(seconds))
        async with self._request_pace_lock:
            # Multiple already-in-flight requests can report the same wait.
            # Apply one adjustment for that burst, not one per failed chunk.
            if now - self._last_media_backoff_at < burst_window:
                return
            previous = max(self.request_interval, self._adaptive_request_interval)
            updated = min(
                DOWNLOAD_MEDIA_BACKOFF_MAX_INTERVAL,
                previous * DOWNLOAD_MEDIA_BACKOFF_MULTIPLIER,
            )
            self._adaptive_request_interval = updated
            self._adaptive_until = now + DOWNLOAD_MEDIA_BACKOFF_STABLE_SECONDS
            self._last_media_backoff_at = now
        if updated > previous:
            log.info(
                "Download media pacing backed off after source wait: interval=%.2fs wait=%ss",
                updated, seconds,
            )

    async def wait_for_floodwait(self):
        """Honor one account-wide cooldown and release queued chunks gradually."""
        wait = getattr(self.client, "wait_for_floodwait", None)
        while True:
            async with self._floodwait_lock:
                now = time.monotonic()
                if now < self._floodwait_until:
                    delay = self._floodwait_until - now
                elif now < self._floodwait_ramp_until:
                    allowed_at = max(now, self._next_resume_request_at)
                    self._next_resume_request_at = allowed_at + DOWNLOAD_FLOODWAIT_RESUME_SPACING
                    delay = allowed_at - now
                else:
                    self._next_resume_request_at = 0.0
                    delay = None
            if delay is None:
                break
            if delay > 0:
                await asyncio.sleep(delay)
            else:
                # Yield so the next queued request observes its reserved slot.
                await asyncio.sleep(0)
        if wait:
            await wait()

    async def note_floodwait(self, seconds):
        note = getattr(self.client, "note_floodwait", None)
        # The transfer client owns an account-wide cooldown. Generic clients
        # used by Pyrofork's native paths do not expose one, so retain their
        # existing per-request FloodWait behavior.
        if not note:
            return
        requested_wait = max(0.0, float(seconds))
        cooldown = requested_wait + max(0.0, float(
            getattr(self.client, "floodwait_margin", 0.0)
        ))
        until = time.monotonic() + cooldown
        async with self._floodwait_lock:
            if until > self._floodwait_until:
                self._floodwait_until = until
                self._floodwait_ramp_until = until + max(
                    cooldown,
                    # Requests which had already passed the normal pacer when
                    # the FloodWait arrived must not burst together afterwards.
                    # Never release them faster than the regular request pace.
                    max(DOWNLOAD_FLOODWAIT_RESUME_SPACING, self.request_interval)
                    * self.request_limit,
                )
                self._next_resume_request_at = until
        # TransferClient applies its own floodwait_margin. Passing the already
        # padded value used to add that margin a second time (e.g. a 3s wait
        # became 7s when the margin was 2s).
        await note(requested_wait)

    @asynccontextmanager
    async def acquire(self, dc_id, *, timeout=900):
        if self.closed:
            raise TransientError("Download connections are shutting down")
        pool = self.pools.get(dc_id)
        if pool is None or pool.invalidated:
            pool = _Pool(self, dc_id)
            self.pools[dc_id] = pool
            self.all_pools.add(pool)
        pool.users += 1
        try:
            startup_timeout = min(float(timeout), DOWNLOAD_SESSION_START_TIMEOUT)
            try:
                await asyncio.wait_for(pool.start(), timeout=startup_timeout)
            except asyncio.TimeoutError as exc:
                log.warning(
                    "Download connection startup timed out: dc=%s after=%.0fs",
                    dc_id,
                    startup_timeout,
                )
                raise TransientError(
                    f"Timed out opening Telegram download connections for DC {dc_id}"
                ) from exc
            yield pool
        except (CDNDownloadRequired, errors.FloodWait, errors.FloodPremiumWait, errors.FileReferenceExpired,
                errors.FileReferenceInvalid, errors.FileReferenceEmpty):
            raise
        except Exception:
            pool.invalidated = True
            raise
        finally:
            pool.users -= 1
            if not pool.users and not pool.invalidated:
                pool.clear_idle_cooldowns()
            if pool.invalidated and not pool.users:
                if self.pools.get(dc_id) is pool:
                    self.pools.pop(dc_id, None)
                await pool.close()
                self.all_pools.discard(pool)

    async def close(self):
        self.closed = True
        pools = list(self.all_pools)
        self.pools.clear()
        self.all_pools.clear()
        self.states.clear()
        await asyncio.gather(*(pool.close() for pool in pools))
