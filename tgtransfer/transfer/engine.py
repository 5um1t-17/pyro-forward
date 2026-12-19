from __future__ import annotations

import asyncio
from bisect import bisect_left
import logging
import math
import os
import threading
import time
import uuid
from datetime import timezone
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Protocol

from tgtransfer.config import Settings
from tgtransfer.db.repositories import Repositories
from tgtransfer.telegram.gateway import (
    AccountGateway,
    ExpiredFileReferenceError,
    FloodWaitError,
    NonCopyableError,
    PermanentError,
    TransientError,
)
from tgtransfer.telegram.limits import (
    MAX_PARALLEL_DOWNLOAD_SESSIONS,
    MAX_PARALLEL_UPLOAD_TRANSMISSIONS,
)
from tgtransfer.transfer.captions import telegram_text_length, CaptionResult, build_caption
from tgtransfer.transfer.download_pipeline import DownloadPipeline, PrefetchedDownload
from tgtransfer.transfer.filters import extend_album_window, filter_units, group_units
from tgtransfer.transfer.models import (
    Destination,
    MediaKind,
    MessageRef,
    RunRecord,
    RunStatus,
    TaskSnapshot,
    TransferConfig,
    TransferMode,
    final_report,
    snapshot_from_run,
)
from tgtransfer.utils import format_bytes, message_link, utcnow

log = logging.getLogger("tgtransfer.engine")
LARGE_FILE_PROMPT_THRESHOLD = 200 * 1024 * 1024


class ProgressSink(Protocol):
    async def update(self, snapshot: TaskSnapshot) -> None: ...

    async def final(self, snapshot: TaskSnapshot, report: str | list[str]) -> None: ...

    async def notice(self, user_id: int, chat_id: int, text: str) -> None: ...


class GatewayProvider(Protocol):
    async def get_gateway(self, user_id: int, account_id: str) -> AccountGateway: ...


class TaskStopped(Exception):
    pass


class ItemSkipped(Exception):
    pass


class SourceDownloadError(TransientError):
    """A retryable failure while fetching source media, before upload starts."""


class DestinationFailure(Exception):
    def __init__(self, reason: str, destination: str):
        super().__init__(reason)
        self.reason = reason
        self.destination = destination


@dataclass
class TaskRuntime:
    run: RunRecord
    config: TransferConfig
    report_chat_id: int
    user_id: int
    scope: str
    persist: bool = True
    progress: ProgressSink | None = None
    pause_event: asyncio.Event = field(default_factory=asyncio.Event)
    skip_event: asyncio.Event = field(default_factory=asyncio.Event)
    skip_message_ids: set[int] = field(default_factory=set)
    large_file_events: dict[int, asyncio.Event] = field(default_factory=dict)
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    task_number: int = 1
    active_mode: str = ""
    worker_total: int = 0
    current_link: str | None = None
    current_message: MessageRef | None = None
    current_album_count: int = 1
    item_status: str = "queued"
    download_current: int = 0
    download_total: int = 0
    upload_current: int = 0
    upload_total: int = 0
    download_speed_bps: float = 0.0
    upload_speed_bps: float = 0.0
    download_elapsed_seconds: float = 0.0
    upload_elapsed_seconds: float = 0.0
    download_started_monotonic: float = 0.0
    upload_started_monotonic: float = 0.0
    download_sample_at: float = 0.0
    upload_sample_at: float = 0.0
    download_sample_bytes: int = 0
    upload_sample_bytes: int = 0
    stage_progress: float = 0.0
    delay_progress: float = 0.0
    delay_total: float = 0.0
    started_monotonic: float = 0.0
    floodwait_notified_at: float = 0.0
    temp_dir: str = ""
    last_error: str | None = None
    retry_limit: int | None = None
    media_cache: dict[tuple[int, int, int], tuple[str, str | None]] | None = None
    download_paths: set[str] = field(default_factory=set)
    download_pipeline: DownloadPipeline | None = None
    selected_download_message_id: int | None = None
    active_operation_message_id: int | None = None
    prefetched_messages: dict[int, MessageRef] = field(default_factory=dict)
    prefetched_files: dict[tuple[int, int, int], str] = field(default_factory=dict)
    external_media_paths: set[str] = field(default_factory=set)


@dataclass
class UnitOutcome:
    completed: bool = False
    failed: bool = False
    skipped: bool = False
    fallback_mode: str | None = None
    destinations_ok: int = 0
    destinations_failed: int = 0


class TransferEngine:
    def __init__(
        self,
        settings: Settings,
        repos: Repositories,
        gateways: GatewayProvider,
        progress: ProgressSink,
        *,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ):
        self.settings = settings
        self.repos = repos
        self.gateways = gateways
        self.progress = progress
        self._sleep = sleep or asyncio.sleep
        self._runtimes: dict[str, TaskRuntime] = {}
        self._user_sems: dict[int, asyncio.Semaphore] = {}
        self._task_counter: dict[int, int] = {}
        self._shutting_down = False

    async def start(
        self,
        config: TransferConfig,
        user_id: int,
        report_chat_id: int | None = None,
        *,
        job_id: str | None = None,
        scope: str | None = None,
        workflow: str = "transfer",
        progress_message_id: int | None = None,
        prefetched_messages: list[MessageRef] | None = None,
        prefetched_files: dict[tuple[int, int, int], str] | None = None,
    ) -> str:
        if workflow not in {"transfer", "batch", "dw"}:
            raise ValueError("Unknown transfer workflow")
        if workflow != "batch":
            config.prompt_large_files = False
        # Always transfer the selected source item; do not suppress it based on
        # a prior run's dedupe record, even for legacy saved jobs/configs.
        config.options.dedupe = False
        config.validate()
        bot_cooldown = await self.repos.floodwaits.remaining("bot", "bot")
        if bot_cooldown > 0:
            raise PermanentError(
                "The bot account is in FloodWait. Wait "
                f"{int(bot_cooldown + 0.999)} seconds before starting a new transfer."
            )
        run_id = uuid.uuid4().hex[:16]
        run = RunRecord(
            run_id=run_id,
            user_id=user_id,
            config=config,
            status=RunStatus.PENDING,
            report_chat_id=report_chat_id or user_id,
            job_id=job_id,
            active_mode=config.mode.label,
            workflow=workflow,
            progress_message_id=progress_message_id,
        )
        await self.repos.runs.create(run)
        runtime = self.make_runtime(
            run,
            config,
            scope=scope or run_id,
            persist=True,
        )
        if prefetched_messages:
            runtime.prefetched_messages = {message.message_id: message for message in prefetched_messages}
        if prefetched_files:
            runtime.prefetched_files = dict(prefetched_files)
            runtime.external_media_paths = set(prefetched_files.values())
        runtime.pause_event.set()
        runtime.started_monotonic = time.monotonic()
        runtime.task_number = self._next_task_number(user_id)
        self._runtimes[run_id] = runtime
        runtime.task = asyncio.create_task(self._run_guarded(runtime))
        log.info(
            "queued transfer",
            extra={
                "run_id": run_id,
                "user_id": user_id,
                "mode": config.mode.value,
                "filter": config.filter.value,
            },
        )
        return run_id

    def make_runtime(
        self,
        run: RunRecord,
        config: TransferConfig,
        *,
        scope: str,
        persist: bool,
        progress: ProgressSink | None = None,
        report_chat_id: int | None = None,
    ) -> TaskRuntime:
        runtime = TaskRuntime(
            run=run,
            config=config,
            report_chat_id=report_chat_id or run.report_chat_id or run.user_id,
            user_id=run.user_id,
            scope=scope,
            persist=persist,
            progress=progress,
            active_mode=run.active_mode or config.mode.label,
            started_monotonic=time.monotonic(),
        )
        return runtime

    async def resume_run(self, run: RunRecord, *, paused: bool = False) -> str:
        if run.run_id in self._runtimes:
            return run.run_id
        run.config.force_download_upload()
        run.active_mode = TransferMode.DOWNLOAD_UPLOAD.label
        runtime = self.make_runtime(run, run.config, scope=run.run_id, persist=True)
        runtime.started_monotonic = time.monotonic()
        runtime.task_number = self._next_task_number(run.user_id)
        if not paused:
            runtime.pause_event.set()
        self._runtimes[run.run_id] = runtime
        runtime.task = asyncio.create_task(self._run_guarded(runtime, resuming=True))
        return run.run_id

    async def recover(self) -> list[str]:
        resumed: list[str] = []
        runs = await self.repos.runs.list_active()
        for run in runs:
            if run.status is RunStatus.CANCELLED:
                continue
            try:
                run.config.force_download_upload()
                run.active_mode = TransferMode.DOWNLOAD_UPLOAD.label
                run.config.validate()
            except Exception as exc:
                run.status = RunStatus.FAILED
                run.error = f"Cannot resume: {exc}"
                run.finished_at = utcnow()
                await self.repos.runs.save(run)
                continue
            was_paused = run.status is RunStatus.PAUSED
            if not was_paused:
                run.status = RunStatus.RUNNING
                if not run.started_at:
                    run.started_at = utcnow()
            await self.repos.runs.save(run)
            await self.resume_run(run, paused=was_paused)
            resumed.append(run.run_id)
            try:
                target = run.report_chat_id or run.user_id
                await self._notice(
                    None,
                    run.user_id,
                    target,
                    "Bot restarted and resumed your transfer"
                    + (" (still paused)" if was_paused else ""),
                )
            except Exception:
                pass
            log.info(
                "resumed transfer after restart",
                extra={"run_id": run.run_id, "paused": was_paused},
            )
        return resumed

    async def _run_guarded(self, runtime: TaskRuntime, *, resuming: bool = False) -> None:
        semaphore = self._user_semaphore(runtime.user_id)
        try:
            async with semaphore:
                if self._shutting_down or runtime.stop_event.is_set():
                    raise TaskStopped()
                await self._execute(runtime)
        except asyncio.CancelledError:
            await self._mark_interrupted(runtime, "Bot is shutting down")
            raise
        except TaskStopped:
            await self._finish(runtime, RunStatus.CANCELLED, "Stopped by user")
        except Exception as exc:
            log.exception(
                "transfer task crashed",
                extra={"run_id": runtime.run.run_id, "user_id": runtime.user_id},
            )
            await self._finish(runtime, RunStatus.FAILED, str(exc) or exc.__class__.__name__)
        finally:
            self._decrement_task_number(runtime.user_id)

    async def _execute(self, runtime: TaskRuntime) -> None:
        config = runtime.config
        run = runtime.run
        try:
            gateway = await self.gateways.get_gateway(runtime.user_id, config.account_id)
        except Exception as exc:
            raise PermanentError(f"Could not open the selected account: {exc}") from exc
        await self._handle_account_cooldown(runtime, gateway)
        if not run.started_at:
            run.started_at = utcnow()
        run.status = RunStatus.RUNNING
        run.active_mode = runtime.active_mode
        await self._persist(runtime)
        self._prepare_workspace(runtime)
        try:
            source = await gateway.resolve_chat(config.source.chat_id)
            config.source = source
            if run.workflow in {"batch", "dw"}:
                await gateway.ensure_source_member(source.chat_id)
        except Exception as exc:
            raise PermanentError(f"Could not read the source chat: {exc}") from exc
        start_id, end_id = await self._resolve_range(runtime, gateway)
        if start_id is None or end_id is None:
            await self._finish(runtime, RunStatus.COMPLETED, None)
            return
        if run.last_committed_id is not None and run.last_committed_id >= end_id:
            await self._finish(runtime, RunStatus.COMPLETED, None)
            return
        await self._process_range(runtime, gateway, start_id, end_id)
        if runtime.stop_event.is_set():
            raise TaskStopped()
        await self._finish(runtime, RunStatus.COMPLETED, None)

    def _prepare_workspace(self, runtime: TaskRuntime) -> None:
        workspace_root = os.path.realpath(self.settings.download_dir)
        run = runtime.run
        run_component = os.path.basename(str(run.run_id))
        runtime.temp_dir = os.path.realpath(os.path.join(workspace_root, run_component))
        try:
            confined = os.path.commonpath((workspace_root, runtime.temp_dir)) == workspace_root
        except ValueError:
            confined = False
        if not confined or runtime.temp_dir == workspace_root or run_component != str(run.run_id):
            raise PermanentError("Transfer workspace must stay inside the configured Pyrogram project folder")
        os.makedirs(runtime.temp_dir, exist_ok=True)
        log.info(
            "transfer temp workspace: %s",
            runtime.temp_dir,
            extra={"run_id": run.run_id, "user_id": runtime.user_id},
        )

    async def _resolve_range(
        self, runtime: TaskRuntime, gateway: AccountGateway
    ) -> tuple[int | None, int | None]:
        run = runtime.run
        config = runtime.config
        if run.resolved_start_id is not None and run.resolved_end_id is not None:
            start_id, end_id = run.resolved_start_id, run.resolved_end_id
        elif config.selected_message_ids is not None:
            start_id, end_id = min(config.selected_message_ids), max(config.selected_message_ids)
            run.resolved_start_id, run.resolved_end_id = start_id, end_id
        elif config.count is not None:
            runtime.item_status = "resolving latest messages"
            await self._emit(runtime)
            messages = await gateway.get_recent_messages(config.source.chat_id, config.count)
            if not messages:
                run.counters["filtered"] = run.counters.get("filtered", 0)
                await self._persist(runtime)
                return None, None
            start_id = min(message.message_id for message in messages)
            end_id = max(message.message_id for message in messages)
            run.resolved_start_id = start_id
            run.resolved_end_id = end_id
        else:
            start_id = int(config.start_id or 1)
            end_id = int(config.end_id or start_id)
            run.resolved_start_id = start_id
            run.resolved_end_id = end_id
        if run.last_committed_id is not None:
            start_id = max(start_id, run.last_committed_id + 1)
        run.current_window = (start_id, end_id)
        await self._persist(runtime)
        await self._emit(runtime)
        return start_id, end_id

    async def _process_range(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        start_id: int,
        end_id: int,
    ) -> None:
        selection = sorted(set(runtime.config.selected_message_ids or []))
        runtime.worker_total = (
            len(selection) if selection else
            len(runtime.prefetched_messages) if runtime.prefetched_messages else
            max(0, end_id - start_id + 1)
        )
        effective_download_workers = (
            min(MAX_PARALLEL_DOWNLOAD_SESSIONS, self.settings.download_parallel_workers)
            if runtime.config.options.parallel_transfer
            else 1
        )
        effective_upload_workers = min(
            MAX_PARALLEL_UPLOAD_TRANSMISSIONS,
            self.settings.upload_parallel_workers,
        )
        log.info(
            "Worker started: task=TASK %s (%s) mode=download total=%s forward_delay=%.1f architecture=ordered_pipeline download_workers=%s upload_workers=1 upload_part_workers=%s (configured=%s) download_file_workers=%s",
            runtime.task_number,
            runtime.run.run_id,
            runtime.worker_total,
            runtime.config.delay_seconds,
            effective_download_workers,
            effective_upload_workers,
            self.settings.upload_parallel_workers,
            self.settings.download_prefetch_workers if runtime.config.options.parallel_transfer else 1,
            extra={"run_id": runtime.run.run_id, "user_id": runtime.user_id},
        )
        window_start = start_id
        while window_start <= end_id:
            window_end = min(end_id, window_start + self.settings.fetch_window - 1)
            if selection:
                index = bisect_left(selection, window_start)
                if index >= len(selection):
                    break
                window_start = selection[index]
                window_end = selection[min(len(selection) - 1, index + self.settings.fetch_window - 1)]
            if runtime.stop_event.is_set():
                raise TaskStopped()
            await self._wait_if_paused(runtime)
            runtime.run.current_window = (window_start, window_end)
            runtime.item_status = f"fetching window {window_start}-{window_end}"
            await self._persist(runtime)
            await self._emit(runtime)
            if runtime.prefetched_messages:
                wanted = (
                    [mid for mid in selection if window_start <= mid <= window_end]
                    if selection else list(range(window_start, window_end + 1))
                )
                messages = [runtime.prefetched_messages[mid] for mid in wanted if mid in runtime.prefetched_messages]
            else:
                messages = await self._fetch_window(runtime, gateway, window_start, window_end)
            foreign = [
                message for message in messages
                if int(message.chat_id) != int(runtime.config.source.chat_id)
            ]
            if foreign:
                raise PermanentError(
                    "Telegram returned messages from an unexpected chat; no item from this window was sent"
                )
            if not messages:
                raise PermanentError(
                    f"Telegram returned no accessible source messages in range "
                    f"{window_start}-{window_end}. Check the source and message IDs; "
                    "deleted messages cannot be downloaded unless they were cached earlier."
                )
            async def fetch_album_tail(ids: list[int]) -> list[MessageRef]:
                return await self._fetch_window(runtime, gateway, ids[0], ids[-1])

            if not selection and not runtime.prefetched_messages:
                messages, window_end = await extend_album_window(
                    messages, window_end, end_id, fetch_album_tail
                )
            runtime.run.current_window = (window_start, window_end)
            units = group_units(messages)
            units, filtered = filter_units(units, runtime.config.filter)
            if selection:
                requested = sum(window_start <= mid <= window_end for mid in selection)
                filtered += max(0, requested - len({m.message_id for m in messages}))
            if runtime.run.workflow in {"batch", "dw"}:
                fetched_ids = {item.message_id for item in messages if window_start <= item.message_id <= window_end}
                unavailable = max(0, window_end - window_start + 1 - len(fetched_ids))
                if unavailable:
                    counters = runtime.run.counters_with_defaults()
                    counters["skipped"] += unavailable
                    runtime.run.counters = counters
            if filtered:
                counters = runtime.run.counters_with_defaults()
                counters["filtered"] += filtered
                runtime.run.counters = counters
            runtime.item_status = "transferring"
            await self._process_units(runtime, gateway, units)
            if runtime.stop_event.is_set():
                raise TaskStopped()
            runtime.run.current_window = None
            if runtime.run.last_committed_id is None or window_end > runtime.run.last_committed_id:
                runtime.run.last_committed_id = window_end
            runtime.run.current_message_id = window_end
            await self._persist(runtime)
            window_start = window_end + 1
        runtime.run.current_window = None

    async def _process_units(self, runtime, gateway, units) -> None:
        workers = self.settings.download_prefetch_workers if runtime.config.options.parallel_transfer else 1
        pipeline = None
        if runtime.run.workflow == "batch" and runtime.config.prompt_large_files:
            for unit in units:
                for message in unit:
                    if message.has_media and message.file_size > LARGE_FILE_PROMPT_THRESHOLD:
                        runtime.large_file_events.setdefault(message.message_id, asyncio.Event())
        if runtime.config.mode is TransferMode.DOWNLOAD_UPLOAD and workers > 1:
            loop = asyncio.get_running_loop()
            notify_lock = threading.Lock()
            last_notify = 0.0

            def notify_pipeline_change():
                nonlocal last_notify
                now = time.monotonic()
                with notify_lock:
                    if now - last_notify < 0.75:
                        return
                    last_notify = now
                loop.call_soon_threadsafe(
                    lambda: asyncio.create_task(self._emit(runtime))
                )

            def cleanup(path):
                discard = getattr(gateway, "discard_download_state", None)
                if discard:
                    discard(path)
                self._remove_quietly(path)
            pipeline = DownloadPipeline((message for unit in units for message in unit), workers,
                lambda message: self._download_path(runtime, message),
                lambda entry: self._prefetch_download(runtime, gateway, entry), cleanup,
                on_change=notify_pipeline_change)
            runtime.download_pipeline = pipeline
            pipeline.start()
        try:
            for unit in units:
                try:
                    if runtime.stop_event.is_set():
                        raise TaskStopped()
                    await self._wait_if_paused(runtime)
                    if runtime.run.workflow == "batch" and runtime.config.prompt_large_files:
                        for message in unit:
                            if message.has_media and message.file_size > LARGE_FILE_PROMPT_THRESHOLD:
                                if not await self._confirm_large_file(runtime, message):
                                    runtime.skip_message_ids.add(message.message_id)
                    if any(message.message_id in runtime.skip_message_ids for message in unit):
                        runtime.skip_message_ids.difference_update(
                            message.message_id for message in unit
                        )
                        runtime.skip_event.clear()
                        if pipeline:
                            await pipeline.discard(unit)
                        await self._record_skipped(runtime, unit, "Skipped by user")
                        continue
                    if runtime.skip_event.is_set():
                        runtime.skip_event.clear()
                        await self._record_skipped(runtime, unit, "Skipped by user")
                        continue
                    runtime.current_message = unit[0]
                    runtime.current_album_count = len(unit) if unit[0].media_group_id else 1
                    runtime.current_link = unit[0].link
                    runtime.run.current_message_id = unit[0].message_id
                    runtime.download_current = runtime.download_total = 0
                    runtime.upload_current = runtime.upload_total = 0
                    runtime.download_speed_bps = runtime.upload_speed_bps = 0.0
                    runtime.download_elapsed_seconds = runtime.upload_elapsed_seconds = 0.0
                    runtime.item_status = "Fetching"
                    runtime.stage_progress = 0.0
                    await self._emit(runtime)
                    runtime.item_status = "Fetched"
                    runtime.stage_progress = 1.0
                    await self._emit(runtime)
                    runtime.item_status = "Transferring"
                    runtime.stage_progress = 0.0
                    progress_task = None
                    if runtime.config.mode in {TransferMode.COPY, TransferMode.FORWARD}:
                        progress_task = asyncio.create_task(self._animate_transfer_stage(runtime))
                    try:
                        await self.deliver_unit(runtime, gateway, unit)
                    finally:
                        runtime.skip_message_ids.difference_update(
                            message.message_id for message in unit
                        )
                        if progress_task:
                            progress_task.cancel()
                            await asyncio.gather(progress_task, return_exceptions=True)
                    runtime.item_status = "Transferred"
                    runtime.stage_progress = 1.0
                    if runtime.run.last_committed_id is None or unit[-1].message_id > runtime.run.last_committed_id:
                        runtime.run.last_committed_id = unit[-1].message_id
                    await self._persist(runtime)
                    await self._emit(runtime)
                    if runtime.config.delay_seconds:
                        await self._sleep_with_progress(runtime.config.delay_seconds, runtime)
                finally:
                    if pipeline and not runtime.stop_event.is_set():
                        await pipeline.discard(unit)
        finally:
            if pipeline:
                await pipeline.close()
            runtime.download_pipeline = None

    async def _confirm_large_file(self, runtime: TaskRuntime, message: MessageRef) -> bool:
        event = runtime.large_file_events.setdefault(message.message_id, asyncio.Event())
        prompt_fn = getattr(self.progress, "large_file_prompt", None) if self.progress else None
        prompt_id = None
        if prompt_fn:
            try:
                prompt_id = await prompt_fn(
                    runtime.user_id,
                    runtime.report_chat_id,
                    runtime.run.run_id,
                    message,
                    60,
                )
            except Exception:
                log.warning(
                    "Could not send large-file skip prompt; continuing transfer: msg=%s",
                    message.message_id,
                    exc_info=True,
                )
        if not prompt_id:
            event.set()
            runtime.large_file_events.pop(message.message_id, None)
            return True

        decision_task = asyncio.create_task(event.wait())
        stop_task = asyncio.create_task(runtime.stop_event.wait())
        timed_out = False
        skipped = False
        continued = False
        try:
            done, _ = await asyncio.wait(
                {decision_task, stop_task}, timeout=60,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task in done and runtime.stop_event.is_set():
                event.set()
                raise TaskStopped()
            if decision_task not in done:
                timed_out = True
                event.set()
            skipped = message.message_id in runtime.skip_message_ids
            continued = decision_task in done and not timed_out and not skipped
            if timed_out:
                log.info("Large-file skip prompt expired; continuing: msg=%s", message.message_id)
            if skipped:
                log.info("Large-file skip accepted before download: msg=%s", message.message_id)
        finally:
            decision_task.cancel()
            stop_task.cancel()
            await asyncio.gather(decision_task, stop_task, return_exceptions=True)
            event.set()
            runtime.large_file_events.pop(message.message_id, None)
        finish_fn = getattr(self.progress, "finish_large_file_prompt", None) if self.progress else None
        if finish_fn:
            try:
                await finish_fn(runtime.report_chat_id, prompt_id, message, skipped, continued)
            except Exception:
                log.debug("Could not update expired large-file prompt", exc_info=True)
        return not skipped

    async def _prefetch_download(self, runtime, gateway, entry: PrefetchedDownload) -> None:
        if (
            runtime.run.workflow == "batch"
            and runtime.config.prompt_large_files
            and entry.message.has_media
            and entry.message.file_size > LARGE_FILE_PROMPT_THRESHOLD
        ):
            decision = runtime.large_file_events.setdefault(
                entry.message.message_id, asyncio.Event()
            )
            await decision.wait()
            if entry.message.message_id in runtime.skip_message_ids:
                return
        await runtime.pause_event.wait()
        if runtime.stop_event.is_set():
            raise TaskStopped()
        if runtime.config.options.dedupe and all([
            await self.repos.dedup.seen(runtime.user_id, entry.message.chat_id,
                entry.message.message_id, destination.chat_id)
            for destination in runtime.config.destinations
        ]):
            return
        self._validate_caption(build_caption(entry.message, runtime.config.options.caption))
        cooldown = await self.repos.floodwaits.get("user", gateway.account_id)
        if cooldown:
            remaining = max(0.0, (cooldown["until"] - utcnow()).total_seconds())
            if remaining:
                await self._interruptible_sleep(remaining + self.settings.floodwait_margin, runtime)
                await self.repos.floodwaits.clear("user", gateway.account_id, through=cooldown["until"])
        await runtime.pause_event.wait()
        if runtime.stop_event.is_set():
            raise TaskStopped()
        entry.started_at = time.monotonic()
        entry.status = "downloading"
        if entry._changed:
            entry._changed()
        log.info("Background download started: msg=%s workers=%s", entry.message.message_id,
            self.settings.download_prefetch_workers, extra={"run_id": runtime.run.run_id})
        try:
            await asyncio.wait_for(gateway.download_media(entry.message, entry.path, progress=entry.progress,
                parallel=runtime.config.options.parallel_transfer), timeout=self.settings.chunk_operation_timeout)
            actual_size = os.path.getsize(entry.path)
            if entry.message.file_size > 0 and actual_size != entry.message.file_size:
                raise TransientError(f"Downloaded file size mismatch for message {entry.message.message_id}: "
                    f"{actual_size}/{entry.message.file_size} bytes; refusing to upload")
        except FloodWaitError as exc:
            # Publish the cooldown immediately so other download workers and
            # the ordered uploader respect it before this item's turn arrives.
            entry.retry_after = await self.repos.floodwaits.set(exc.scope, exc.identity, exc.seconds,
                exc.operation or "download")
            raise
        log.info("Background download ready: msg=%s", entry.message.message_id,
            extra={"run_id": runtime.run.run_id})

    async def _use_prefetched(self, runtime, entry: PrefetchedDownload) -> bool:
        current, total, started, finished = entry.attach(self._download_progress(runtime))
        runtime.download_current, runtime.download_total = current, total
        runtime.download_started_monotonic = (started or time.monotonic()) if not finished else 0.0
        runtime.download_elapsed_seconds = max(0.0, finished - started) if started and finished else 0.0
        runtime.download_sample_at = time.monotonic()
        runtime.download_sample_bytes = current
        await self._emit(runtime)
        async def wait_for_file():
            return await entry.task
        try:
            await self._run_gateway(wait_for_file(), runtime)
            runtime.download_started_monotonic = 0.0
            runtime.download_elapsed_seconds = max(0.0, entry.finished_at - entry.started_at)
            return True
        except FloodWaitError as exc:
            remaining = max(0.0, (entry.retry_after - utcnow()).total_seconds()) if entry.retry_after else exc.seconds
            if remaining <= 0:
                return False
            raise FloodWaitError(math.ceil(remaining), exc.scope, exc.identity, exc.operation) from exc
        finally:
            # Waiting on the file is cancellable independently of the other
            # workers; Skip only cancels the current source item.
            entry.detach()
            runtime.download_pipeline.release(entry)

    async def _fetch_window(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        window_start: int,
        window_end: int,
    ) -> list[MessageRef]:
        retry_limit = await self._retry_limit(runtime)
        ids = (
            sorted({mid for mid in runtime.config.selected_message_ids if window_start <= mid <= window_end})
            if runtime.config.selected_message_ids is not None
            else list(range(window_start, window_end + 1))
        )
        batches = [ids[index : index + 200] for index in range(0, len(ids), 200)]
        semaphore = asyncio.Semaphore(max(1, self.settings.metadata_concurrency))

        async def fetch(batch: list[int]) -> list[MessageRef]:
            async with semaphore:
                attempt = 0
                while True:
                    if runtime.stop_event.is_set():
                        raise TaskStopped()
                    try:
                        range_reader = getattr(gateway, "get_messages_in_range", None)
                        if runtime.config.selected_message_ids is None and range_reader:
                            return await range_reader(
                                runtime.config.source.chat_id, batch[0], batch[-1]
                            )
                        return await gateway.get_messages(runtime.config.source.chat_id, batch)
                    except FloodWaitError as exc:
                        await self._handle_floodwait(runtime, exc)
                    except ExpiredFileReferenceError:
                        attempt += 1
                        if attempt > retry_limit:
                            raise
                        await self._sleep(min(2**attempt, 10))
                    except TransientError:
                        attempt += 1
                        if attempt > retry_limit:
                            raise
                        await self._sleep(min(2**attempt, 10))
                    except PermanentError:
                        raise

        gather_task = asyncio.ensure_future(
            asyncio.gather(*(fetch(batch) for batch in batches))
        )
        stop_task = asyncio.create_task(runtime.stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                {gather_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if stop_task in done and gather_task not in done:
                gather_task.cancel()
                await asyncio.gather(gather_task, return_exceptions=True)
                raise TaskStopped()
            results = await gather_task
        finally:
            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
        messages: list[MessageRef] = []
        for result in results:
            messages.extend(result)
        messages.sort(key=lambda message: message.message_id)
        return messages

    async def deliver_unit(
        self, runtime: TaskRuntime, gateway: AccountGateway, unit: list[MessageRef]
    ) -> UnitOutcome:
        owns_workspace = not runtime.temp_dir
        if owns_workspace:
            self._prepare_workspace(runtime)
        runtime.media_cache = {}
        for message in unit:
            key = (message.chat_id, message.message_id, message.file_size)
            path = runtime.prefetched_files.pop(key, None)
            if path:
                runtime.media_cache[key] = (path, None)
        try:
            return await self._deliver_unit(runtime, gateway, unit)
        finally:
            cached = runtime.media_cache
            runtime.media_cache = None
            for path, thumb in (cached or {}).values():
                if path not in runtime.external_media_paths:
                    self._remove_quietly(path)
                if thumb:
                    self._remove_quietly(thumb)
            for path in runtime.download_paths:
                discard = getattr(gateway, "discard_download_state", None)
                if discard:
                    discard(path)
                self._remove_quietly(path)
            runtime.download_paths.clear()
            if owns_workspace:
                self._cleanup_temp(runtime)
                runtime.temp_dir = ""

    async def _deliver_unit(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        unit: list[MessageRef],
    ) -> UnitOutcome:
        if not unit:
            return UnitOutcome()
        config = runtime.config
        runtime.current_link = unit[0].link
        runtime.run.current_message_id = unit[0].message_id
        outcome = UnitOutcome()
        total_size = sum(message.file_size for message in unit)
        failure_reasons: list[tuple[str, str]] = []
        skipped_for_dedupe = False
        skipped_by_user = False
        for destination in config.destinations:
            if runtime.stop_event.is_set():
                raise TaskStopped()
            await self._wait_if_paused(runtime)
            if config.options.dedupe:
                seen_any = False
                for message in unit:
                    if await self.repos.dedup.seen(
                        runtime.user_id,
                        config.source.chat_id,
                        message.message_id,
                        destination.chat_id,
                    ):
                        seen_any = True
                        break
                if seen_any:
                    skipped_for_dedupe = True
                    continue
            reply_to = await self._reply_target(runtime, unit[0], destination)
            try:
                delivered_ids, fallback = await self._attempt_delivery(
                    runtime, gateway, unit, destination, reply_to
                )
                await self._record_mapping(runtime, unit, destination, delivered_ids)
                if config.options.dedupe:
                    for message in unit:
                        await self.repos.dedup.add(
                            runtime.user_id,
                            config.source.chat_id,
                            message.message_id,
                            destination.chat_id,
                        )
                outcome.destinations_ok += 1
                if fallback:
                    outcome.fallback_mode = fallback
                    runtime.active_mode = fallback
                    runtime.run.active_mode = fallback
            except ItemSkipped:
                skipped_by_user = True
                break
            except TaskStopped:
                raise
            except DestinationFailure as exc:
                failure_reasons.append((destination.label, exc.reason))
                outcome.destinations_failed += 1
            except Exception as exc:
                reason = str(exc) or exc.__class__.__name__
                failure_reasons.append((destination.label, reason))
                outcome.destinations_failed += 1
                log.warning(
                    "destination transfer failed",
                    extra={
                        "run_id": runtime.run.run_id,
                        "destination": destination.chat_id,
                        "reason": reason,
                        "error_type": type(exc).__name__,
                        "message_ids": [message.message_id for message in unit],
                    },
                    exc_info=True,
                )
        counters = runtime.run.counters_with_defaults()
        if skipped_by_user:
            counters["skipped"] += len(unit)
            outcome.skipped = True
            for message in unit:
                self._append_skipped(runtime, message, "Skipped by user")
        elif outcome.destinations_ok > 0:
            counters["completed"] += len(unit)
            counters["bytes"] += total_size
            outcome.completed = True
        elif outcome.destinations_failed > 0:
            counters["failed"] += len(unit)
            outcome.failed = True
        elif skipped_for_dedupe:
            counters["skipped"] += len(unit)
            outcome.skipped = True
            for message in unit:
                self._append_skipped(runtime, message, "Already transferred (dedupe)")
        runtime.run.counters = counters
        if outcome.completed:
            message_ids = ",".join(str(message.message_id) for message in unit)
            log.info(
                "item msg=%s transferred (%s)",
                message_ids,
                format_bytes(total_size),
                extra={"run_id": runtime.run.run_id, "destination_count": outcome.destinations_ok},
            )
        for destination_label, reason in failure_reasons:
            prefix = "Failed:" if outcome.failed else "Partial delivery:"
            for message in unit:
                self._append_skipped(runtime, message, f"{prefix} {reason}", destination_label)
        await self._persist(runtime)
        return outcome

    async def _attempt_delivery(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        unit: list[MessageRef],
        destination: Destination,
        reply_to: int | None,
    ) -> tuple[list[int], str | None]:
        retry_limit = await self._retry_limit(runtime)
        attempts = 0
        download_attempts = 0
        refetches = 0
        floodwaits = 0
        current_unit = unit
        fallback: str | None = None
        while True:
            if runtime.stop_event.is_set():
                raise TaskStopped()
            try:
                await self._handle_account_cooldown(runtime, gateway)
                delivered_ids = await self._deliver_once(
                    runtime, gateway, current_unit, destination, reply_to
                )
                self._validate_delivery_ids(current_unit, delivered_ids)
                return delivered_ids, fallback
            except FloodWaitError as exc:
                floodwaits += 1
                if floodwaits > 10:
                    raise DestinationFailure("Too many FloodWait responses", destination.label)
                await self._handle_floodwait(runtime, exc)
            except ExpiredFileReferenceError as exc:
                refetches += 1
                if refetches > 2:
                    raise DestinationFailure(
                        "Telegram file reference kept expiring", destination.label
                    ) from exc
                current_unit = await self._refetch_unit(runtime, gateway, current_unit)
                runtime.item_status = "refetched expired media, retrying"
                await self._emit(runtime)
            except NonCopyableError as exc:
                if (
                    runtime.config.mode is TransferMode.COPY
                    and runtime.config.options.fallback_to_reupload
                ):
                    if not fallback:
                        fallback = (
                            f"{TransferMode.COPY.label} (fallback: "
                            f"{TransferMode.DOWNLOAD_UPLOAD.label})"
                        )
                        runtime.active_mode = fallback
                        runtime.run.active_mode = fallback
                        await self._persist(runtime)
                        log.info(
                            "falling back to download and re-upload",
                            extra={"run_id": runtime.run.run_id},
                        )
                    delivered_ids = await self._deliver_download(
                        runtime, gateway, current_unit, destination, reply_to
                    )
                    self._validate_delivery_ids(current_unit, delivered_ids)
                    return delivered_ids, fallback
                raise DestinationFailure(str(exc), destination.label) from exc
            except SourceDownloadError as exc:
                if runtime.run.workflow == "batch":
                    download_attempts += 1
                    log.warning(
                        "Batch source download failed: msg=%s attempt=%s/2 error=%s",
                        current_unit[0].message_id,
                        download_attempts,
                        str(exc)[:300],
                    )
                    if download_attempts >= 2:
                        raise DestinationFailure(
                            f"Source download failed after one retry: {exc}",
                            destination.label,
                        ) from exc
                    await self._interruptible_sleep(2, runtime)
                    continue
                attempts += 1
                reason = str(exc) or type(exc).__name__
                log.warning(
                    "Transfer attempt interrupted: msg=%s destination=%s attempt=%s retry_limit=%s error=%s: %s",
                    current_unit[0].message_id, destination.chat_id, attempts, retry_limit,
                    type(exc).__name__, reason,
                    extra={"run_id": runtime.run.run_id, "message_id": current_unit[0].message_id,
                        "error_type": type(exc).__name__, "reason": reason},
                )
                if attempts > retry_limit:
                    raise DestinationFailure(
                        f"Network/Telegram error after {attempts} attempts: {reason}",
                        destination.label,
                    ) from exc
                await self._interruptible_sleep(min(2**attempts, 10), runtime)
            except (TransientError, asyncio.TimeoutError, OSError) as exc:
                attempts += 1
                reason = str(exc) or type(exc).__name__
                log.warning(
                    "Transfer attempt interrupted: msg=%s destination=%s attempt=%s retry_limit=%s error=%s: %s",
                    current_unit[0].message_id, destination.chat_id, attempts, retry_limit,
                    type(exc).__name__, reason,
                    extra={"run_id": runtime.run.run_id, "message_id": current_unit[0].message_id,
                        "error_type": type(exc).__name__, "reason": reason},
                )
                if attempts > retry_limit:
                    raise DestinationFailure(
                        f"Network/Telegram error after {attempts} attempts: {reason}",
                        destination.label,
                    ) from exc
                await self._interruptible_sleep(min(2**attempts, 10), runtime)
            except TaskStopped:
                raise
            except Exception:
                raise

    async def _retry_limit(self, runtime: TaskRuntime) -> int:
        if runtime.retry_limit is None:
            saved = (await self.repos.settings.get(runtime.user_id)).get("retry_count")
            try:
                limit = int(saved) if saved is not None else self.settings.default_retry_count
            except (TypeError, ValueError):
                limit = self.settings.default_retry_count
            runtime.retry_limit = max(0, min(10, limit))
        return runtime.retry_limit

    @staticmethod
    def _validate_delivery_ids(unit: list[MessageRef], delivered_ids: list[int]) -> None:
        if not delivered_ids:
            raise TransientError("Telegram returned no destination messages")
        if (
            len(delivered_ids) != len(unit)
            or any(not isinstance(value, int) or value <= 0 for value in delivered_ids)
            or len(set(delivered_ids)) != len(delivered_ids)
        ):
            # Some messages may already exist at the destination. Do not blindly
            # retry the complete unit and create duplicates.
            raise PermanentError("Telegram returned an incomplete or invalid delivery result")

    async def _deliver_once(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        unit: list[MessageRef],
        destination: Destination,
        reply_to: int | None,
    ) -> list[int]:
        config = runtime.config
        mode = config.mode
        if mode is TransferMode.DOWNLOAD_UPLOAD and not any(
            message.has_media for message in unit
        ):
            sent: list[int] = []
            for message in unit:
                text_result = build_caption(message, config.options.caption)
                if not text_result.text:
                    # Removing media captions must not erase a text-only post.
                    text_result = CaptionResult(
                        text=message.text or "",
                        entities=message.text_entities,
                    )
                if telegram_text_length(text_result.text, text_result.parse_mode) > 4096:
                    raise PermanentError("Text message exceeds Telegram's 4096 character limit")
                sent.append(
                    await self._run_gateway(
                        gateway.send_text_message(
                            destination.chat_id,
                            text_result.text or "",
                            parse_mode=text_result.parse_mode,
                            entities=text_result.entities,
                            reply_to_message_id=reply_to,
                        ),
                        runtime,
                    )
                )
            return sent
        if runtime.active_mode.startswith(TransferMode.COPY.label + " (fallback"):
            mode = TransferMode.DOWNLOAD_UPLOAD
        if mode is TransferMode.FORWARD:
            ids = await self._run_gateway(
                gateway.forward_messages(
                    config.source.chat_id,
                    destination.chat_id,
                    [message.message_id for message in unit],
                    hide_header=config.options.hide_forward_header,
                    remove_caption=not config.options.caption.preserve_source,
                    reply_to_message_id=reply_to,
                ),
                runtime,
            )
            return ids
        if mode is TransferMode.COPY:
            captions = self._copy_captions(runtime, unit)
            return await self._run_gateway(
                gateway.copy_messages(
                    config.source.chat_id,
                    destination.chat_id,
                    unit,
                    captions,
                    reply_to_message_id=reply_to,
                ),
                runtime,
            )
        return await self._deliver_download(runtime, gateway, unit, destination, reply_to)

    def _copy_captions(
        self, runtime: TaskRuntime, unit: list[MessageRef]
    ) -> list[Any] | None:
        caption = runtime.config.options.caption
        if caption.preserve_source and not caption.has_custom:
            return None
        return [build_caption(message, caption) for message in unit]

    async def _deliver_download(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        unit: list[MessageRef],
        destination: Destination,
        reply_to: int | None,
    ) -> list[int]:
        if any(message.message_id in runtime.skip_message_ids for message in unit):
            raise ItemSkipped("Skipped by user")
        caption_options = runtime.config.options.caption
        captions = [build_caption(message, caption_options) for message in unit]
        captions = [self._validate_caption(result) for result in captions]
        paths: list[str] = []
        thumbs: list[str | None] = []
        try:
            for message in unit:
                runtime.current_message = message
                runtime.run.current_message_id = message.message_id
                runtime.current_link = message.link
                path = self._download_path(runtime, message)
                # Register the path before starting the download so failed or
                # cancelled parallel attempts are also removed in the finally
                # block below.
                paths.append(path)
                runtime.download_paths.add(path)
                cache_key = (message.chat_id, message.message_id, message.file_size)
                cached = (runtime.media_cache or {}).get(cache_key)
                if cached and os.path.isfile(cached[0]) and (
                    message.file_size <= 0 or os.path.getsize(cached[0]) == message.file_size
                ):
                    paths[-1] = cached[0]
                    thumbs.append(cached[1])
                    runtime.item_status = "Downloaded (reusing local file)"
                    runtime.download_current = runtime.download_total = message.file_size
                    await self._emit(runtime)
                    continue
                if runtime.media_cache is not None:
                    runtime.media_cache.pop(cache_key, None)
                entry = runtime.download_pipeline.take(message) if runtime.download_pipeline else None
                if entry:
                    path = entry.path
                    paths[-1] = path
                    runtime.download_paths.add(path)
                runtime.item_status = f"downloading message {message.message_id}"
                partial_bytes = getattr(gateway, "partial_download_bytes", lambda _path: 0)
                runtime.download_current = partial_bytes(path)
                runtime.download_total = message.file_size
                runtime.download_speed_bps = 0.0
                runtime.download_elapsed_seconds = 0.0
                runtime.download_started_monotonic = time.monotonic()
                runtime.download_sample_at = runtime.download_started_monotonic
                runtime.download_sample_bytes = runtime.download_current
                log.info(
                    "Download %s: msg=%s -> %s (%s)",
                    "resumed" if runtime.download_current else "started",
                    message.message_id,
                    path,
                    format_bytes(message.file_size),
                    extra={"run_id": runtime.run.run_id, "message_id": message.message_id, "size_bytes": message.file_size},
                )
                await self._emit(runtime)
                try:
                    reused = await self._use_prefetched(runtime, entry) if entry else False
                    if not reused:
                        await self._run_gateway(
                            gateway.download_media(
                                message,
                                path,
                                progress=self._download_progress(runtime),
                                parallel=runtime.config.options.parallel_transfer,
                            ),
                            runtime,
                            timeout=self.settings.chunk_operation_timeout,
                        )
                    actual_size = os.path.getsize(path)
                    if message.file_size > 0 and actual_size != message.file_size:
                        raise TransientError(
                            f"Downloaded file size mismatch for message {message.message_id}: "
                            f"{actual_size}/{message.file_size} bytes; refusing to upload"
                        )
                except (TransientError, asyncio.TimeoutError, OSError) as exc:
                    raise SourceDownloadError(str(exc) or type(exc).__name__) from exc
                self._freeze_stage_timer(runtime, "download")
                runtime.download_current = runtime.download_total
                runtime.item_status = "Downloaded"
                log.info(
                    "Download finished: msg=%s (%s)",
                    message.message_id,
                    format_bytes(message.file_size),
                    extra={"run_id": runtime.run.run_id, "message_id": message.message_id, "size_bytes": message.file_size},
                )
                # Publish completion immediately so the card stops advancing
                # the download timer while thumbnail work or upload continues.
                await self._emit(runtime)
                thumb = await self._prepare_thumbnail(runtime, gateway, message)
                thumbs.append(thumb)
                if runtime.media_cache is not None:
                    runtime.media_cache[cache_key] = (path, thumb)
            if runtime.run.status is RunStatus.PAUSED:
                await self._wait_if_paused(runtime)
            if any(message.message_id in runtime.skip_message_ids for message in unit):
                raise ItemSkipped("Skipped by user")
            await self._handle_account_cooldown(runtime, gateway)
            runtime.item_status = "uploading"
            runtime.upload_current = 0
            runtime.upload_total = (
                sum(message.file_size for message in unit)
                if self._can_upload_album(unit)
                else unit[0].file_size
            )
            runtime.upload_speed_bps = 0.0
            runtime.upload_elapsed_seconds = 0.0
            runtime.upload_started_monotonic = time.monotonic()
            runtime.upload_sample_at = runtime.upload_started_monotonic
            runtime.upload_sample_bytes = 0
            upload_ids = ",".join(str(message.message_id) for message in unit)
            upload_size = sum(message.file_size for message in unit)
            await self._emit(runtime)
            if self._can_upload_album(unit):
                log.info(
                    "album upload start: msgs=%s size=%s destination=%s upload_part_workers=%s",
                    upload_ids,
                    format_bytes(upload_size),
                    destination.label,
                    min(MAX_PARALLEL_UPLOAD_TRANSMISSIONS, self.settings.upload_parallel_workers),
                    extra={"run_id": runtime.run.run_id, "size_bytes": upload_size},
                )
                try:
                    ids = await self._run_gateway(
                        gateway.upload_media_group(
                            destination.chat_id,
                            paths,
                            unit,
                            captions,
                            thumb_paths=thumbs,
                            reply_to_message_id=reply_to,
                            progress=self._album_upload_progress(
                                runtime, sum(message.file_size for message in unit)
                            ),
                        ),
                        runtime,
                        timeout=self.settings.chunk_operation_timeout * max(1, len(unit)),
                    )
                    runtime.upload_current = sum(message.file_size for message in unit)
                    runtime.upload_total = runtime.upload_current
                    self._freeze_stage_timer(runtime, "upload")
                    runtime.item_status = "Uploaded"
                    log.info(
                        "album upload complete: msgs=%s size=%s destination=%s",
                        upload_ids,
                        format_bytes(upload_size),
                        destination.label,
                        extra={"run_id": runtime.run.run_id, "size_bytes": upload_size},
                    )
                    await self._emit(runtime)
                    return ids
                except PermanentError as exc:
                    log.error(
                        "album upload rejected; preserving album and failing this unit",
                        extra={"run_id": runtime.run.run_id, "reason": str(exc)},
                    )
                    raise PermanentError(
                        f"Telegram rejected album {upload_ids}: {exc}"
                    ) from exc
            ids = []
            for index, message in enumerate(unit):
                runtime.upload_current = 0
                runtime.upload_total = message.file_size
                runtime.item_status = "uploading"
                if not runtime.upload_started_monotonic:
                    runtime.upload_started_monotonic = time.monotonic()
                    runtime.upload_sample_at = runtime.upload_started_monotonic
                    runtime.upload_sample_bytes = 0
                await self._emit(runtime)
                log.info(
                    "upload start: msg=%s size=%s destination=%s upload_part_workers=%s",
                    message.message_id,
                    format_bytes(message.file_size),
                    destination.label,
                    min(MAX_PARALLEL_UPLOAD_TRANSMISSIONS, self.settings.upload_parallel_workers),
                    extra={"run_id": runtime.run.run_id, "message_id": message.message_id, "size_bytes": message.file_size},
                )
                message_id = await self._run_gateway(
                    gateway.upload_media(
                        destination.chat_id,
                        paths[index],
                        message,
                        captions[index],
                        thumb_path=thumbs[index],
                        reply_to_message_id=reply_to if index == 0 else None,
                        progress=self._upload_progress(runtime),
                    ),
                    runtime,
                    timeout=self.settings.chunk_operation_timeout,
                )
                runtime.upload_current = runtime.upload_total
                ids.append(message_id)
                self._freeze_stage_timer(runtime, "upload")
                runtime.item_status = "Uploaded"
                log.info(
                    "upload complete: msg=%s size=%s destination=%s",
                    message.message_id,
                    format_bytes(message.file_size),
                    destination.label,
                    extra={"run_id": runtime.run.run_id, "message_id": message.message_id, "size_bytes": message.file_size},
                )
                await self._emit(runtime)
            return ids
        finally:
            self._freeze_stage_timer(runtime, "download")
            self._freeze_stage_timer(runtime, "upload")
            retained = {
                filename
                for pair in (runtime.media_cache or {}).values()
                for filename in pair if filename
            }
            for path in paths:
                partial_bytes = getattr(gateway, "partial_download_bytes", lambda _path: 0)
                if path not in retained and not partial_bytes(path):
                    self._remove_quietly(path)
            for thumb in thumbs:
                if thumb and thumb not in retained:
                    self._remove_quietly(thumb)

    @staticmethod
    def _freeze_stage_timer(runtime: TaskRuntime, direction: str) -> None:
        started_attr = f"{direction}_started_monotonic"
        elapsed_attr = f"{direction}_elapsed_seconds"
        started = getattr(runtime, started_attr)
        if not started:
            return
        elapsed = max(0.0, time.monotonic() - started)
        setattr(runtime, elapsed_attr, getattr(runtime, elapsed_attr) + elapsed)
        setattr(runtime, started_attr, 0.0)

    def _can_upload_album(self, unit: list[MessageRef]) -> bool:
        if len(unit) < 2 or len(unit) > 10 or not unit[0].media_group_id:
            return False
        kinds = {message.kind for message in unit}
        # Telegram accepts photo/video mixes and document-only albums. It
        # rejects animation/audio mixes and heterogeneous document groups;
        # those must be sent individually instead of losing the entire album
        # attempt to MEDIA_EMPTY / MEDIA_GROUPED_INVALID.
        photo_video = {MediaKind.PHOTO, MediaKind.VIDEO}
        documents = {MediaKind.DOCUMENT, MediaKind.OTHER}
        return (
            kinds <= photo_video
            or (len(kinds) == 1 and kinds <= documents)
        )

    async def _prepare_thumbnail(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        message: MessageRef,
    ) -> str | None:
        options = runtime.config.options
        if message.kind not in {MediaKind.VIDEO, MediaKind.DOCUMENT}:
            return None
        thumbnail_mode = options.selected_thumbnail_mode
        log.info(
            "Preparing thumbnail for message %s using mode=%s",
            message.message_id, thumbnail_mode,
        )
        if thumbnail_mode == "none":
            return None
        base = os.path.join(
            runtime.temp_dir,
            f"thumb_{message.chat_id}_{message.message_id}",
        )
        thumb_path = f"{base}.jpg"
        async def try_thumbnail(operation: Awaitable[str | None]) -> str | None:
            try:
                result = await self._run_gateway(
                    operation, runtime, timeout=self.settings.chunk_operation_timeout
                )
                if result and os.path.isfile(result) and os.path.getsize(result) > 0:
                    return result
            except (TaskStopped, ItemSkipped):
                raise
            except Exception:
                log.warning(
                    "Thumbnail preparation failed for message %s; trying fallback",
                    message.message_id,
                    exc_info=True,
                )
            return None

        if thumbnail_mode == "preserve":
            cover = await try_thumbnail(gateway.download_cover(message, thumb_path))
            if cover:
                log.info("Using usable source cover for message %s", message.message_id)
                return cover
            thumb = await try_thumbnail(gateway.download_thumbnail(message, thumb_path))
            if thumb:
                log.info("Using usable source thumbnail for message %s", message.message_id)
                return thumb
        generate_fallback = thumbnail_mode in {"first_frame", "best_frame"} or (
            thumbnail_mode == "preserve"
            and message.kind in {MediaKind.VIDEO, MediaKind.ANIMATION}
        )
        if generate_fallback and message.kind in {
            MediaKind.VIDEO,
            MediaKind.ANIMATION,
        }:
            video_path = self._download_path(runtime, message)
            if os.path.exists(video_path):
                if thumbnail_mode in {"best_frame", "preserve"}:
                    best_generator = getattr(gateway, "generate_best_thumbnail", None)
                    if best_generator:
                        raw_media = getattr(message.raw, message.kind.value, None)
                        duration = float(getattr(raw_media, "duration", 0) or 0)
                        generated = await try_thumbnail(
                            best_generator(video_path, thumb_path, duration)
                        )
                    else:
                        generated = await try_thumbnail(
                            gateway.generate_thumbnail(video_path, thumb_path)
                        )
                else:
                    generated = await try_thumbnail(
                        gateway.generate_thumbnail(video_path, thumb_path)
                    )
                if generated:
                    log.info(
                        "Using generated %s thumbnail for message %s",
                        "sharpest sampled-frame" if thumbnail_mode in {"best_frame", "preserve"} else "first-frame",
                        message.message_id,
                    )
                    return generated
        self._remove_quietly(thumb_path)
        return None

    def _validate_caption(self, result: Any) -> Any:
        if result.text and telegram_text_length(result.text, result.parse_mode) > 1024:
            raise PermanentError("Caption exceeds Telegram's 1024 character limit")
        return result

    def _download_path(self, runtime: TaskRuntime, message: MessageRef) -> str:
        extension = {
            MediaKind.PHOTO: ".jpg",
            MediaKind.VIDEO: ".mp4",
            MediaKind.ANIMATION: ".mp4",
            MediaKind.AUDIO: ".mp3",
            MediaKind.VOICE: ".ogg",
            MediaKind.VIDEO_NOTE: ".mp4",
            MediaKind.STICKER: ".webp",
        }.get(message.kind, "")
        if message.file_name:
            _, file_extension = os.path.splitext(message.file_name)
            if file_extension:
                if message.kind is MediaKind.VIDEO and file_extension.casefold() == ".gif":
                    # A typed Telegram video stays a video even when its
                    # source filename is mislabeled as GIF.
                    extension = ".mp4"
                elif message.kind is MediaKind.ANIMATION:
                    # An animation must only use .mp4 or .gif, never a static image extension like .jpg/.png
                    if file_extension.casefold() in {".mp4", ".gif"}:
                        extension = file_extension.casefold()
                    else:
                        extension = ".mp4"
                else:
                    extension = file_extension
        return os.path.join(
            runtime.temp_dir,
            f"{message.chat_id}_{message.message_id}{extension}",
        )

    def _download_progress(self, runtime: TaskRuntime) -> Callable[[int, int], None]:
        return self._progress_callback(runtime, "download")

    def _upload_progress(self, runtime: TaskRuntime) -> Callable[[int, int], None]:
        return self._progress_callback(runtime, "upload")

    def _album_upload_progress(
        self, runtime: TaskRuntime, total_size: int
    ) -> Callable[[int, int], None]:
        report = self._upload_progress(runtime)
        offset = 0
        previous_current = 0
        previous_total = 0
        gate = threading.Lock()

        def update(current: int, item_total: int) -> None:
            nonlocal offset, previous_current, previous_total
            with gate:
                # Pyrogram invokes the same callback for each media item. Detect
                # the next file when its byte counter resets and make one album-wide bar.
                if current < previous_current:
                    offset += previous_total
                previous_current = current
                previous_total = item_total
                combined = min(total_size, offset + current)
            report(combined, total_size)

        return update

    def _progress_callback(
        self, runtime: TaskRuntime, direction: str
    ) -> Callable[[int, int], None]:
        loop = asyncio.get_running_loop()
        last_emit = 0.0
        gate = threading.Lock()

        def update(current: int, total: int) -> None:
            nonlocal last_emit
            now = time.monotonic()
            with gate:
                if direction == "download":
                    runtime.download_current = current
                    if total:
                        runtime.download_total = total
                    previous_at = runtime.download_sample_at
                    previous_bytes = runtime.download_sample_bytes
                    if current >= previous_bytes and now > previous_at:
                        runtime.download_speed_bps = (current - previous_bytes) / (now - previous_at)
                    runtime.download_sample_at = now
                    runtime.download_sample_bytes = current
                else:
                    runtime.upload_current = current
                    if total:
                        runtime.upload_total = total
                    previous_at = runtime.upload_sample_at
                    previous_bytes = runtime.upload_sample_bytes
                    if current >= previous_bytes and now > previous_at:
                        runtime.upload_speed_bps = (current - previous_bytes) / (now - previous_at)
                    runtime.upload_sample_at = now
                    runtime.upload_sample_bytes = current
                if now - last_emit < 0.5:
                    return
                last_emit = now
            loop.call_soon_threadsafe(lambda: asyncio.create_task(self._emit(runtime)))

        return update

    async def _record_mapping(
        self,
        runtime: TaskRuntime,
        unit: list[MessageRef],
        destination: Destination,
        delivered_ids: list[int],
    ) -> None:
        if not delivered_ids:
            return
        for index, message in enumerate(unit):
            destination_id = (
                delivered_ids[index]
                if index < len(delivered_ids)
                else delivered_ids[0]
            )
            await self.repos.mappings.upsert(
                runtime.scope,
                runtime.config.source.chat_id,
                message.message_id,
                destination.chat_id,
                destination_id,
                source_text=message.text or message.caption,
            )

    async def _reply_target(
        self,
        runtime: TaskRuntime,
        message: MessageRef,
        destination: Destination,
    ) -> int | None:
        if not runtime.config.options.reply_mapping or not message.reply_to_message_id:
            return None
        mappings = await self.repos.mappings.for_source(
            runtime.scope,
            runtime.config.source.chat_id,
            message.reply_to_message_id,
        )
        for mapping in mappings:
            if int(mapping.get("dest_chat_id")) == destination.chat_id:
                return int(mapping["dest_message_id"])
        return None

    async def _refetch_unit(
        self,
        runtime: TaskRuntime,
        gateway: AccountGateway,
        unit: list[MessageRef],
    ) -> list[MessageRef]:
        messages = await gateway.get_messages(
            runtime.config.source.chat_id, [message.message_id for message in unit]
        )
        by_id = {message.message_id: message for message in messages}
        refreshed: list[MessageRef] = []
        for message in unit:
            replacement = by_id.get(message.message_id)
            if replacement is None:
                raise PermanentError(
                    f"Source message {message.message_id} is no longer available"
                )
            refreshed.append(replacement)
        return refreshed

    async def _record_skipped(
        self, runtime: TaskRuntime, unit: list[MessageRef], reason: str
    ) -> None:
        counters = runtime.run.counters_with_defaults()
        counters["skipped"] += len(unit)
        runtime.run.counters = counters
        for message in unit:
            self._append_skipped(runtime, message, reason)
        if runtime.run.last_committed_id is None or unit[-1].message_id > runtime.run.last_committed_id:
            runtime.run.last_committed_id = unit[-1].message_id
        runtime.item_status = reason
        await self._persist(runtime)
        await self._emit(runtime)

    def _append_skipped(
        self,
        runtime: TaskRuntime,
        message: MessageRef,
        reason: str,
        destination: str | None = None,
    ) -> None:
        runtime.run.skipped_items.append(
            {
                "message_id": message.message_id,
                "link": message.link
                or message_link(
                    runtime.config.source.chat_id,
                    message.message_id,
                    runtime.config.source.username,
                ),
                "reason": reason,
                "destination": destination,
            }
        )

    async def _run_gateway(
        self,
        awaitable: Awaitable[Any],
        runtime: TaskRuntime,
        *,
        timeout: float | None = None,
    ) -> Any:
        if runtime.stop_event.is_set():
            raise TaskStopped()
        previous_operation_message_id = runtime.active_operation_message_id
        runtime.active_operation_message_id = (
            runtime.current_message.message_id if runtime.current_message else None
        )
        if timeout:
            operation = asyncio.create_task(asyncio.wait_for(awaitable, timeout))
        else:
            operation = asyncio.create_task(awaitable)
        stop_wait = asyncio.create_task(runtime.stop_event.wait())
        skip_wait = asyncio.create_task(runtime.skip_event.wait())
        try:
            done, _ = await asyncio.wait(
                {operation, stop_wait, skip_wait}, return_when=asyncio.FIRST_COMPLETED
            )
            if operation in done:
                return operation.result()
            if stop_wait in done:
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)
                raise TaskStopped()
            if skip_wait in done:
                runtime.skip_event.clear()
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)
                raise ItemSkipped("Skipped by user")
            return await operation
        finally:
            stop_wait.cancel()
            skip_wait.cancel()
            await asyncio.gather(stop_wait, skip_wait, return_exceptions=True)
            if not operation.done():
                operation.cancel()
                await asyncio.gather(operation, return_exceptions=True)
            runtime.active_operation_message_id = previous_operation_message_id

    async def _handle_floodwait(self, runtime: TaskRuntime, exc: FloodWaitError) -> None:
        seconds = exc.seconds
        until = await self.repos.floodwaits.set(
            exc.scope, exc.identity, seconds, exc.operation or "transfer"
        )
        counters_wait = max(1, int(seconds))
        expires_at = until.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        runtime.item_status = (
            f"Telegram transfer rate limit: waiting {counters_wait}s; expires {expires_at}"
        )
        now = time.monotonic()
        if now - runtime.floodwait_notified_at > 30:
            runtime.floodwait_notified_at = now
            await self._notice(
                runtime,
                runtime.user_id,
                runtime.report_chat_id,
                f"Telegram FloodWait: pausing this task for about {counters_wait} seconds; "
                f"expected expiry {expires_at}",
            )
        await self._emit(runtime)
        log.warning(
            "FloodWait encountered: wait=%ss expires_at=%s scope=%s operation=%s run_id=%s",
            seconds,
            until.astimezone(timezone.utc).isoformat(timespec="seconds"),
            exc.scope,
            exc.operation or "unknown",
            runtime.run.run_id,
        )
        await self._countdown_saved_cooldown(
            runtime, exc.scope, exc.identity, until, "Telegram transfer rate limit"
        )
        await self._interruptible_sleep(self.settings.floodwait_margin, runtime)
        # Cancellation must preserve the cooldown. A concurrent task may also
        # have extended it while this task waited.
        await self.repos.floodwaits.clear(exc.scope, exc.identity, through=until)
        log.info(
            "FloodWait finished",
            extra={"run_id": runtime.run.run_id, "scope": exc.scope},
        )

    async def _countdown_saved_cooldown(
        self,
        runtime: TaskRuntime,
        scope: str,
        identity: str,
        until,
        label: str,
    ):
        """Refresh the transfer card with the live remaining Telegram wait."""
        latest_until = until
        next_refresh = 0.0
        refresh_interval = max(1.0, self.settings.progress_edit_interval)
        while True:
            now = time.monotonic()
            if now >= next_refresh:
                saved = await self.repos.floodwaits.get(scope, identity)
                saved_until = saved.get("until") if saved else None
                if saved_until and saved_until > latest_until:
                    latest_until = saved_until
                next_refresh = time.monotonic() + refresh_interval
            remaining = max(0.0, (latest_until - utcnow()).total_seconds())
            if remaining <= 0:
                break
            expires_at = latest_until.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            runtime.item_status = (
                f"{label}: {math.ceil(remaining)}s remaining; expires {expires_at}"
            )
            await self._emit(runtime)
            await self._interruptible_sleep(min(1.0, remaining), runtime)
        runtime.item_status = "Telegram cooldown elapsed; resuming"
        await self._emit(runtime)
        return latest_until

    async def _handle_account_cooldown(
        self, runtime: TaskRuntime, gateway: AccountGateway
    ) -> None:
        cooldown = await self.repos.floodwaits.get("user", gateway.account_id)
        notified = False
        while cooldown and cooldown.get("until"):
            original_until = cooldown["until"]
            remaining = max(0.0, (original_until - utcnow()).total_seconds())
            if remaining <= 0:
                await self.repos.floodwaits.clear(
                    "user", gateway.account_id, through=original_until
                )
                cooldown = await self.repos.floodwaits.get("user", gateway.account_id)
                continue
            if not notified:
                await self._notice(
                    runtime,
                    runtime.user_id,
                    runtime.report_chat_id,
                    "Telegram rate-limited a transfer request for the selected account. "
                    "This can be specific to the bot's transfer request, so Telegram may "
                    "still work normally in the app. The transfer card will count down "
                    f"the remaining wait (about {math.ceil(remaining)} seconds).",
                )
                notified = True
            await self._countdown_saved_cooldown(
                runtime,
                "user",
                gateway.account_id,
                original_until,
                "Telegram transfer cooldown",
            )
            await self._interruptible_sleep(self.settings.floodwait_margin, runtime)
            await self.repos.floodwaits.clear(
                "user", gateway.account_id, through=original_until
            )
            cooldown = await self.repos.floodwaits.get("user", gateway.account_id)

    async def _wait_if_paused(self, runtime: TaskRuntime) -> None:
        if runtime.pause_event.is_set():
            return
        if runtime.run.status is not RunStatus.PAUSED:
            runtime.run.status = RunStatus.PAUSED
            await self._persist(runtime)
            await self._emit(runtime)
        pause_wait = asyncio.create_task(runtime.pause_event.wait())
        stop_wait = asyncio.create_task(runtime.stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                {pause_wait, stop_wait}, return_when=asyncio.FIRST_COMPLETED
            )
            if stop_wait in done and pause_wait not in done:
                raise TaskStopped()
        finally:
            pause_wait.cancel()
            stop_wait.cancel()
            await asyncio.gather(pause_wait, stop_wait, return_exceptions=True)
        runtime.run.status = RunStatus.RUNNING
        await self._persist(runtime)
        await self._emit(runtime)

    async def _interruptible_sleep(self, seconds: float, runtime: TaskRuntime) -> None:
        if seconds <= 0:
            return
        sleep_task = asyncio.create_task(self._sleep(seconds))
        stop_task = asyncio.create_task(runtime.stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                {sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if stop_task in done and sleep_task not in done:
                raise TaskStopped()
        finally:
            sleep_task.cancel()
            stop_task.cancel()
            await asyncio.gather(sleep_task, stop_task, return_exceptions=True)

    async def _animate_transfer_stage(self, runtime: TaskRuntime) -> None:
        started = time.monotonic()
        duration = max(3.0, min(12.0, runtime.config.delay_seconds or 5.0))
        try:
            while not runtime.stop_event.is_set():
                runtime.stage_progress = min(
                    0.9, 0.9 * (time.monotonic() - started) / duration
                )
                await self._emit(runtime)
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise

    async def _sleep_with_progress(self, seconds: float, runtime: TaskRuntime) -> None:
        runtime.delay_total = seconds
        runtime.delay_progress = 0.0
        runtime.item_status = "Waiting for next message"
        started = time.monotonic()
        await self._emit(runtime)
        try:
            while True:
                remaining = seconds - (time.monotonic() - started)
                if remaining <= 0:
                    break
                runtime.delay_progress = min(0.99, (seconds - remaining) / seconds)
                await self._emit(runtime)
                await self._interruptible_sleep(min(0.5, remaining), runtime)
        finally:
            runtime.delay_progress = 0.0
            runtime.delay_total = 0.0

    async def pause(self, run_id: str) -> bool:
        runtime = self._runtimes.get(run_id)
        if not runtime or runtime.run.status.terminal:
            return False
        runtime.pause_event.clear()
        runtime.run.status = RunStatus.PAUSED
        await self._persist(runtime)
        await self._emit(runtime)
        return True

    async def resume(self, run_id: str) -> bool:
        runtime = self._runtimes.get(run_id)
        if not runtime or runtime.run.status.terminal:
            return False
        runtime.pause_event.set()
        runtime.run.status = RunStatus.RUNNING
        await self._persist(runtime)
        await self._emit(runtime)
        return True

    async def skip_current(self, run_id: str) -> bool:
        runtime = self._runtimes.get(run_id)
        if not runtime or runtime.run.status.terminal:
            return False
        if runtime.run.workflow in {"batch", "dw"}:
            items = self.parallel_download_items(runtime)
            selected_id = runtime.selected_download_message_id
            available_ids = {item["message"].message_id for item in items}
            current_id = runtime.current_message.message_id if runtime.current_message else None
            current_status = (runtime.item_status or "").casefold()
            current_is_active = bool(
                current_id is not None
                and current_status.startswith(("fetch", "transf", "download", "upload"))
            )
            target_id = (
                current_id if current_is_active else
                selected_id if selected_id in available_ids else current_id
            )
            if target_id is not None:
                current_id = runtime.current_message.message_id if runtime.current_message else None
                if target_id != current_id:
                    if not runtime.download_pipeline or not await runtime.download_pipeline.skip_message(target_id):
                        return False
                runtime.skip_message_ids.add(target_id)
                if runtime.active_operation_message_id == target_id:
                    runtime.skip_event.set()
                runtime.item_status = f"skipping message {target_id}"
                await self._emit(runtime)
                return True
        runtime.skip_event.set()
        runtime.item_status = "skipping current item"
        await self._emit(runtime)
        return True

    async def skip_large_file_message(
        self, run_id: str, message_id: int, user_id: int, chat_id: int
    ) -> bool:
        runtime = self._runtimes.get(run_id)
        if (
            not runtime
            or runtime.user_id != user_id
            or (runtime.run.report_chat_id or runtime.user_id) != chat_id
            or runtime.run.workflow != "batch"
            or not runtime.config.prompt_large_files
        ):
            return False
        event = runtime.large_file_events.get(message_id)
        if not event or event.is_set():
            return False
        runtime.skip_message_ids.add(message_id)
        event.set()
        runtime.item_status = f"skipping large file message {message_id}"
        await self._emit(runtime)
        return True

    async def continue_large_file_message(
        self, run_id: str, message_id: int, user_id: int, chat_id: int
    ) -> bool:
        runtime = self._runtimes.get(run_id)
        if (
            not runtime
            or runtime.user_id != user_id
            or (runtime.run.report_chat_id or runtime.user_id) != chat_id
            or runtime.run.workflow != "batch"
            or not runtime.config.prompt_large_files
        ):
            return False
        event = runtime.large_file_events.get(message_id)
        if not event or event.is_set():
            return False
        event.set()
        runtime.item_status = f"continuing large file message {message_id}"
        await self._emit(runtime)
        return True

    async def skip_large_file_by_source(
        self, source_chat_id: int, message_id: int, user_id: int, report_chat_id: int
    ) -> bool:
        for runtime in tuple(self._runtimes.values()):
            if (
                runtime.user_id == user_id
                and (runtime.run.report_chat_id or runtime.user_id) == report_chat_id
                and runtime.config.source.chat_id == source_chat_id
                and runtime.run.workflow == "batch"
                and runtime.config.prompt_large_files
            ):
                if await self.skip_large_file_message(
                    runtime.run.run_id, message_id, user_id, report_chat_id
                ):
                    return True
        return False

    def parallel_download_items(self, runtime: TaskRuntime) -> list[dict[str, Any]]:
        """Return the bounded lookahead plus the item currently being delivered."""
        pipeline = runtime.download_pipeline
        items: list[dict[str, Any]] = []
        if pipeline:
            for entry in pipeline.items():
                items.append({
                    "message": entry.message,
                    "status": entry.status,
                    "current": entry.current,
                    "total": entry.total or entry.message.file_size,
                    "error": entry.error,
                })
        current = runtime.current_message
        current_status = (runtime.item_status or "").casefold()
        active_current = bool(
            current and current.has_media and any(
                current_status.startswith(prefix)
                for prefix in ("fetch", "transf", "download", "upload")
            )
        )
        if active_current and all(
            item["message"].message_id != current.message_id for item in items
        ):
            uploading = current_status.startswith("upload")
            items.append({
                "message": current,
                "status": "uploading" if uploading else "downloading",
                "current": runtime.upload_current if uploading else runtime.download_current,
                "total": runtime.upload_total if uploading else (runtime.download_total or current.file_size),
                "error": None,
            })
        items.sort(key=lambda item: item["message"].message_id)
        available_ids = {item["message"].message_id for item in items}
        if runtime.selected_download_message_id not in available_ids:
            current_item = next(
                (item for item in items if item["message"].message_id == (current.message_id if current else None)),
                None,
            )
            preferred = next(
                (item for item in items if item["status"] in {"downloading", "uploading"}),
                None,
            )
            selected = current_item if current_item and current_status.startswith("upload") else preferred
            selected = selected or next((item for item in items if item["status"] == "downloading"), None)
            selected = selected or (items[0] if items else None)
            runtime.selected_download_message_id = (
                selected["message"].message_id if selected else None
            )
        return items

    async def select_parallel_download(self, run_id: str, direction: int) -> bool:
        runtime = self._runtimes.get(run_id)
        if not runtime or runtime.run.status.terminal or direction not in {-1, 1}:
            return False
        items = self.parallel_download_items(runtime)
        if not items:
            return False
        ids = [item["message"].message_id for item in items]
        try:
            index = ids.index(runtime.selected_download_message_id)
        except ValueError:
            index = -1 if direction > 0 else 0
        runtime.selected_download_message_id = ids[(index + direction) % len(ids)]
        if self.progress:
            await self.progress.refresh(self.snapshot(runtime))
        else:
            await self._emit(runtime)
        return True

    async def stop(self, run_id: str) -> bool:
        runtime = self._runtimes.get(run_id)
        if not runtime or runtime.run.status.terminal:
            return False
        runtime.run.status = RunStatus.CANCELLED
        runtime.run.error = "Stopped by user"
        runtime.run.finished_at = utcnow()
        runtime.stop_event.set()
        runtime.pause_event.set()
        runtime.item_status = "stopping"
        await self._persist(runtime)
        await self._emit(runtime)
        return True

    async def pause_all(self, user_id: int) -> int:
        changed = 0
        for runtime in self._active_for_user(user_id):
            if await self.pause(runtime.run.run_id):
                changed += 1
        return changed

    async def resume_all(self, user_id: int) -> int:
        changed = 0
        for runtime in self._active_for_user(user_id):
            if await self.resume(runtime.run.run_id):
                changed += 1
        return changed

    def active_for_user(self, user_id: int) -> list[TaskRuntime]:
        return self._active_for_user(user_id)

    def _active_for_user(self, user_id: int) -> list[TaskRuntime]:
        return [
            runtime
            for runtime in self._runtimes.values()
            if runtime.user_id == user_id and not runtime.run.status.terminal
        ]

    def get_runtime(self, run_id: str) -> TaskRuntime | None:
        return self._runtimes.get(run_id)

    def snapshot(self, runtime: TaskRuntime) -> TaskSnapshot:
        now = time.monotonic()
        download_elapsed = runtime.download_elapsed_seconds + (
            max(0.0, now - runtime.download_started_monotonic)
            if runtime.download_started_monotonic else 0.0
        )
        upload_elapsed = runtime.upload_elapsed_seconds + (
            max(0.0, now - runtime.upload_started_monotonic)
            if runtime.upload_started_monotonic else 0.0
        )
        download_speed = runtime.download_speed_bps
        if runtime.download_sample_at and now - runtime.download_sample_at > 5.0:
            download_speed = (
                runtime.download_current / download_elapsed
                if runtime.download_total and runtime.download_current >= runtime.download_total and download_elapsed > 0
                else 0.0
            )
        upload_speed = runtime.upload_speed_bps
        if runtime.upload_sample_at and now - runtime.upload_sample_at > 5.0:
            upload_speed = (
                runtime.upload_current / upload_elapsed
                if runtime.upload_total and runtime.upload_current >= runtime.upload_total and upload_elapsed > 0
                else 0.0
            )
        snapshot = snapshot_from_run(
            runtime.run,
            task_number=runtime.task_number,
            current_link=runtime.current_link,
            item_status=runtime.item_status,
            download=(runtime.download_current, runtime.download_total),
            upload=(runtime.upload_current, runtime.upload_total),
            paused=not runtime.pause_event.is_set(),
            active_mode=runtime.active_mode,
            elapsed=time.monotonic() - runtime.started_monotonic,
            stage_progress=runtime.stage_progress,
            delay_progress=runtime.delay_progress,
            delay_total=runtime.delay_total,
            download_speed_bps=download_speed,
            upload_speed_bps=upload_speed,
            download_elapsed_seconds=download_elapsed,
            upload_elapsed_seconds=upload_elapsed,
        )

        if runtime.current_message:
            snapshot.current_file_name = runtime.current_message.file_name or ""
            snapshot.current_kind = runtime.current_message.kind.value
        return snapshot

    async def _finish(
        self, runtime: TaskRuntime, status: RunStatus, error: str | None
    ) -> None:
        run = runtime.run
        if run.status.terminal and run.status is not status:
            return
        run.status = status
        run.error = error
        run.finished_at = utcnow()
        run.current_window = None
        if not runtime.stop_event.is_set():
            runtime.pause_event.set()
        await self._persist(runtime)
        if runtime.persist:
            await self._emit(runtime)
            snapshot = self.snapshot(runtime)
            report = final_report(snapshot)
            try:
                sink = runtime.progress or self.progress
                await sink.final(snapshot, report)
            except Exception:
                log.exception("could not deliver final report", extra={"run_id": run.run_id})
        self._cleanup_temp(runtime)
        log.info(
            "transfer finished",
            extra={"run_id": run.run_id, "status": status.value},
        )
        counters = run.counters_with_defaults()
        duration = max(0.0, time.monotonic() - runtime.started_monotonic)
        log.info(
            "Worker stopped: task=TASK %s (%s) mode=download total=%s success=%s skipped=%s failed=%s cancelled=%s duration=%.1fs",
            runtime.task_number,
            run.run_id,
            runtime.worker_total,
            counters.get("completed", 0),
            counters.get("skipped", 0),
            counters.get("failed", 0),
            status in {RunStatus.CANCELLED, RunStatus.INTERRUPTED},
            duration,
            extra={"run_id": run.run_id, "user_id": runtime.user_id},
        )
        if len(self._runtimes) > 200:
            for run_id, candidate in list(self._runtimes.items()):
                if candidate.run.status.terminal:
                    self._runtimes.pop(run_id, None)

    async def _mark_interrupted(self, runtime: TaskRuntime, reason: str) -> None:
        if runtime.run.status.terminal:
            return
        runtime.run.status = (
            RunStatus.RUNNING if runtime.pause_event.is_set() else RunStatus.PAUSED
        )
        runtime.run.error = reason
        await self._persist(runtime)
        self._cleanup_temp(runtime)

    async def _persist(self, runtime: TaskRuntime) -> None:
        if not runtime.persist:
            return
        runtime.run.updated_at = utcnow()
        await self.repos.runs.save(runtime.run)

    async def _emit(self, runtime: TaskRuntime) -> None:
        sink = runtime.progress or self.progress
        if not sink:
            return
        try:
            await sink.update(self.snapshot(runtime))
        except Exception:
            log.debug("progress update failed", exc_info=True)

    async def _notice(
        self,
        runtime: TaskRuntime | None,
        user_id: int,
        chat_id: int,
        text: str,
    ) -> None:
        sink = (runtime.progress if runtime else None) or self.progress
        if not sink:
            return
        try:
            await sink.notice(user_id, chat_id, text)
        except Exception:
            log.debug("notice delivery failed", exc_info=True)

    def _windows(self, start_id: int, end_id: int, size: int) -> list[tuple[int, int]]:
        windows: list[tuple[int, int]] = []
        current = start_id
        while current <= end_id:
            window_end = min(current + size - 1, end_id)
            windows.append((current, window_end))
            current = window_end + 1
        return windows

    def _user_semaphore(self, user_id: int) -> asyncio.Semaphore:
        semaphore = self._user_sems.get(user_id)
        if semaphore is None:
            semaphore = asyncio.Semaphore(max(1, self.settings.max_concurrent_tasks))
            self._user_sems[user_id] = semaphore
        return semaphore

    def _next_task_number(self, user_id: int) -> int:
        number = self._task_counter.get(user_id, 0) + 1
        self._task_counter[user_id] = number
        return number

    def _decrement_task_number(self, user_id: int) -> None:
        self._task_counter[user_id] = max(0, self._task_counter.get(user_id, 1) - 1)

    def _cleanup_temp(self, runtime: TaskRuntime) -> None:
        if not runtime.temp_dir:
            return
        try:
            for name in os.listdir(runtime.temp_dir):
                self._remove_quietly(os.path.join(runtime.temp_dir, name))
            os.rmdir(runtime.temp_dir)
        except OSError:
            pass

    def _remove_quietly(self, path: str) -> None:
        try:
            if path and os.path.exists(path):
                os.remove(path)
        except OSError:
            pass

    async def shutdown(self) -> None:
        self._shutting_down = True
        for runtime in list(self._runtimes.values()):
            if runtime.run.status.terminal:
                continue
            runtime.stop_event.set()
            runtime.pause_event.set()
            if runtime.task and not runtime.task.done():
                runtime.task.cancel()
        tasks = [
            runtime.task
            for runtime in self._runtimes.values()
            if runtime.task and not runtime.task.done()
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
