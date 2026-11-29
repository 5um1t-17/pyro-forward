from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any

from pymongo.errors import AutoReconnect, ConnectionFailure, NetworkTimeout, ServerSelectionTimeoutError

from tgtransfer.config import Settings
from tgtransfer.db.repositories import Repositories
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import ScheduleSpec, TransferConfig
from tgtransfer.utils import utcnow

log = logging.getLogger("tgtransfer.scheduler")
_DATABASE_CONNECTION_ERRORS = (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    ServerSelectionTimeoutError,
)


class SchedulerService:
    def __init__(
        self,
        settings: Settings,
        repos: Repositories,
        engine: TransferEngine,
        *,
        sleep: Any = None,
    ):
        self.settings = settings
        self.repos = repos
        self.engine = engine
        self._sleep = sleep or asyncio.sleep
        self._task: asyncio.Task | None = None
        self._shutdown = False
        self._database_unavailable = False

    async def start(self) -> None:
        await self.sync_schedules()
        if not self._task or self._task.done():
            self._task = asyncio.create_task(self._loop())

    async def sync_schedules(self) -> None:
        now = utcnow()
        for doc in await self.repos.jobs.list_all_enabled():
            try:
                schedule = ScheduleSpec.from_dict((doc.get("config") or {}).get("schedule"))
                next_run = schedule.next_run_after(now) if schedule else None
            except (ValueError, TypeError, KeyError) as exc:
                await self.repos.jobs.set_enabled(doc["user_id"], doc["job_id"], False)
                log.warning("disabled malformed scheduled job %s: %s", doc["job_id"], exc)
                continue
            if not schedule:
                continue
            if doc.get("next_run_at") is None:
                if next_run is not None:
                    await self.repos.jobs.set_next_run(doc["job_id"], next_run)

    async def _loop(self) -> None:
        while not self._shutdown:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except _DATABASE_CONNECTION_ERRORS as exc:
                if not self._database_unavailable:
                    log.warning("scheduler paused while MongoDB reconnects: %s", type(exc).__name__)
                self._database_unavailable = True
            except Exception:
                log.exception("scheduler tick failed")
            else:
                if self._database_unavailable:
                    log.info("scheduler resumed after MongoDB reconnect")
                self._database_unavailable = False
            await self._sleep(self.settings.scheduler_interval)

    async def tick(self) -> list[str]:
        started: list[str] = []
        now = utcnow()
        while True:
            job = await self.repos.jobs.claim_due(now)
            if not job:
                break
            run_id = await self._launch(job, now)
            if run_id:
                started.append(run_id)
        return started

    async def _launch(self, job: dict[str, Any], now) -> str | None:
        job_id = job["job_id"]
        user_id = int(job["user_id"])
        config_raw = job.get("config") or {}
        try:
            schedule = ScheduleSpec.from_dict(config_raw.get("schedule"))
            if schedule:
                schedule.next_run_after(now)
            config = TransferConfig.from_dict(config_raw)
            config.force_download_upload()
            config.validate()
        except Exception as exc:
            await self.repos.jobs.mark_run(
                job_id, next_run_at=None, status=f"invalid config: {exc}", run_id=""
            )
            await self.repos.jobs.set_enabled(user_id, job_id, False)
            log.warning(
                "scheduled job disabled due to invalid config",
                extra={"job_id": job_id, "user_id": user_id},
            )
            return None
        if not await self.repos.users.is_authorized(user_id, self.settings.admin_ids):
            await self.repos.jobs.set_enabled(user_id, job_id, False)
            await self.repos.jobs.mark_run(
                job_id, next_run_at=None, status="revoked", run_id=""
            )
            log.info(
                "scheduled job disabled because user authorization was revoked",
                extra={"job_id": job_id, "user_id": user_id},
            )
            return None
        account = await self.repos.accounts.get(user_id, config.account_id)
        if not account:
            await self.repos.jobs.set_enabled(user_id, job_id, False)
            await self.repos.jobs.mark_run(
                job_id, next_run_at=None, status="account missing", run_id=""
            )
            return None
        remaining = await self.repos.floodwaits.remaining("user", config.account_id)
        bot_remaining = await self.repos.floodwaits.remaining("bot", "bot")
        remaining = max(remaining, bot_remaining)
        if remaining > 0:
            retry_at = now + timedelta(
                seconds=remaining + self.settings.floodwait_margin
            )
            await self.repos.jobs.set_next_run(job_id, retry_at)
            await self.repos.jobs.mark_run(
                job_id,
                next_run_at=retry_at,
                status=f"deferred: FloodWait {int(remaining)}s",
                run_id="",
            )
            log.info(
                "scheduled job deferred for FloodWait",
                extra={"job_id": job_id, "seconds": int(remaining)},
            )
            return None
        next_run = schedule.next_run_after(now) if schedule else None
        if schedule and schedule.kind == "once":
            next_run = None
        try:
            run_id = await self.engine.start(
                config,
                user_id,
                report_chat_id=user_id,
                job_id=job_id,
                scope=job_id,
            )
        except Exception as exc:
            retry_at = (
                now + timedelta(seconds=max(1.0, self.settings.scheduler_interval))
                if schedule and schedule.kind == "once"
                else schedule.next_run_after(now) if schedule else None
            )
            await self.repos.jobs.mark_run(
                job_id,
                next_run_at=retry_at,
                status=f"failed to start: {exc}",
                run_id="",
            )
            log.warning(
                "scheduled job failed to start",
                extra={"job_id": job_id, "reason": str(exc)},
            )
            return None
        await self.repos.jobs.mark_run(
            job_id, next_run_at=next_run, status="running", run_id=run_id
        )
        if schedule and schedule.kind == "once":
            await self.repos.jobs.set_enabled(user_id, job_id, False)
        log.info(
            "scheduled job launched",
            extra={"job_id": job_id, "run_id": run_id, "user_id": user_id},
        )
        return run_id

    async def schedule_job(
        self, user_id: int, config: TransferConfig, job_id: str | None = None
    ) -> str:
        if not config.schedule:
            raise ValueError("A schedule is required")
        config.validate()
        now = utcnow()
        next_run = config.schedule.next_run_after(now)
        if next_run is None:
            raise ValueError("The schedule has no upcoming run time")
        return await self.repos.jobs.save(
            user_id, config, job_id=job_id, next_run_at=next_run, enabled=True
        )

    async def disable_user_jobs(self, user_id: int, reason: str) -> int:
        count = await self.repos.jobs.disable_for_user(user_id, reason)
        for runtime in self.engine.active_for_user(user_id):
            await self.engine.stop(runtime.run.run_id)
        return count

    async def shutdown(self) -> None:
        self._shutdown = True
        if self._task and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
