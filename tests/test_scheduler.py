from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from tgtransfer.scheduler.service import SchedulerService
from tgtransfer.crypto import SessionCipher
from tgtransfer.transfer.models import RunStatus, ScheduleSpec
from tests.conftest import FakeGateway, FakeProvider, make_config


async def add_account(repos, user_id: int) -> None:
    cipher = SessionCipher(SessionCipher.generate_key())
    await repos.accounts.add(
        user_id,
        "+15551234567",
        cipher.encrypt("fake-session"),
        "test-account",
        telegram_user_id=555,
        username="tester",
    )


@pytest.mark.asyncio
async def test_scheduler_claims_due_job_once(settings, repos):
    gateway = FakeGateway([])
    from tgtransfer.transfer.engine import TransferEngine

    engine = TransferEngine(settings, repos, FakeProvider(gateway), None)
    scheduler = SchedulerService(settings, repos, engine)
    config = make_config(count=1)
    config.schedule = ScheduleSpec(kind="daily", timezone="UTC", time_utc="03:00")
    await add_account(repos, 1)
    config.account_id = (await repos.accounts.list(1))[0]["account_id"]
    job_id = await repos.jobs.save(
        1, config, next_run_at=datetime.now(timezone.utc) - timedelta(minutes=1)
    )
    started = await scheduler.tick()
    assert started
    started_again = await scheduler.tick()
    assert started_again == []
    job = await repos.jobs.get(1, job_id)
    assert job["last_run_id"]
    for runtime in engine.active_for_user(1):
        runtime.stop_event.set()
    await engine.shutdown()
    await scheduler.shutdown()


@pytest.mark.asyncio
async def test_scheduler_defers_active_floodwait(settings, repos):
    gateway = FakeGateway([])
    from tgtransfer.transfer.engine import TransferEngine

    engine = TransferEngine(settings, repos, FakeProvider(gateway), None)
    scheduler = SchedulerService(settings, repos, engine)
    config = make_config(count=1)
    config.schedule = ScheduleSpec(kind="daily", timezone="UTC", time_utc="03:00")
    await add_account(repos, 1)
    account_id = (await repos.accounts.list(1))[0]["account_id"]
    config.account_id = account_id
    job_id = await repos.jobs.save(
        1, config, next_run_at=datetime.now(timezone.utc) - timedelta(minutes=1)
    )
    await repos.floodwaits.set("user", account_id, 120, "test")
    started = await scheduler.tick()
    assert started == []
    job = await repos.jobs.get(1, job_id)
    assert "FloodWait" in job["last_status"]
    assert job["next_run_at"] is not None
    await scheduler.shutdown()


@pytest.mark.asyncio
async def test_scheduler_disables_revoked_user(settings, repos):
    gateway = FakeGateway([])
    from tgtransfer.transfer.engine import TransferEngine

    engine = TransferEngine(settings, repos, FakeProvider(gateway), None)
    scheduler = SchedulerService(settings, repos, engine)
    config = make_config(count=1)
    config.schedule = ScheduleSpec(kind="daily", timezone="UTC", time_utc="03:00")
    job_id = await repos.jobs.save(
        2, config, next_run_at=datetime.now(timezone.utc) - timedelta(minutes=1)
    )
    started = await scheduler.tick()
    assert started == []
    job = await repos.jobs.get(2, job_id)
    assert job["enabled"] is False
    await scheduler.shutdown()

@pytest.mark.asyncio
async def test_one_time_launch_failure_retries_then_disables_after_success(settings, repos, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from tgtransfer.scheduler import service

    now = datetime.now(timezone.utc)
    monkeypatch.setattr(service, 'utcnow', lambda: now)
    config = make_config(count=1)
    config.schedule = ScheduleSpec(kind='once', run_at=now - timedelta(seconds=10))
    await add_account(repos, 1)
    config.account_id = (await repos.accounts.list(1))[0]['account_id']
    job_id = await repos.jobs.save(1, config, next_run_at=now - timedelta(seconds=1))
    engine = SimpleNamespace(start=AsyncMock(side_effect=[RuntimeError('temporary failure'), 'retry-run']))
    scheduler = SchedulerService(settings, repos, engine)
    assert await scheduler.tick() == []
    failed = await repos.jobs.get(1, job_id)
    assert failed['enabled'] is True
    assert failed['next_run_at'] is not None
    assert engine.start.await_count == 1
    now += timedelta(seconds=10)
    assert await scheduler.tick() == ['retry-run']
    completed = await repos.jobs.get(1, job_id)
    assert completed['enabled'] is False
    assert completed['next_run_at'] is None
    assert await scheduler.tick() == []
