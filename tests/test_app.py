from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from tgtransfer.app import Application


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['startup', 'cancelled', 'none'])
async def test_application_cleans_up_before_releasing_lock(settings, failure):
    app = Application(settings)
    order = []
    app._lock = Mock()
    app._lock.acquire.side_effect = lambda: order.append('acquire')
    app._lock.release.side_effect = lambda: order.append('release')
    app._start = AsyncMock(side_effect=RuntimeError('startup failed') if failure == 'startup' else None)
    app._wait_for_stop_signal = AsyncMock(side_effect=asyncio.CancelledError if failure == 'cancelled' else None)
    app._stop = AsyncMock(side_effect=lambda: order.append('cleanup'))
    if failure == 'startup':
        with pytest.raises(RuntimeError, match='startup failed'):
            await app.run()
    elif failure == 'cancelled':
        with pytest.raises(asyncio.CancelledError):
            await app.run()
    else:
        await app.run()
    assert order == ['acquire', 'cleanup', 'release']
    app._stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_application_releases_lock_when_cleanup_fails(settings):
    app = Application(settings)
    app._lock = Mock()
    app._start = AsyncMock()
    app._wait_for_stop_signal = AsyncMock()
    app._stop = AsyncMock(side_effect=RuntimeError('cleanup failed'))
    with pytest.raises(RuntimeError, match='cleanup failed'):
        await app.run()
    app._lock.release.assert_called_once()

@pytest.mark.asyncio
@pytest.mark.parametrize('failed_service', ['transfers', 'scheduler'])
async def test_startup_recovery_failure_does_not_skip_other_services(settings, failed_service):
    from types import SimpleNamespace
    app = Application(settings)
    app._engine = SimpleNamespace(recover=AsyncMock())
    app._scheduler = SimpleNamespace(start=AsyncMock())
    operations = {'transfers': app._engine.recover, 'scheduler': app._scheduler.start}
    operations[failed_service].side_effect = RuntimeError('recovery failed')
    await app._recover_services()
    for operation in operations.values():
        operation.assert_awaited_once()
    assert app._recovery_errors == [failed_service]


@pytest.mark.asyncio
async def test_shutdown_continues_after_one_service_fails(settings):
    from types import SimpleNamespace
    app = Application(settings)
    app._scheduler = SimpleNamespace(shutdown=AsyncMock(side_effect=RuntimeError('shutdown failed')))
    app._engine = SimpleNamespace(shutdown=AsyncMock())
    app._accounts = SimpleNamespace(stop=AsyncMock())
    app._db = SimpleNamespace(close=AsyncMock())
    await app._stop()
    app._engine.shutdown.assert_awaited_once()
    app._accounts.stop.assert_awaited_once()
    app._db.close.assert_awaited_once()
