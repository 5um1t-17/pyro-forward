from __future__ import annotations

import asyncio
import logging
from typing import Any

from aiohttp import web

from tgtransfer.config import Settings
from tgtransfer.utils import utcnow

log = logging.getLogger("tgtransfer.health")


class HealthState:
    def __init__(self, settings: Settings, sender: Any, engine: Any):
        self.settings = settings
        self.sender = sender
        self.engine = engine
        self.started_at = utcnow()
        self.mongo_ok = False

    def snapshot(self) -> dict[str, Any]:
        runtimes = [runtime for runtime in getattr(self.engine, "_runtimes", {}).values()]
        active = len([runtime for runtime in runtimes if not runtime.run.status.terminal])
        return {
            "status": "ok" if self.mongo_ok else "degraded",
            "version": self.settings.version,
            "uptime_seconds": int((utcnow() - self.started_at).total_seconds()),
            "mongo": self.mongo_ok,
            "bot_floodwait": self.sender.busy,
            "active_tasks": active,
        }


class HealthServer:
    def __init__(self, settings: Settings, state: HealthState):
        self.settings = settings
        self.state = state
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    async def start(self) -> None:
        app = web.Application()
        app.router.add_get("/", self._root)
        app.router.add_get("/health", self._health)
        app.router.add_get("/healthz", self._health)
        app.router.add_get("/ready", self._health)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        self._site = web.TCPSite(
            self._runner, self.settings.health_host, self.settings.health_port
        )
        await self._site.start()
        log.info(
            "health endpoint listening",
            extra={
                "host": self.settings.health_host,
                "port": self.settings.health_port,
            },
        )

    async def _root(self, request: web.Request) -> web.Response:
        return web.json_response(self.state.snapshot())

    async def _health(self, request: web.Request) -> web.Response:
        snapshot = self.state.snapshot()
        code = 200 if snapshot["mongo"] else 503
        return web.json_response(snapshot, status=code)

    async def stop(self) -> None:
        if self._site:
            await self._site.stop()
        if self._runner:
            await self._runner.cleanup()
        self._site = None
        self._runner = None

    async def wait_closed(self) -> None:
        await asyncio.sleep(0)
