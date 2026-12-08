from __future__ import annotations

import asyncio
import logging

from pyrogram.session import Session

log = logging.getLogger("tgtransfer.telegram.session_recovery")


def install_serialized_session_restarts() -> None:
    """Coalesce simultaneous Pyrogram reconnects for the same MTProto session.

    Pyrogram can schedule more than one ``Session.restart`` when several RPCs
    notice a dropped socket at once. Concurrent stop/start cycles can replace
    ``self.connection`` while the previous recv task is still reading it,
    leaving an unusable session (and, on newer asyncio, a concurrent-reader
    RuntimeError).
    """
    if getattr(Session, "_tgtransfer_restart_guard_installed", False):
        return

    original_restart = Session.restart

    async def serialized_restart(self: Session) -> None:
        requested_epoch = getattr(self, "_tgtransfer_restart_epoch", 0)
        lock = getattr(self, "_tgtransfer_restart_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._tgtransfer_restart_lock = lock

        async with lock:
            # Another restart completed while this caller waited. Keep the
            # recovered connection instead of restarting it a second time.
            current_epoch = getattr(self, "_tgtransfer_restart_epoch", 0)
            if requested_epoch != current_epoch and self.is_started.is_set():
                log.debug("Coalesced duplicate Telegram session restart: dc=%s", self.dc_id)
                return
            await original_restart(self)
            self._tgtransfer_restart_epoch = current_epoch + 1

    Session.restart = serialized_restart
    Session._tgtransfer_restart_guard_installed = True
