from __future__ import annotations

import os
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class InstanceLockError(RuntimeError):
    pass


class InstanceLock:
    def __init__(self, path: str):
        self.path = Path(path)
        self._file = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        handle = os.fdopen(descriptor, "r+b")
        try:
            if os.name == "nt":
                # msvcrt locks a byte range starting at the current position.
                # Keep byte zero present so the lock works on a fresh file.
                handle.seek(0, os.SEEK_END)
                if handle.tell() == 0:
                    handle.write(b"\0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise InstanceLockError(
                f"Another bot process holds the instance lock at {self.path}. "
                "Stop the other process before starting a second one."
            ) from exc
        handle.seek(0)
        # Preserve the locked byte on Windows while leaving a readable PID.
        handle.write(str(os.getpid()).encode("ascii").ljust(32, b" "))
        handle.flush()
        self._file = handle

    def release(self) -> None:
        if not self._file:
            return
        try:
            if os.name == "nt":
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        finally:
            self._file.close()
            self._file = None
