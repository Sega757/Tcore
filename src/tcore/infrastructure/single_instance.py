"""POSIX single-instance sidecar lock (TCORE-AUD-1.7).

This is an operational guard, not a replacement for SQLite transactions or
optimistic locking. The lock file is intentionally never unlinked: unlinking a
held lock can let another process create and lock a different inode.
"""
from __future__ import annotations

import fcntl
import os
from pathlib import Path
from types import TracebackType


class AnotherInstanceRunningError(RuntimeError):
    def __init__(self, lock_path: str, holder_pid: str | None) -> None:
        self.lock_path = lock_path
        self.holder_pid = holder_pid
        holder = f" (holder pid {holder_pid})" if holder_pid else ""
        super().__init__(f"another tcore instance already holds {lock_path}{holder}")


class SingleInstanceLock:
    def __init__(self, db_path: str) -> None:
        if not isinstance(db_path, str) or not db_path.strip():
            raise ValueError("db_path must be a non-empty string")
        self._lock_path = f"{db_path}.lock"
        self._fd: int | None = None

    @property
    def lock_path(self) -> str:
        return self._lock_path

    def acquire(self) -> None:
        if self._fd is not None:
            return
        path = Path(self._lock_path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        flags = os.O_CREAT | os.O_RDWR
        flags |= getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise AnotherInstanceRunningError(self._lock_path, self._read_holder()) from exc
            try:
                os.ftruncate(fd, 0)
                os.write(fd, f"{os.getpid()}\n".encode("ascii"))
                os.fsync(fd)
            except BaseException:
                fcntl.flock(fd, fcntl.LOCK_UN)
                raise
            self._fd = fd
            fd = -1
        finally:
            if fd >= 0:
                os.close(fd)

    def release(self) -> None:
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _read_holder(self) -> str | None:
        try:
            with open(self._lock_path, "r", encoding="ascii") as handle:
                return handle.read().strip() or None
        except (OSError, UnicodeError):
            return None

    def __enter__(self) -> "SingleInstanceLock":
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()
