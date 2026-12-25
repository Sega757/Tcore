"""Single-instance sidecar lock (TCORE-AUD-1.7).

This is an operational guard, not a replacement for SQLite transactions or
optimistic locking. The lock file is intentionally never unlinked: unlinking a
held lock can let another process create and lock a different inode.

Platform notes:
- POSIX uses flock(2); Windows uses msvcrt.locking on the first byte.
- The lock file is opened with os.open(O_CREAT|O_RDWR) BEFORE locking, mode
  0600: a refused second process never truncates or rewrites the holder's PID.
- In-memory databases (":memory:") are process-local by construction and
  skip the file lock entirely (used by tests).
"""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
from types import TracebackType
from typing import Any


def _optional_module(name: str) -> Any:
    """Import a stdlib module that exists only on some platforms (fcntl: POSIX, msvcrt: Windows).

    Typed as Any on purpose: typeshed ships platform-specific stubs, so attribute
    access on the "other" platform's module is invisible to static analysis.
    """
    return importlib.import_module(name) if importlib.util.find_spec(name) is not None else None


fcntl: Any = _optional_module("fcntl")
msvcrt: Any = _optional_module("msvcrt")

_LOCK_BYTES = 1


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
        self._db_path = db_path.strip()
        self._lock_path = f"{self._db_path}.lock"
        self._fd: int | None = None

    @property
    def lock_path(self) -> str:
        return self._lock_path

    @staticmethod
    def is_memory_db(db_path: str) -> bool:
        path = db_path.strip()
        return path == ":memory:" or path.startswith("file::memory:")

    def acquire(self) -> None:
        if self._fd is not None:
            return
        if self.is_memory_db(self._db_path):
            return  # process-local storage: no cross-instance risk, no lock file
        if fcntl is None and msvcrt is None:  # pragma: no cover - exotic platform
            raise RuntimeError("single-instance locking is unsupported on this platform")
        path = Path(self._lock_path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        flags = os.O_CREAT | os.O_RDWR
        flags |= getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            self._lock_fd(fd)
            try:
                # PID is written ONLY after the lock is held: a refused process must
                # leave the holder's PID intact for diagnostics (TCORE-AUD-1.7)
                os.ftruncate(fd, 0)
                os.write(fd, f"{os.getpid()}\n".encode("ascii"))
                os.fsync(fd)
            except BaseException:
                self._unlock_fd(fd)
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
            self._unlock_fd(fd)
        finally:
            os.close(fd)

    def _lock_fd(self, fd: int) -> None:
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise AnotherInstanceRunningError(self._lock_path, self._read_holder()) from exc
            return
        if msvcrt is None:  # pragma: no cover - exotic platform without either locking API
            raise RuntimeError("single-instance locking is unsupported on this platform")
        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, _LOCK_BYTES)
        except OSError as exc:
            raise AnotherInstanceRunningError(self._lock_path, self._read_holder()) from exc

    def _unlock_fd(self, fd: int) -> None:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return
        assert msvcrt is not None  # guarded in _lock_fd
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, _LOCK_BYTES)

    def _read_holder(self) -> str | None:
        try:
            with open(self._lock_path, encoding="ascii") as handle:
                return handle.read().strip() or None
        except (OSError, UnicodeError):
            return None

    def __enter__(self) -> SingleInstanceLock:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()
