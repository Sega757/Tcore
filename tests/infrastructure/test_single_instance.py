"""Risk covered: duplicate processes sharing one DB double network activity."""
import os

import pytest

from tcore.infrastructure.single_instance import AnotherInstanceRunningError, SingleInstanceLock


def test_second_instance_refused_with_holder_pid(tmp_path):
    db = str(tmp_path / "tcore.sqlite")
    first = SingleInstanceLock(db)
    first.acquire()
    try:
        second = SingleInstanceLock(db)
        with pytest.raises(AnotherInstanceRunningError) as error:
            second.acquire()
        assert error.value.holder_pid == str(os.getpid())
        assert db + ".lock" in str(error.value)
    finally:
        first.release()


def test_release_allows_reacquire(tmp_path):
    db = str(tmp_path / "tcore.sqlite")
    lock = SingleInstanceLock(db)
    lock.acquire()
    lock.release()
    lock.acquire()
    lock.release()


def test_context_manager_releases_on_exception(tmp_path):
    db = str(tmp_path / "tcore.sqlite")
    with pytest.raises(RuntimeError):
        with SingleInstanceLock(db):
            raise RuntimeError("boom")
    with SingleInstanceLock(db):
        pass


def test_lock_creates_missing_parent_and_uses_private_mode(tmp_path):
    db = str(tmp_path / "new" / "nested" / "tcore.sqlite")
    with SingleInstanceLock(db) as lock:
        assert os.stat(lock.lock_path).st_mode & 0o777 == 0o600


def test_existing_lock_file_permissions_are_restricted(tmp_path):
    db = str(tmp_path / "tcore.sqlite")
    lock_path = db + ".lock"
    with open(lock_path, "w", encoding="ascii") as handle:
        handle.write("stale\n")
    os.chmod(lock_path, 0o644)
    with SingleInstanceLock(db):
        assert os.stat(lock_path).st_mode & 0o777 == 0o600
