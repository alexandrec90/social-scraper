import os
import time
from pathlib import Path

import pytest

from social_scraper.archive.lock import (
    LOCK_SUFFIX,
    RELEASE_RETRY_DELAYS_S,
    STALE_S,
    LockTimeout,
    file_lock,
)


def test_the_lock_exists_only_while_held(tmp_path):
    path = tmp_path / "sub" / f"cat.json{LOCK_SUFFIX}"
    with file_lock(path):
        assert path.is_file()
        assert path.read_text().strip() == str(os.getpid())
    assert not path.exists()


def test_a_held_lock_is_waited_for(tmp_path):
    path = tmp_path / "x.lock"
    path.write_text("other writer")
    sleeps = []

    def other_writer_finishes(seconds):
        sleeps.append(seconds)
        path.unlink()

    with file_lock(path, sleep=other_writer_finishes):
        assert path.read_text().strip() == str(os.getpid())
    assert len(sleeps) == 1


def test_a_dead_writers_lock_is_broken(tmp_path):
    path = tmp_path / "x.lock"
    path.write_text("crashed writer")
    old = time.time() - STALE_S - 60
    os.utime(path, (old, old))

    def never(seconds):
        raise AssertionError("a stale lock must not be waited on")

    with file_lock(path, sleep=never):
        assert path.read_text().strip() == str(os.getpid())


def test_a_long_wait_times_out_and_leaves_the_holders_lock(tmp_path):
    path = tmp_path / "x.lock"
    path.write_text("busy writer")
    clock = iter([0.0, 5.0, 11.0])
    with pytest.raises(LockTimeout, match="held by another writer"):
        with file_lock(path, timeout_s=10, sleep=lambda s: None, monotonic=lambda: next(clock)):
            pass
    assert path.read_text() == "busy writer"
    assert issubclass(LockTimeout, OSError)  # an export fails the dataset and retries


def test_the_lock_is_released_when_the_block_raises(tmp_path):
    path = tmp_path / "x.lock"
    with pytest.raises(RuntimeError):
        with file_lock(path):
            raise RuntimeError("write failed")
    assert not path.exists()


def _refuse_unlink(monkeypatch, times):
    """`Path.unlink` refused `times` times, as Windows does while another process reads it."""
    real = Path.unlink
    refusals = []

    def unlink(self, missing_ok=False):
        if len(refusals) < times:
            refusals.append(self)
            raise PermissionError(13, "being used by another process", str(self))
        real(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", unlink)
    return refusals


def test_a_release_refused_as_in_use_is_retried(tmp_path, monkeypatch):
    path = tmp_path / "x.lock"
    refusals = _refuse_unlink(monkeypatch, times=2)
    sleeps = []
    with file_lock(path, sleep=sleeps.append):
        pass
    assert not path.exists()
    assert len(refusals) == 2
    assert sleeps == list(RELEASE_RETRY_DELAYS_S[:2])


def test_a_release_refused_to_the_end_keeps_the_finished_write(tmp_path, monkeypatch, caplog):
    path = tmp_path / "x.lock"
    _refuse_unlink(monkeypatch, times=1000)
    with file_lock(path, sleep=lambda s: None):
        pass  # no raise: what the lock guarded is already written
    assert path.exists()
    assert "x.lock" in caplog.text


def test_a_release_refused_to_the_end_does_not_hide_the_blocks_error(tmp_path, monkeypatch):
    _refuse_unlink(monkeypatch, times=1000)
    with pytest.raises(RuntimeError, match="write failed"):
        with file_lock(tmp_path / "x.lock", sleep=lambda s: None):
            raise RuntimeError("write failed")


def test_a_stale_lock_in_use_is_waited_for_not_raised(tmp_path, monkeypatch):
    path = tmp_path / "x.lock"
    path.write_text("crashed writer")
    old = time.time() - STALE_S - 60
    os.utime(path, (old, old))
    _refuse_unlink(monkeypatch, times=1)
    sleeps = []
    with file_lock(path, sleep=sleeps.append):
        assert path.read_text().strip() == str(os.getpid())
    assert len(sleeps) == 1
