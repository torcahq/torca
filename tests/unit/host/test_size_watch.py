"""SizeWatch: the workspace size limit's watcher thread."""

from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path

import pytest

from torca.host.size_watch import SizeWatch, folder_size

pytestmark = pytest.mark.timeout(30)


def _wait(cond: object, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():  # type: ignore[operator]
            return True
        time.sleep(0.01)
    return False


def test_exceeded_sets_flag(tmp_path: Path) -> None:
    (tmp_path / "small").write_bytes(b"x" * 100)
    with SizeWatch(tmp_path, 1000, interval_s=0.01) as watch:
        time.sleep(0.05)
        assert not watch.exceeded
        sub = tmp_path / "cache" / "deep"
        sub.mkdir(parents=True)
        (sub / "big").write_bytes(b"x" * 2000)
        assert _wait(lambda: watch.exceeded)
        # It stops measuring once over the limit.
        assert _wait(lambda: not watch.alive)


def test_walk_stops_early(tmp_path: Path) -> None:
    for i in range(20):
        (tmp_path / f"f{i}").write_bytes(b"x" * 100)
    assert folder_size(tmp_path) == 2000
    assert 500 < folder_size(tmp_path, stop_over=500) < 2000


@pytest.mark.skipif(sys.platform == "win32", reason="symlinks")
def test_no_symlink_follow(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "huge").write_bytes(b"x" * 10_000)
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "own").write_bytes(b"x" * 10)
    os.symlink(outside, ws / "dir-link")
    os.symlink(outside / "huge", ws / "file-link")

    assert folder_size(ws) < 1000
    with SizeWatch(ws, 1000, interval_s=0.01) as watch:
        time.sleep(0.1)
        assert not watch.exceeded


def test_stops_cleanly(tmp_path: Path) -> None:
    calls = threading.Event()

    def measure(_path: Path, _limit: int) -> int:
        calls.set()
        return 0

    watch = SizeWatch(tmp_path, 1000, interval_s=3600, measure=measure).start()
    assert calls.wait(5)
    assert watch.alive
    started = time.monotonic()
    watch.stop()
    assert not watch.alive
    assert time.monotonic() - started < 2  # the interval wait is interrupted
    assert not watch.exceeded


def test_failed_measure_keeps_watching(tmp_path: Path) -> None:
    results: list[int | Exception] = [OSError("gone"), 5000]

    def measure(_path: Path, _limit: int) -> int:
        item = results.pop(0) if results else 5000
        if isinstance(item, Exception):
            raise item
        return item

    with SizeWatch(tmp_path, 1000, interval_s=0.01, measure=measure) as watch:
        assert _wait(lambda: watch.exceeded)
