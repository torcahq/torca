from __future__ import annotations

import contextlib
import json
import multiprocessing as mp
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from torca.host.usage import (
    KEEP,
    UsageMeter,
    UsageRecord,
    UsageStore,
    expected_peak,
)

MB = 1024 * 1024


def rec(peak: int, ended: float = 0.0) -> UsageRecord:
    return UsageRecord(peak, 1.0, 2.0, ended)


CHILD = textwrap.dedent(
    """
    import subprocess, sys, time
    def hold(n):
        b = bytearray(n * 1024 * 1024)
        for i in range(0, len(b), 4096):
            b[i] = 1
        return b
    kind = sys.argv[1]
    if kind == "grand":
        h = hold(60)
        print("grand", flush=True)
        time.sleep(30)
    else:
        a = hold(60)
        # grandchild that outlives this parent
        g = subprocess.Popen([sys.executable, sys.argv[0], "grand"], stdout=subprocess.PIPE)
        g.stdout.readline()  # the grandchild holds its memory now
        print("ready", flush=True)
        time.sleep(1)
    """
)


@pytest.mark.skipif(not Path("/proc/self/smaps_rollup").exists(), reason="Linux only")
def test_meter_measures_tree_with_orphaned_grandchild(tmp_path: Path) -> None:
    script = tmp_path / "child.py"
    script.write_text(CHILD)
    proc = subprocess.Popen(  # noqa: S603
        [sys.executable, str(script), "parent"], stdout=subprocess.PIPE, start_new_session=True
    )
    meter = UsageMeter(proc.pid, interval_s=0.1)
    meter.start()
    try:
        assert proc.stdout is not None
        assert proc.stdout.readline().strip() == b"ready"
        proc.wait()  # the parent is gone, the grandchild lives on
        time.sleep(1.0)
        peak, cpu = meter.stop()
    finally:
        import os
        import signal

        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
    # Parent and grandchild each hold 60 MB: together about 120 MB, one alone about 60.
    assert 100 * MB < peak < 220 * MB
    assert cpu > 0


def test_meter_survives_failing_sampler() -> None:
    calls = []

    def bad(_pgid: int):
        calls.append(1)
        raise RuntimeError("boom")

    m = UsageMeter(1, interval_s=0.01, sampler=bad)
    m.start()
    time.sleep(0.1)
    assert m.stop() == (0, 0.0)
    assert calls


def _writer(args: tuple[str, int]) -> None:
    d, i = args
    UsageStore(Path(d)).add("p", rec(i, i))


def test_parallel_writers_lose_nothing(tmp_path: Path) -> None:
    with mp.get_context("spawn").Pool(8) as pool:
        pool.map(_writer, [(str(tmp_path), i) for i in range(KEEP)])
    assert sorted(r.peak_bytes for r in UsageStore(tmp_path).records("p")) == list(range(KEEP))


def test_keeps_last_20(tmp_path: Path) -> None:
    s = UsageStore(tmp_path)
    for i in range(30):
        s.add("p", rec(i))
    s.add("q", rec(1))
    assert [r.peak_bytes for r in s.records("p")] == list(range(10, 30))
    assert len(s.records("q")) == 1


@pytest.mark.parametrize("junk", ["{not json", "[]", '{"p": 3}', '{"p": [{"peak_bytes": "x"}]}'])
def test_damaged_file_is_replaced(tmp_path: Path, junk: str) -> None:
    s = UsageStore(tmp_path)
    s.path.write_text(junk)
    assert s.records("p") == []
    s.add("p", rec(5))
    assert [r.peak_bytes for r in s.records("p")] == [5]
    assert isinstance(json.loads(s.path.read_text()), dict)


@pytest.mark.parametrize(("n", "want"), [(0, None), (2, None), (3, 3), (20, 16)])
def test_expected_peak(n: int, want: int | None) -> None:
    assert expected_peak([rec(i + 1) for i in range(n)]) == want
