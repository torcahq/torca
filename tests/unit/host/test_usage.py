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
    TreeSampler,
    UsageMeter,
    UsageRecord,
    UsageStore,
    expected,
    expected_peak,
    expected_typical,
    project_repos,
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


def test_stop_takes_a_last_sample() -> None:
    peaks = iter([10, 50, 99])

    def sampler(_root: int) -> tuple[int, dict[int, float]]:
        return next(peaks), {}

    m = UsageMeter(1, interval_s=60, sampler=sampler)
    m.start()
    deadline = time.monotonic() + 5
    while m.samples < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert m.stop() == (50, 0.0)  # the first tick saw 10, the last sample 50
    assert m.samples == 2


def test_stop_does_not_wait_for_a_stuck_sample() -> None:
    def slow(_root: int) -> tuple[int, dict[int, float]]:
        time.sleep(5)
        return 1, {}

    m = UsageMeter(1, interval_s=60, sampler=slow, join_timeout_s=0.2)
    m.start()
    time.sleep(0.05)
    t0 = time.monotonic()
    assert m.stop() == (0, 0.0)
    assert time.monotonic() - t0 < 1.0


def test_tree_counts_root_descendants_not_siblings(tmp_path: Path) -> None:
    from torca.host.usage import tree_pids

    a = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    b = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert tree_pids(a.pid) == {a.pid}
        import os

        mine = tree_pids(os.getpid())
        assert {a.pid, b.pid} <= mine
        assert os.getpid() not in mine
    finally:
        for p in (a, b):
            p.kill()
            p.wait()


def test_exact_memory_is_read_only_when_the_tree_grew() -> None:
    rss = {1: 100 * MB, 2: 100 * MB}
    walked: list[int] = []

    def pss(pid: int) -> int | None:
        walked.append(pid)
        return rss[pid] * 3 // 4

    s = TreeSampler(
        read=lambda p: (rss[p], 1.0), read_pss=pss, pids=lambda root, groups: list(rss), linux=True
    )
    assert s(1) == (150 * MB, {1: 1.0, 2: 1.0})
    assert walked == [1, 2]
    for size in (100, 60, 105, 100):  # the same, smaller, a little more: no new walk
        rss[2] = size * MB
        assert s(1)[0] == (100 + size) * MB * 3 // 4
    assert walked == [1, 2]
    rss[2] = 300 * MB
    assert s(1)[0] == 300 * MB
    assert walked == [1, 2, 1, 2]


def test_exact_memory_is_read_again_after_a_while_if_the_peak_may_be_higher() -> None:
    now, rss, share = 0.0, 1000, 0.5
    walks = 0

    def pss(_pid: int) -> int | None:
        nonlocal walks
        walks += 1
        return int(rss * share)

    s = TreeSampler(
        read=lambda p: (rss, 0.0),
        read_pss=pss,
        pids=lambda root, groups: [1],
        linux=True,
        clock=lambda: now,
    )
    assert s(1)[0] == 500
    share = 0.9  # one big process took the place of many that shared their pages
    now = 119
    assert (s(1)[0], walks) == (500, 1)
    now = 120
    assert (s(1)[0], walks) == (900, 2)
    now, rss = 1000, 800  # cannot be above the highest value so far
    assert (s(1)[0], walks) == (720, 2)


def test_memory_without_pss_is_the_resident_set() -> None:
    s = TreeSampler(
        read=lambda p: (10 * MB, 0.5) if p == 1 else None,  # 2 has just gone
        read_pss=lambda p: None,
        pids=lambda root, groups: [1, 2],
        linux=True,
    )
    assert s(1) == (10 * MB, {1: 0.5})
    empty = TreeSampler(pids=lambda root, groups: [], linux=True)
    assert empty(1) == (0, {})


# ---------------------------------------------------------------------- average (SLOTS-TYPICAL)


def test_average_is_weighted_by_time() -> None:
    """Samples 10 s apart, then one 30 s later: the stretches count for their length."""
    times = iter([0.0, 10.0, 20.0, 50.0])
    mems = iter([100, 100, 300, 300])
    m = UsageMeter(1, sampler=lambda _root: (next(mems), {}), clock=lambda: next(times))
    assert m.avg_bytes is None
    m.sample_once()
    assert m.avg_bytes == 100  # one sample, no time yet
    for _ in range(3):
        m.sample_once()
    # 0-10 s: 100; 10-20 s: rising 100 -> 300, mean 200; 20-50 s: 300. (1000+2000+9000)/50.
    assert m.avg_bytes == 240
    assert m.peak_bytes == 300


def test_a_failed_sample_does_not_count_for_the_average() -> None:
    times = iter([0.0, 10.0, 20.0])
    mems = iter([100, None, 300])

    def sampler(_root: int) -> tuple[int, dict[int, float]]:
        mem = next(mems)
        if mem is None:
            raise OSError("gone")
        return mem, {}

    m = UsageMeter(1, sampler=sampler, clock=lambda: next(times))
    for _ in range(3):
        m.sample_once()
    assert m.avg_bytes == 200  # 0 and 20 s only (the clock is read after a sample succeeds)


def avg_rec(peak: int, avg: int | None) -> UsageRecord:
    return UsageRecord(peak, 1.0, 2.0, 0.0, avg)


def test_expected_typical() -> None:
    # Too few averages: half the expected peak; nothing without history (the whole default).
    assert expected_typical([]) is None
    assert expected_typical([avg_rec(10, 2)] * 2) is None
    assert expected_typical([avg_rec(10, None)] * 3) == 5
    assert expected_typical([avg_rec(10, 2), avg_rec(10, 2), avg_rec(10, None)]) == 5
    # Enough: the 80th percentile of the averages (nearest rank), even among old records.
    recs = [avg_rec(100, a) for a in range(1, 11)] + [avg_rec(100, None)] * 5
    assert expected_typical(recs) == 8
    # Never above the expected peak.
    assert expected_typical([avg_rec(10, 50)] * 3) == 10


def test_old_records_load_and_mix_with_new_ones(tmp_path: Path) -> None:
    """A usage.json from before SLOTS-TYPICAL (no ``avg_bytes``) loads; new records are added."""
    s = UsageStore(tmp_path)
    old = {"peak_bytes": 7, "cpu_seconds": 1.0, "duration_s": 2.0, "ended_at": 3.0}
    s.path.write_text(json.dumps({"web": [old, old], "api": [old]}))
    assert s.records("web") == [UsageRecord(7, 1.0, 2.0, 3.0)] * 2
    s.add("web", UsageRecord(9, 1.0, 2.0, 4.0, 5))
    assert [r.avg_bytes for r in s.records("web")] == [None, None, 5]
    assert len(s.records("api")) == 1
    raw = json.loads(s.path.read_text())
    assert "avg_bytes" not in raw["web"][0]  # an old record is written as it was
    assert raw["web"][2]["avg_bytes"] == 5
    # A bad average makes the record unreadable, as any bad field does.
    s.path.write_text(json.dumps({"web": [{**old, "avg_bytes": "x"}, old]}))
    assert s.records("web") == [UsageRecord(7, 1.0, 2.0, 3.0)]


def _old_valid(raw: dict[str, object]) -> UsageRecord:
    """What torca before SLOTS-TYPICAL read from one record (``_valid`` of 1.3-1.5)."""
    return UsageRecord(
        peak_bytes=int(raw["peak_bytes"]),  # type: ignore[call-overload]
        cpu_seconds=float(raw["cpu_seconds"]),  # type: ignore[arg-type]
        duration_s=float(raw["duration_s"]),  # type: ignore[arg-type]
        ended_at=float(raw["ended_at"]),  # type: ignore[arg-type]
    )


def test_an_older_torca_reads_the_new_file(tmp_path: Path) -> None:
    """Rollback: the new key is only added, so the old reader takes every record."""
    s = UsageStore(tmp_path)
    s.add("web", UsageRecord(9, 1.0, 2.0, 4.0, 5))
    s.add("web", UsageRecord(8, 1.0, 2.0, 5.0))
    raw = json.loads(s.path.read_text())
    assert [_old_valid(r).peak_bytes for r in raw["web"]] == [9, 8]


def _valid_1_5(raw: dict[str, object]) -> UsageRecord:
    """What torca before SLOTS-REPO-HISTORY read from one record (``_valid`` of 1.5.6): unknown
    keys are ignored."""
    return UsageRecord(
        peak_bytes=int(raw["peak_bytes"]),  # type: ignore[call-overload]
        cpu_seconds=float(raw["cpu_seconds"]),  # type: ignore[arg-type]
        duration_s=float(raw["duration_s"]),  # type: ignore[arg-type]
        ended_at=float(raw["ended_at"]),  # type: ignore[arg-type]
        avg_bytes=None if raw.get("avg_bytes") is None else int(raw["avg_bytes"]),  # type: ignore[call-overload]
    )


def test_repository_is_kept_and_old_and_new_files_read_both_ways(tmp_path: Path) -> None:
    """SLOTS-REPO-HISTORY: ``repo`` is only added. An old file loads (``None``), the new file
    loads with the rules of the older reader (it ignores the key), and both mix."""
    s = UsageStore(tmp_path)
    old = {"peak_bytes": 7, "cpu_seconds": 1.0, "duration_s": 2.0, "ended_at": 3.0, "avg_bytes": 4}
    s.path.write_text(json.dumps({"web": [old]}))
    assert s.records("web") == [UsageRecord(7, 1.0, 2.0, 3.0, 4)]
    s.record_job("web", peak_bytes=9, cpu_seconds=1.0, duration_s=2.0, repo="https://h/a/b.git/")
    s.add("web", UsageRecord(8, 1.0, 2.0, 5.0, None, "https://h/a/b"))
    assert [r.repo for r in s.records("web")] == [None, "https://h/a/b", "https://h/a/b"]
    raw = json.loads(s.path.read_text())
    assert "repo" not in raw["web"][0]  # an old record is written as it was
    assert raw["web"][1]["repo"] == "https://h/a/b"
    # Rollback: the reader of 1.5.6 (and the one before SLOTS-TYPICAL) takes every record.
    assert [_valid_1_5(r).peak_bytes for r in raw["web"]] == [7, 9, 8]
    assert [_old_valid(r).peak_bytes for r in raw["web"]] == [7, 9, 8]
    # A key of a later torca is ignored here too; a repository that is not a string is unknown.
    s.path.write_text(json.dumps({"web": [{**old, "later": [1], "repo": 5}]}))
    assert s.records("web") == [UsageRecord(7, 1.0, 2.0, 3.0, 4)]


def test_expected_uses_the_repository_when_own_records_are_too_few() -> None:
    def recs(n: int, peak: int, repo: str | None = None) -> list[UsageRecord]:
        return [UsageRecord(peak, 1.0, 1.0, 0.0, peak // 2, repo) for _ in range(n)]

    records = {"a": recs(5, 10, "r"), "b": recs(1, 2), "c": recs(3, 4), "d": recs(1, 2)}
    repos = project_repos(records, {"b": "r/", "d": None})
    assert repos == {"a": "r", "b": "r"}
    assert expected("a", records, repos) == (10, 5)  # enough of its own
    assert expected("b", records, repos) == (10, 5)  # a's records and its own
    assert expected("c", records, repos) == (4, 2)  # enough, repository unknown
    assert expected("d", records, repos) == (None, None)  # unknown repository: the default
    assert expected("e", records, {**repos, "e": "r"}) == (10, 5)  # no record at all


def test_the_job_records_its_average(tmp_path: Path) -> None:
    UsageStore(tmp_path).record_job("p", peak_bytes=9, cpu_seconds=1.0, duration_s=2.0, avg_bytes=4)
    assert UsageStore(tmp_path).records("p")[0].avg_bytes == 4


def test_a_thin_heavy_project_is_not_thinned_out_by_its_repository() -> None:
    light = [avg_rec(76, 30)] * 10
    repos = {"light": "r", "heavy": "r"}
    heavy = [avg_rec(105, 50), avg_rec(85, 40)]
    assert expected("heavy", {"light": light, "heavy": heavy}, repos) == (105, 50)
    # Without averages of its own: its real peak, and the repository's typical use.
    bare = [avg_rec(105, None)]
    assert expected("heavy", {"light": light, "heavy": bare}, repos) == (105, 30)
    # A light one still counts like its repository.
    small = [avg_rec(20, 10)]
    assert expected("heavy", {"light": light, "heavy": small}, repos) == (76, 30)
