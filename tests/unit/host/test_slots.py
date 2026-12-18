"""SLOTS-AUTO: how many jobs fit on this machine (:mod:`torca.host.slots`)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from torca.config.schema import HostConfig
from torca.host import slots_io
from torca.host.load import LoadReading
from torca.host.slots import (
    DEFAULT_JOB_BYTES,
    ENV_VAR,
    GIB,
    RECENT_S,
    RISE_HOLD_S,
    TORCA_PROCESS_BYTES,
    Inputs,
    Running,
    Settings,
    Slots,
    Steady,
    fit,
    new_job_bytes,
)
from torca.host.spread import Peer, Waiting, choose
from torca.host.usage import UsageRecord, UsageStore, write_now
from torca.host.watchkeeper import slots_env

GB = GIB
NEW = TORCA_PROCESS_BYTES  # what a new job brings on top of its expected peak


def peaks(**projects: float | None) -> dict[str, int | None]:
    return {p: None if gb is None else int(gb * GB) for p, gb in projects.items()}


@pytest.mark.parametrize(
    ("name", "inputs", "limit", "expected"),
    [
        # 40 GB machine, nothing running, 3 GB jobs: (40 - 4) / (3 GB + torca process) = 10.
        ("40 GB, 3 GB jobs", Inputs(40 * GB, 40 * GB, 16, peaks=peaks(a=3)), 20, 10),
        # Other programs use 10 GB of the 40: 26 / 3.3 = 7.
        ("40 GB, 10 GB in use", Inputs(40 * GB, 30 * GB, 16, peaks=peaks(a=3)), 20, 7),
        # 125 GB, 24 CPUs, 2 GB jobs: memory gives 51, the CPUs 24.
        ("125 GB, 24 CPUs", Inputs(125 * GB, 120 * GB, 24, peaks=peaks(a=2)), 40, 24),
        # The same machine with limit 16: never above limit.
        ("125 GB, limit 16", Inputs(125 * GB, 120 * GB, 24, peaks=peaks(a=2)), 16, 16),
        # One job needs more than the machine has: still one.
        ("job larger than machine", Inputs(16 * GB, 15 * GB, 8, peaks=peaks(a=40)), 8, 1),
        # No history: the default (4 GB) per job: 60 / 4.3 = 13.
        ("no history", Inputs(64 * GB, 64 * GB, 32, peaks={}), 20, 13),
        # Too few jobs recorded counts as no history.
        ("too little history", Inputs(64 * GB, 64 * GB, 32, peaks=peaks(a=None)), 20, 13),
        # Mixed projects: a 2 GB job of a runs (using 1 GB now) and a 6 GB job of b (5 GB now).
        # Reserve 1 + 1 = 2 GB; a new job counts with the largest, 6.3 GB: (50-4-2)/6.3 = 6 new.
        (
            "mixed projects",
            Inputs(
                64 * GB,
                50 * GB,
                32,
                running=[Running("a", 1 * GB), Running("b", 5 * GB)],
                peaks=peaks(a=2, b=6),
            ),
            20,
            8,
        ),
        # Memory cannot even hold min_free_ram_gb: one.
        ("no memory left", Inputs(8 * GB, 2 * GB, 8, peaks=peaks(a=1)), 8, 1),
    ],
)
def test_fit_table(name: str, inputs: Inputs, limit: int, expected: int) -> None:
    assert fit(inputs, limit=limit, min_free_bytes=4 * GB) == expected, name


def test_new_job_size_is_the_largest_known_project() -> None:
    assert new_job_bytes({}) == DEFAULT_JOB_BYTES + NEW
    assert new_job_bytes(peaks(a=2, b=6)) == 6 * GB + NEW
    # A running project without history counts with the default.
    assert new_job_bytes(peaks(a=2), ["new"]) == DEFAULT_JOB_BYTES + NEW


def test_reserve_is_neither_forgotten_nor_counted_twice() -> None:
    """Twelve jobs use 2 GB now and should peak at 5 GB: each still needs 3 GB."""
    total = 128 * GB
    available = total - 12 * 2 * GB  # what the twelve use now is already gone
    running = [Running("a", 2 * GB) for _ in range(12)]
    inputs = Inputs(total, available, 64, running=running, peaks=peaks(a=5))
    # Free for jobs: 104 - 4 min_free - 12 * 3 reserve = 64 GB; a new job needs 5.3 GB: 12 more.
    assert fit(inputs, limit=100, min_free_bytes=4 * GB) == 12 + 12
    # Forgetting the reserve would give 12 + 18; counting present use twice 12 + 7.
    # Unknown present use reserves the whole peak, so it errs towards fewer jobs.
    unknown = Inputs(total, available, 64, running=[Running("a")] * 12, peaks=peaks(a=5))
    assert fit(unknown, limit=100, min_free_bytes=4 * GB) == 12 + 7
    # A job above its expected peak reserves nothing (and gives nothing back).
    over = Inputs(
        total, total - 12 * 9 * GB, 64, running=[Running("a", 9 * GB)] * 12, peaks=peaks(a=5)
    )
    assert fit(over, limit=100, min_free_bytes=4 * GB) == 12 + 3  # (20 - 4) / 5.3


def test_starting_runs_reserve_a_new_job() -> None:
    inputs = Inputs(40 * GB, 40 * GB, 16, peaks=peaks(a=3), starting=3)
    assert fit(inputs, limit=20, min_free_bytes=4 * GB) == 10


def test_number_may_fall_below_the_running_jobs() -> None:
    running = [Running("a", 1 * GB)] * 6
    inputs = Inputs(40 * GB, 6 * GB, 4, running=running, peaks=peaks(a=3))
    assert fit(inputs, limit=8, min_free_bytes=4 * GB) == 4  # the CPUs; 6 jobs still run


def test_steady_falls_at_once_and_rises_after_the_hold() -> None:
    s = Steady(hold_s=100)
    assert s.update(5, 0) == 5
    assert s.update(3, 1) == 3  # falls at once
    assert s.update(6, 2) == 3
    assert s.update(4, 50) == 3
    assert s.update(7, 101) == 3  # held 99 s only
    assert s.update(7, 102) == 4  # the lowest number seen while it held
    assert s.update(8, 103) == 4
    assert s.update(4, 104) == 4  # back to equal: the pending rise is forgotten
    assert s.update(8, 150) == 4
    assert s.update(8, 249) == 4
    assert s.update(8, 250) == 8


def test_slots_never_flap_by_one_at_each_poll() -> None:
    raw = iter([6, 7, 6, 7, 6, 7, 6, 7, 6, 7])
    s = Steady()
    assert {s.update(next(raw), t * 10.0) for t in range(10)} == {6}


def test_unreadable_inputs_give_limit_at_once() -> None:
    fail = True

    def read(_held: int) -> Inputs:
        if fail:
            raise OSError("no memory")
        return Inputs(40 * GB, 40 * GB, 16, peaks=peaks(a=3))

    slots = Slots(12, 4, read)
    assert slots.update(0) == 12
    assert slots.error == "no memory"
    fail = False
    assert slots.update(1) == 10
    assert slots.error is None
    fail = True
    assert slots.update(2) == 12


def test_settings_come_from_the_environment(tmp_path: Path) -> None:
    host = HostConfig.model_validate({"name": "h", "limit": 6})
    assert host.slots == "auto"
    env = slots_env(host, tmp_path / "scratch", tmp_path / "state")
    s = Settings.from_env(env)
    assert s == Settings(6, 4.0, str(tmp_path / "scratch"), str(tmp_path / "state"))
    fixed = HostConfig.model_validate({"name": "h", "limit": 6, "slots": "fixed"})
    assert slots_env(fixed, tmp_path, tmp_path) == {}
    assert Settings.from_env({}) is None
    with pytest.raises(ValueError, match="bad TORCA_SLOTS"):
        Settings.from_env({ENV_VAR: json.dumps({**json.loads(env[ENV_VAR]), "limit": 0})})
    with pytest.raises(ValueError, match="slots"):
        HostConfig.model_validate({"name": "h", "slots": "sometimes"})


# ---------------------------------------------------------------------------- reading the inputs


def _job(scratch: Path, name: str, project: str, phase: str = "agent_running") -> Path:
    root = scratch / "jobs" / name
    root.mkdir(parents=True)
    meta = {"phase": phase, "spec": {"project": project}}
    (root / "meta.json").write_text(json.dumps(meta))
    return root


def test_read_inputs_from_the_machine(tmp_path: Path) -> None:
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    store = UsageStore(state)
    for gb in (2, 3, 5):
        store.add("a", UsageRecord(gb * GB, 1.0, 1.0, 0.0))
    store.add("b", UsageRecord(9 * GB, 1.0, 1.0, 0.0))
    write_now(_job(scratch, "j1", "a"), 1 * GB)
    _job(scratch, "j2", "b")
    _job(scratch, "j3", "a", phase="reported")
    (scratch / "jobs" / "broken").mkdir()
    settings = Settings(8, 4, str(scratch), str(state))
    reading = LoadReading(mem_free_gb=30.0, mem_total_gb=40.0)
    got = slots_io.read_inputs(settings, reading, held=3, cpus=8)
    assert got.total_bytes == 40 * GB
    assert got.available_bytes == 30 * GB
    assert got.peaks == {"a": 5 * GB, "b": None}
    assert sorted(got.running, key=lambda r: r.project or "") == [
        Running("a", 1 * GB),
        Running("b", None),
    ]
    assert got.starting == 1
    with pytest.raises(ValueError, match="memory unknown"):
        slots_io.read_inputs(settings, LoadReading())
    with pytest.raises(ValueError, match="available memory"):
        fit(Inputs(8 * GB, 9 * GB, 4), limit=4, min_free_bytes=0)


def test_old_heavy_project_does_not_lower_the_slots(tmp_path: Path) -> None:
    # The 40 GB / 24 thread worker with limit 10. A heavy project peaked at 12 GB long ago; the
    # project that runs now peaks at 3 GB. Idle, the worker must offer all 10 slots, not 2.
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    now = 1_800_000_000.0
    store = UsageStore(state)
    for _ in range(3):
        store.add("heavy", UsageRecord(12 * GB, 1.0, 1.0, now - RECENT_S - 3600))
        store.add("light", UsageRecord(3 * GB, 1.0, 1.0, now - 3600))
    settings = Settings(10, 2, str(scratch), str(state))
    reading = LoadReading(mem_free_gb=38.0, mem_total_gb=40.0)
    got = slots_io.read_inputs(settings, reading, cpus=24, now=now)
    assert got.peaks == {"light": 3 * GB}
    assert fit(got, limit=10, min_free_bytes=2 * GB) == 10
    # While a job of the old project runs, its peak counts again (for its reserve and new jobs).
    _job(scratch, "j1", "heavy")
    got = slots_io.read_inputs(settings, reading, cpus=24, now=now)
    assert got.peaks == {"heavy": 12 * GB, "light": 3 * GB}
    assert fit(got, limit=10, min_free_bytes=2 * GB) == 2


def test_present_use_goes_stale(tmp_path: Path) -> None:
    from torca.host.usage import NOW_MAX_AGE_S, read_now

    write_now(tmp_path, 123)
    assert read_now(tmp_path) == 123
    old = os.stat(tmp_path / "mem_now").st_mtime - NOW_MAX_AGE_S - 1
    os.utime(tmp_path / "mem_now", (old, old))
    assert read_now(tmp_path) is None
    assert read_now(tmp_path / "missing") is None


def test_make_slots_with_unknown_memory_gives_limit(tmp_path: Path) -> None:
    settings = Settings(5, 4, str(tmp_path), str(tmp_path))
    assert slots_io.make_slots(settings, LoadReading).update(0) == 5


# ------------------------------------------------------------------------------- even sharing


def test_even_sharing_with_workers_of_different_effective_size() -> None:
    """host-b reports 2 effective slots (of a larger limit), this worker has 6: once host-b is
    full, the runs it would have had come here."""
    other = Peer("host-b", 2, frozenset({"general"}), frozenset({"fake"}))
    waiting = [Waiting(f"r{i}", "general@fake") for i in range(8)]
    taken = choose(waiting, load=0, limit=6, others=[other], loads={}, take=None)
    # Alternating while host-b has room (r1, r3 for it), then everything here up to 6.
    assert taken == ["r0", "r2", "r4", "r5", "r6", "r7"]
    # And the other way round: this worker's effective number of 2 binds.
    big = Peer("host-b", 6, frozenset({"general"}), frozenset({"fake"}))
    assert choose(waiting, load=0, limit=2, others=[big], loads={}) == ["r0", "r2"]


def test_rise_hold_is_a_few_report_intervals() -> None:
    assert RISE_HOLD_S >= 60


def test_meter_reports_each_sample_and_survives_a_failing_callback() -> None:
    from torca.host.usage import UsageMeter

    seen: list[int] = []
    meter = UsageMeter(1, sampler=lambda _root: (7 * GB, {}), on_sample=seen.append)
    meter.sample_once()
    assert seen == [7 * GB]

    def boom(_mem: int) -> None:
        raise OSError("job folder gone")

    meter = UsageMeter(1, sampler=lambda _root: (1, {}), on_sample=boom)
    meter.sample_once()
    assert meter.peak_bytes == 1
