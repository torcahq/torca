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
    new_job,
    new_job_bytes,
)
from torca.host.spread import Peer, Waiting, choose
from torca.host.usage import KEEP, UsageRecord, UsageStore, write_now
from torca.host.watchkeeper import slots_env

GB = GIB
NEW = TORCA_PROCESS_BYTES  # what a new job brings on top of its expected peak


def peaks(**projects: float | None) -> dict[str, int | None]:
    return {p: None if gb is None else int(gb * GB) for p, gb in projects.items()}


# In the comments: T = TORCA_PROCESS_BYTES = 0.29 GB; a new job counts with typical + T and its
# burst is peak - typical; min_free_ram_gb is 4 GB throughout; "spare" = available - 4 - what
# running jobs still take.
@pytest.mark.parametrize(
    ("name", "inputs", "limit", "expected"),
    [
        # 40 GB idle, jobs typically 1 GB and peaking at 3: new job 1.29 GB, burst 2 GB.
        # (36 - 2 bursts 4) / 1.29 = 24.7: 24.
        (
            "40 GB, typical 1, peak 3",
            Inputs(40 * GB, 40 * GB, 32, peaks=peaks(a=3), typicals=peaks(a=1)),
            30,
            24,
        ),
        # Other programs use 10 GB of the 40: (26 - 4) / 1.29 = 17.0: 17.
        (
            "40 GB, 10 GB in use",
            Inputs(40 * GB, 30 * GB, 32, peaks=peaks(a=3), typicals=peaks(a=1)),
            30,
            17,
        ),
        # 125 GB, 24 CPUs, 1/2 GB jobs: memory gives (116 - 2) / 1.29 = 88, the CPUs 24.
        (
            "125 GB, 24 CPUs",
            Inputs(125 * GB, 120 * GB, 24, peaks=peaks(a=2), typicals=peaks(a=1)),
            40,
            24,
        ),
        # The same machine with limit 16: never above limit.
        (
            "125 GB, limit 16",
            Inputs(125 * GB, 120 * GB, 24, peaks=peaks(a=2), typicals=peaks(a=1)),
            16,
            16,
        ),
        # One job needs more than the machine has: still one.
        ("job larger than machine", Inputs(16 * GB, 15 * GB, 8, peaks=peaks(a=40)), 8, 1),
        # Only two bursts at once: typical 1, peak 5, spare 12. 3 jobs: 3 * 1.29 + 2 * 4 = 11.9
        # fits, 4: 13.2 does not. (Each at its peak, as before SLOTS-TYPICAL: 12 / 5.29 = 2.)
        (
            "two bursts at once",
            Inputs(16 * GB, 16 * GB, 8, peaks=peaks(a=5), typicals=peaks(a=1)),
            8,
            3,
        ),
        # One job alone has room for its whole peak: 9.29 GB in a spare of 9.5.
        (
            "one job, its whole peak",
            Inputs(16 * GB, int(13.5 * GB), 8, peaks=peaks(a=9), typicals=peaks(a=1)),
            8,
            1,
        ),
        # No history: the whole default peak (4 GB) per job, no burst, as before SLOTS-TYPICAL:
        # 60 / 4.29 = 13.
        ("no history", Inputs(64 * GB, 64 * GB, 32, peaks={}), 30, 13),
        # Too few jobs recorded counts as no history.
        ("too little history", Inputs(64 * GB, 64 * GB, 32, peaks=peaks(a=None)), 30, 13),
        # Mixed projects: a job of a (typical 1, peak 2) uses 1.5 GB now, one of b (typical 3,
        # peak 6) 2 GB. a is above its typical: takes nothing more, burst 0.5. b takes 3 - 2 = 1
        # GB more, burst 3. A new job counts as b, the heaviest: 3.29, burst 3.
        # Spare 50 - 4 - 1 = 45; (45 - 3 - 3) / 3.29 = 11.9: 11 new, 13 in all.
        (
            "mixed projects",
            Inputs(
                64 * GB,
                50 * GB,
                32,
                running=[Running("a", int(1.5 * GB)), Running("b", 2 * GB)],
                peaks=peaks(a=2, b=6),
                typicals=peaks(a=1, b=3),
            ),
            20,
            13,
        ),
        # A running job with unknown present use takes its whole peak (6) and has no burst:
        # spare 50 - 4 - 6 = 40; (40 - 3 - 3) / 3.29 = 10.3: 10 new, 11 in all.
        (
            "unknown present use",
            Inputs(
                64 * GB, 50 * GB, 32, running=[Running("b")], peaks=peaks(b=6), typicals=peaks(b=3)
            ),
            20,
            11,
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
    # Typical: the largest too, half the peak where unknown, never above the peak. Without any
    # history the whole default: no burst.
    assert new_job({}, {}) == (DEFAULT_JOB_BYTES + NEW, DEFAULT_JOB_BYTES + NEW)
    assert new_job({}, {}, ["new"]) == (DEFAULT_JOB_BYTES + NEW, DEFAULT_JOB_BYTES + NEW)
    assert new_job(peaks(a=2, b=6), peaks(a=1.5)) == (3 * GB + NEW, 6 * GB + NEW)
    assert new_job(peaks(a=2), peaks(a=9)) == (2 * GB + NEW, 2 * GB + NEW)


def test_memory_in_use_is_neither_forgotten_nor_counted_twice() -> None:
    """Twelve jobs (typical 2 GB, peak 5) on 128 GB; spare = available - 4 - what they still take,
    a new job 2.29 GB with a 3 GB burst."""
    total = 128 * GB

    def count(now_gb: float | None) -> int:
        running = [Running("a", None if now_gb is None else int(now_gb * GB))] * 12
        used = 12 * (5 if now_gb is None else now_gb) * GB  # their present use is gone already
        inputs = Inputs(
            total, int(total - used), 64, running=running, peaks=peaks(a=5), typicals=peaks(a=2)
        )
        return fit(inputs, limit=100, min_free_bytes=4 * GB)

    # At their typical: spare 128 - 24 - 4 = 100; (100 - 6) / 2.29 = 40.99: 40 new.
    assert count(2) == 12 + 40
    # Below it (1 GB now): available is 12 GB higher but each still takes 1 GB: the same.
    assert count(1) == 12 + 40
    # Above it (4 GB now): counted with 4, burst 1 each. 128 - 48 - 4 = 76; (76 - 6) / 2.29 = 30.
    assert count(4) == 12 + 30
    # Unknown present use (say they are at 5 now): each takes its whole peak again, 5 GB: the
    # 60 GB are counted twice. 128 - 60 - 4 - 60 = 4: no new job fits (2.29 + 3).
    assert count(None) == 12


def _store_with(state: Path, project: str, typical_gb: float, peak_gb: float, at: float) -> None:
    store = UsageStore(state)
    for _ in range(KEEP):
        store.add(project, UsageRecord(int(peak_gb * GB), 1.0, 1.0, at, int(typical_gb * GB)))


def test_starting_runs_count_as_new_jobs_so_both_users_agree(tmp_path: Path) -> None:
    """Runs handed to Prefect between two polls have no job folder yet. The worker child passes
    them as ``held`` (``starting``); the Watchkeeper does not know them and counts them among the
    new jobs. Both get the same number, and the child takes no run beyond it."""
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    _store_with(state, "web", 2.9, 7.4, 1_800_000_000.0)
    settings = Settings(16, 6, str(scratch), str(state))
    reading = LoadReading(mem_free_gb=35.5, mem_total_gb=40.0)

    def number(held: int) -> int:
        inputs = slots_io.read_inputs(settings, reading, held=held, cpus=24, now=1_800_000_000.0)
        return fit(inputs, limit=16, min_free_bytes=6 * GB)

    idle = number(0)
    assert idle == 6
    for held in range(1, 20):
        child = number(held)
        # Never more free slots than the Watchkeeper sees, so starts between polls cannot pass.
        assert max(0, child - held) == max(0, idle - held)
        assert child == max(idle, min(held, 16))  # held beyond it: none free, none stopped

    # And through Slots, as both build it (make_slots): the same number.
    def read(held: int) -> Inputs:
        return slots_io.read_inputs(settings, reading, held, 24, 1_800_000_000.0)

    wk, child_slots = Slots(16, 6, read), Slots(16, 6, read)
    assert wk.update(0.0) == child_slots.update(0.0, held=4) == idle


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
    assert slots.update(1) == 12  # (36 - 2 * 1.5) / 1.79 = 18, so the limit
    slots = Slots(20, 34, read)
    assert slots.update(0) == 1  # one job: room for its whole peak (3.29 GB) is missing, still 1
    slots = Slots(12, 4, read)
    fail = True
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
