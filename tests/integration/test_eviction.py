"""Clean-up stage 5: eviction under disk pressure (SPEC §11.7, M2 acceptance 9).

Free space is faked: each deleted job folder "frees" the bytes recorded for it.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca.host import janitor

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC).timestamp()
GB = 1024**3
TOTAL = 100 * GB


def make_job(jobs: Path, name: str, *, age_h: float, phase: str = "reported") -> Path:
    root = jobs / name
    (root / "logs").mkdir(parents=True)
    (root / "logs" / "agent.log").write_text("x")
    stamp = datetime.fromtimestamp(NOW - age_h * 3600, tz=UTC).isoformat()
    (root / "meta.json").write_text(
        json.dumps({"job_key": name, "phase": phase, "updated_at": stamp})
    )
    return root


class FakeDisk:
    """Free bytes on a pretend 100 GB disk: ``base`` plus the size of every deleted folder."""

    def __init__(self, base: int, sizes: dict[Path, int]) -> None:
        self.base = base
        self.sizes = sizes

    def __call__(self, path: Path) -> int:
        return self.base + sum(size for p, size in self.sizes.items() if not p.exists())


def test_eviction_at_95_percent(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    jobs = scratch / "jobs"
    oldest = make_job(jobs, "a-oldest", age_h=72)
    older = make_job(jobs, "b-older", age_h=48)
    newest = make_job(jobs, "c-newest", age_h=1)
    running = make_job(jobs, "d-running", age_h=200, phase="agent_running")
    listed = make_job(jobs, "e-listed", age_h=300)  # finished on disk, but still running
    mirror = scratch / "mirrors" / "app.git"
    mirror.mkdir(parents=True)
    disk = FakeDisk(
        5 * GB,  # 95 % used
        {oldest: 4 * GB, older: 4 * GB, newest: 4 * GB, running: 50 * GB, listed: 50 * GB},
    )
    archive = janitor.Archive(dir=tmp_path / "archive", host="host-a", keep_days=30)

    pressure = janitor.relieve(
        scratch,
        10.0,
        guard_ok=False,
        active_keys=lambda: ["e-listed"],
        free_bytes=disk,
        archive=archive,
        mirrors=[mirror],
        now=NOW,
    )

    # 5 + 4 + 4 = 13 GB > 11 GB (threshold + 10 %): the oldest two go, nothing more.
    assert not oldest.exists()
    assert not older.exists()
    assert newest.exists()
    assert running.exists()
    assert listed.exists()
    assert mirror.exists()
    assert disk(scratch) / GB > 10.0 * janitor.EVICT_MARGIN
    assert pressure  # still below 2 x the threshold
    month = tmp_path / "archive" / "host-a" / "2026-12"
    assert sorted(p.name for p in month.iterdir()) == ["a-oldest.tar.gz", "b-older.tar.gz"]

    # Enough free now: a second pass deletes nothing.
    assert janitor.evict(scratch, 10.0, active_keys=[], free_bytes=disk, now=NOW) == []


def test_eviction_falls_back_to_mirror(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    job = make_job(scratch / "jobs", "a-old", age_h=72)
    mirror = scratch / "mirrors" / "app.git"
    mirror.mkdir(parents=True)
    disk = FakeDisk(5 * GB, {job: 1 * GB, mirror: 20 * GB})

    deleted = janitor.evict(scratch, 10.0, active_keys=[], free_bytes=disk, mirrors=[mirror])

    assert deleted == [job, mirror]


def test_eviction_never_outside_scratch(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    jobs = scratch / "jobs"
    jobs.mkdir(parents=True)
    outside = tmp_path / "elsewhere"
    foreign = make_job(outside, "a-foreign", age_h=500)
    (jobs / "a-foreign").symlink_to(foreign, target_is_directory=True)
    outside_mirror = outside / "mirror.git"
    outside_mirror.mkdir()
    linked_mirror = scratch / "linked.git"
    linked_mirror.symlink_to(outside_mirror, target_is_directory=True)
    disk = FakeDisk(1 * GB, {foreign: 50 * GB, outside_mirror: 50 * GB})

    deleted = janitor.evict(
        scratch,
        10.0,
        active_keys=[],
        free_bytes=disk,
        mirrors=[outside_mirror, linked_mirror, scratch, jobs],
        now=NOW,
    )

    assert deleted == []
    assert (foreign / "meta.json").exists()
    assert outside_mirror.exists()
    assert jobs.exists()


def test_no_pressure_with_room(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    job = make_job(scratch / "jobs", "a-old", age_h=500)
    disk = FakeDisk(30 * GB, {})

    assert not janitor.relieve(
        scratch, 10.0, guard_ok=True, active_keys=list, free_bytes=disk, now=NOW
    )
    assert job.exists()
    assert janitor.relieve(scratch, 20.0, guard_ok=True, active_keys=list, free_bytes=disk)
    assert janitor.relieve(scratch, 1.0, guard_ok=False, active_keys=list, free_bytes=disk)
