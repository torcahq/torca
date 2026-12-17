"""The host janitor: which job folders go, and how often it looks."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca.host import janitor

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC).timestamp()
DAY = 86400.0


def make_job(
    jobs: Path, name: str, *, age_days: float, phase: str = "reported", outcome: str | None = None
) -> Path:
    root = jobs / name
    (root / "logs").mkdir(parents=True)
    (root / "logs" / "agent.log").write_text("x")
    stamp = datetime.fromtimestamp(NOW - age_days * DAY, tz=UTC).isoformat()
    meta = {"job_key": name, "phase": phase, "outcome": outcome, "updated_at": stamp}
    (root / "meta.json").write_text(json.dumps(meta))
    return root


def clean(scratch: Path, active: tuple[str, ...] = ()) -> list[Path]:
    return janitor.run_cleanup(janitor.plan_cleanup(scratch, NOW, 14, active), dry_run=False)


def test_old_finished_deleted(tmp_path: Path) -> None:
    reported = make_job(tmp_path / "jobs", "reported", age_days=15)
    finished = make_job(
        tmp_path / "jobs", "outcome", age_days=15, phase="publishing", outcome="success"
    )
    locked = reported / "out" / "locked"
    locked.mkdir(parents=True)
    (locked / "file").write_text("x")
    locked.chmod(0o500)

    assert sorted(clean(tmp_path)) == sorted([reported, finished])
    assert not reported.exists()
    assert not finished.exists()


def test_active_job_never_deleted(tmp_path: Path) -> None:
    running = make_job(tmp_path / "jobs", "running", age_days=100, phase="agent_running")
    listed = make_job(tmp_path / "jobs", "listed", age_days=100)

    assert clean(tmp_path, active=("listed",)) == []
    assert running.exists()
    assert listed.exists()


def test_recent_kept(tmp_path: Path) -> None:
    recent = make_job(tmp_path / "jobs", "recent", age_days=13)

    assert clean(tmp_path) == []
    assert recent.exists()


def test_outside_scratch_refused(tmp_path: Path) -> None:
    outside = make_job(tmp_path / "elsewhere", "old", age_days=100)
    scratch = tmp_path / "scratch"
    (scratch / "jobs").mkdir(parents=True)
    (scratch / "jobs" / "linked").symlink_to(outside)
    linked_jobs = tmp_path / "scratch-2"
    linked_jobs.mkdir()
    (linked_jobs / "jobs").symlink_to(outside.parent)

    assert clean(scratch) == []
    assert clean(linked_jobs) == []
    assert (outside / "logs" / "agent.log").exists()


def test_failed_delete_is_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    job = make_job(tmp_path / "jobs", "old", age_days=15)

    def fail(path: Path) -> None:
        raise OSError("busy")

    with monkeypatch.context() as patch:
        patch.setattr(janitor, "rmtree", fail)
        assert clean(tmp_path) == []
    assert clean(tmp_path) == [job]


def test_rate_limited(tmp_path: Path) -> None:
    scratch, state = tmp_path / "scratch", tmp_path / "state"

    def run(now: float) -> list[Path]:
        return janitor.maybe_run(
            scratch, state, now, keep_days=14, interval_s=3600, active_keys=lambda: []
        )

    first = make_job(scratch / "jobs", "first", age_days=15)
    assert run(NOW) == [first]
    second = make_job(scratch / "jobs", "second", age_days=15)
    assert run(NOW + 3599) == []
    assert second.exists()
    assert run(NOW + 3600) == [second]
