"""Clean-up stage 3: job folders are archived before they are deleted (SPEC §11.6, §11.7)."""

import json
import os
import tarfile
from datetime import UTC, datetime
from pathlib import Path

from torca.config.schema import HostConfig
from torca.host import janitor

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC).timestamp()
DAY = 86400.0


def make_job(jobs: Path, name: str, *, age_days: float) -> Path:
    root = jobs / name
    (root / "logs").mkdir(parents=True)
    (root / "logs" / "agent.log").write_text("agent log\n")
    (root / "out").mkdir()
    (root / "out" / "result.json").write_text('{"ok": true}\n')
    (root / "repo").mkdir()
    (root / "repo" / "big.bin").write_bytes(b"x" * 1000)
    stamp = datetime.fromtimestamp(NOW - age_days * DAY, tz=UTC).isoformat()
    meta = {"job_key": name, "phase": "reported", "updated_at": stamp}
    (root / "meta.json").write_text(json.dumps(meta))
    return root


def host(tmp_path: Path, **janitor_cfg: object) -> HostConfig:
    return HostConfig.model_validate({"name": "host-a", "janitor": janitor_cfg})


def run(scratch: Path, state: Path, cfg: HostConfig) -> list[Path]:
    return janitor.maybe_run(
        scratch,
        state,
        NOW,
        keep_days=14,
        interval_s=3600,
        active_keys=list,
        archive=janitor.archive_settings(cfg, state),
    )


def test_archive_roundtrip_and_delete(tmp_path: Path) -> None:
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    job = make_job(scratch / "jobs", "t-1-r1", age_days=15)

    assert run(scratch, state, host(tmp_path)) == [job]

    assert not job.exists()
    archive = state / "archive" / "host-a" / "2026-12" / "t-1-r1.tar.gz"
    with tarfile.open(archive, "r:gz") as tar:
        names = sorted(tar.getnames())
        log = tar.extractfile("t-1-r1/logs/agent.log")
        assert log is not None
        assert log.read() == b"agent log\n"
        meta = tar.extractfile("t-1-r1/meta.json")
        assert meta is not None
        assert json.loads(meta.read())["job_key"] == "t-1-r1"
    assert names == [
        "t-1-r1/logs",
        "t-1-r1/logs/agent.log",
        "t-1-r1/meta.json",
        "t-1-r1/out",
        "t-1-r1/out/result.json",
    ]
    # No temporary file is left behind.
    assert [p.name for p in archive.parent.iterdir()] == ["t-1-r1.tar.gz"]


def test_archive_never_replaced(tmp_path: Path) -> None:
    job = make_job(tmp_path / "jobs", "t-1-r1", age_days=15)
    archive = janitor.Archive(dir=tmp_path / "archive", host="host-a", keep_days=30)
    first = janitor.archive_job(job, archive, NOW)
    second = janitor.archive_job(job, archive, NOW)
    assert first.name == "t-1-r1.tar.gz"
    assert second.name == "t-1-r1.2.tar.gz"


def test_archive_failure_keeps_folder(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    job = make_job(scratch / "jobs", "t-1-r1", age_days=15)
    blocked = tmp_path / "archive"
    blocked.write_text("a file, not a folder")
    archive = janitor.Archive(dir=blocked, host="host-a", keep_days=30)

    assert janitor.run_cleanup([job], dry_run=False, archive=archive, now=NOW) == []
    assert (job / "logs" / "agent.log").exists()


def test_archive_retention(tmp_path: Path) -> None:
    state = tmp_path / "state"
    cfg = host(tmp_path, archive_keep_days=30, archive_dir=str(tmp_path / "keep"))
    settings = janitor.archive_settings(cfg, state)
    assert settings is not None
    assert settings.dir == tmp_path / "keep"
    old_month = tmp_path / "keep" / "host-a" / "2026-10"
    old_month.mkdir(parents=True)
    old = old_month / "t-old.tar.gz"
    old.write_bytes(b"")
    os.utime(old, (NOW - 31 * DAY, NOW - 31 * DAY))
    recent_month = tmp_path / "keep" / "host-a" / "2026-11"
    recent_month.mkdir(parents=True)
    recent = recent_month / "t-new.tar.gz"
    recent.write_bytes(b"")
    os.utime(recent, (NOW - 29 * DAY, NOW - 29 * DAY))

    run(tmp_path / "scratch", state, cfg)

    assert not old.exists()
    assert not old_month.exists()
    assert recent.exists()


def test_archive_off(tmp_path: Path) -> None:
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    job = make_job(scratch / "jobs", "t-1-r1", age_days=15)
    cfg = host(tmp_path, archive=False)
    assert janitor.archive_settings(cfg, state) is None

    assert run(scratch, state, cfg) == [job]
    assert not job.exists()
    assert not (state / "archive").exists()


def test_failed_delete_is_not_archived_again(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    job = make_job(scratch / "jobs", "t-1-r1", age_days=15)
    archive = janitor.Archive(dir=tmp_path / "archive", host="host-a", keep_days=30)
    # An earlier pass archived the folder, then could not delete it.
    first = janitor.archive_job(job, archive, NOW)

    assert janitor.run_cleanup([job], dry_run=False, archive=archive, now=NOW + 3600) == [job]

    assert not job.exists()
    assert [p.name for p in first.parent.iterdir()] == ["t-1-r1.tar.gz"]
    assert janitor.find_archive(job, archive) == first
    assert janitor.find_archive(scratch / "jobs" / "t-1", archive) is None


def test_eviction_deletes_when_the_archive_fails(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    job = make_job(scratch / "jobs", "t-1-r1", age_days=1)
    blocked = tmp_path / "archive"
    blocked.write_text("a file, not a folder: the archive cannot be written")
    archive = janitor.Archive(dir=blocked, host="host-a", keep_days=30)

    def free_bytes(_: Path) -> int:
        return (100 if not job.exists() else 1) * 1024**3

    evicted = janitor.evict(
        scratch, 10, active_keys=[], free_bytes=free_bytes, archive=archive, now=NOW
    )

    assert evicted == [job]
    assert not job.exists()


def add_console(root: Path) -> Path:
    console = root / "logs" / "console.log"
    console.write_text("console text\n")
    return console


def test_archive_leaves_out_console_log(tmp_path: Path) -> None:
    job = make_job(tmp_path / "jobs", "t-1-r1", age_days=15)
    add_console(job)
    archive = janitor.Archive(dir=tmp_path / "archive", host="host-a", keep_days=30)
    with tarfile.open(janitor.archive_job(job, archive, NOW), "r:gz") as tar:
        names = sorted(tar.getnames())
    assert "t-1-r1/logs/agent.log" in names
    assert not any("console" in n for n in names)


def test_console_purge_cutoff(tmp_path: Path) -> None:
    scratch, state = tmp_path / "scratch", tmp_path / "state"
    old = make_job(scratch / "jobs", "old", age_days=7.5)
    new = make_job(scratch / "jobs", "new", age_days=6.5)
    running = make_job(scratch / "jobs", "running", age_days=9)
    meta = json.loads((running / "meta.json").read_text())
    meta["phase"] = "running"
    (running / "meta.json").write_text(json.dumps(meta))
    consoles = {job: add_console(job) for job in (old, new, running)}

    deleted = janitor.maybe_run(
        scratch,
        state,
        NOW,
        keep_days=14,
        console_keep_days=7,
        interval_s=3600,
        active_keys=list,
    )

    assert deleted == []  # no folder is old enough
    assert not consoles[old].exists()
    assert consoles[new].exists()
    assert consoles[running].exists()
    assert (old / "logs" / "agent.log").exists()
    assert (old / "out" / "result.json").exists()


def test_console_purge_dry_run_and_default(tmp_path: Path) -> None:
    job = make_job(tmp_path / "scratch" / "jobs", "old", age_days=8)
    console = add_console(job)
    planned = janitor.purge_console(tmp_path / "scratch", NOW, 7, [], dry_run=True)
    assert planned == [console]
    assert console.exists()
    assert HostConfig.model_validate({"name": "h"}).janitor.console_keep_days == 7
