"""``torca status`` against the Prefect double."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.hostreport import (
    DiskInfo,
    GuardStatus,
    HostReport,
    MemoryInfo,
    RunnerStatus,
    RunningJob,
    SlotInfo,
)
from torca.control import pauses
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import JobPhase
from torca.prefect_io import INTAKE_DEPLOYMENT, StateType
from torca.store import Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"
"""


@pytest.fixture
def fake(config_folder: Path, monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    (config_folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    prefect = FakePrefectIO(installation="inst01")
    prefect.add_deployment(INTAKE_DEPLOYMENT)
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    return prefect


def _run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def _report(host: str = "host-a", age_s: int = 5, **changes: object) -> HostReport:
    report = HostReport(
        host=host,
        ts=datetime.now(UTC) - timedelta(seconds=age_s),
        accepting=True,
        routes=["default"],
        slots=SlotInfo(limit=2, used=1),
        scratch=DiskInfo(path="/scratch", free_gb=120.5, total_gb=500),
        memory=MemoryInfo(free_gb=8, total_gb=32),
        runners={"claude": RunnerStatus(type="fake", available=True, authenticated=True)},
    )
    return report.model_copy(update=changes)


def _two_jobs(fake: FakePrefectIO, tmp_path: Path) -> tuple[str, str]:
    """Submit two tickets through intake; start the first on host-a."""
    store = Store(tmp_path / "torca.db")
    for title in ("First", "Second"):
        store.add_ticket(project="api", title=title, created_by="cli:octo-maintainer")
    fake.publish_host_report(_report())
    deps = IntakeDeps(
        config=load_config(), tracker=TicketsTracker(store=store), prefect=fake, store=store
    )
    first, second = (c.spec.job_key for c in intake_pass(deps).selected)
    run = fake.run_by_key(first)
    assert run is not None
    with fake.inside_run(run.id):
        fake.add_tags_self(["torca-host:host-a"])
    fake.set_run_state(run.id, StateType.RUNNING)
    fake.publish_host_report(
        _report(running=[RunningJob(job_key=first, phase=JobPhase.AGENT_RUNNING, slot=0)])
    )
    return first, second


def test_status_lists_every_job(fake: FakePrefectIO, tmp_path: Path) -> None:
    first, second = _two_jobs(fake, tmp_path)
    fake.trigger(INTAKE_DEPLOYMENT)  # not a job: it must not be listed
    assert _run("pause", "project:api").exit_code == 0

    result = _run("status", "--json")

    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert set(view) == {"pauses", "routes", "jobs", "hosts", "truncated"}
    assert set(view["pauses"][0]) == {
        "scope", "reason", "since", "until", "set_by", "auto_resume", "note", "active",
    }  # fmt: skip
    assert set(view["routes"][0]) == {"route", "unstarted"}
    assert set(view["jobs"][0]) == {
        "run_id", "job_key", "ticket", "project", "route", "runner", "state", "host", "phase",
        "age_s", "started_at",
    }  # fmt: skip
    assert set(view["hosts"][0]) == {
        "host", "accepting", "draining", "state", "reason", "slots_used", "slots_limit",
        "slots_max", "cpu_pct", "mem_pct", "busy", "busy_reason", "scratch_free_gb",
        "memory_free_gb", "report_age_s", "stale", "runners", "settings",
    }  # fmt: skip
    assert set(view["hosts"][0]["runners"][0]) == {
        "name", "available", "authenticated", "auth_failed_at",
    }  # fmt: skip

    running, scheduled = view["jobs"]
    assert (running["job_key"], running["state"], running["host"], running["phase"]) == (
        first,
        "running",
        "host-a",
        "agent_running",
    )
    assert (scheduled["job_key"], scheduled["state"], scheduled["host"], scheduled["phase"]) == (
        second,
        "scheduled",
        None,
        None,
    )
    assert running["ticket"].startswith("tickets/")
    assert running["age_s"] >= 0
    assert view["routes"] == [{"route": "default", "unstarted": 1}]
    assert view["truncated"] is False


def test_status_text(fake: FakePrefectIO, tmp_path: Path) -> None:
    _two_jobs(fake, tmp_path)
    fake.publish_host_report(
        _report(
            "host-b",
            age_s=600,
            runners={
                "claude": RunnerStatus(
                    type="fake",
                    available=True,
                    authenticated=False,
                    auth_failed_at=datetime.now(UTC),
                )
            },
        )
    )
    result = _run("status")
    assert result.exit_code == 0, result.output
    for text in ("Pauses:", "none", "default: 1", "running", "scheduled", "agent", "1/2"):
        assert text in result.stdout
    assert "120.5G" in result.stdout
    assert "10m (stale)" in result.stdout
    assert "claude:login-failed" in result.stdout


def test_host_comes_from_a_report_without_a_tag(fake: FakePrefectIO, tmp_path: Path) -> None:
    _, second = _two_jobs(fake, tmp_path)
    fake.publish_host_report(
        _report("host-b", running=[RunningJob(job_key=second, phase=JobPhase.PREPARING)])
    )
    jobs = json.loads(_run("status", "--json").stdout)["jobs"]
    job = next(j for j in jobs if j["job_key"] == second)
    assert (job["host"], job["phase"]) == ("host-b", "preparing")


def test_empty_status(fake: FakePrefectIO) -> None:
    result = _run("status")
    assert result.exit_code == 0, result.output
    assert "no host reports" in result.stdout


def test_prefect_unavailable_exits_3(fake: FakePrefectIO) -> None:
    fake.unavailable = True
    assert _run("status").exit_code == 3


# ------------------------------------------------------------------------- LOAD-SHOW: host state

_NEW: dict[str, Any] = {
    "cpu_pct": 31.0,
    "mem_pct": 40.0,
    "busy": False,
    "slots": SlotInfo(limit=3, used=1, max=8),
}
"""What a worker with LOAD-MEASURE and SLOTS-AUTO reports besides the old fields."""


def _host_row(stdout: str, host: str) -> str:
    return next(line for line in stdout.splitlines() if line.strip().startswith(host + " "))


def _host_json(host: str) -> dict[str, object]:
    hosts = json.loads(_run("status", "--json").stdout)["hosts"]
    return next(h for h in hosts if h["host"] == host)


def test_free_host(fake: FakePrefectIO) -> None:
    fake.publish_host_report(_report("free-1", **_NEW))
    result = _run("status")
    assert result.exit_code == 0, result.output
    row = _host_row(result.stdout, "free-1")
    assert row.split()[1:5] == ["yes", "31%", "40%", "1/3/8"]
    assert row.rstrip().endswith("free")
    assert "SLOTS U/E/M" in result.stdout
    view = _host_json("free-1")
    assert view["state"] == "free"
    assert view["reason"] == ""
    assert (view["cpu_pct"], view["mem_pct"], view["busy"], view["busy_reason"]) == (
        31.0,
        40.0,
        False,
        None,
    )
    assert (view["slots_used"], view["slots_limit"], view["slots_max"]) == (1, 3, 8)


def test_busy_host(fake: FakePrefectIO) -> None:
    fake.publish_host_report(
        _report("busy-1", **{**_NEW, "cpu_pct": 72.4, "busy": True, "busy_reason": "CPU 72 %"})
    )
    row = _host_row(_run("status").stdout, "busy-1")
    assert row.split()[1:5] == ["yes", "72%", "40%", "1/3/8"]
    assert row.rstrip().endswith("busy: CPU 72 %")
    view = _host_json("busy-1")
    assert (view["state"], view["reason"], view["busy"]) == ("busy", "busy: CPU 72 %", True)


def test_full_host(fake: FakePrefectIO) -> None:
    fake.publish_host_report(
        _report("full-1", **{**_NEW, "slots": SlotInfo(limit=2, used=2, max=8)})
    )
    row = _host_row(_run("status").stdout, "full-1")
    assert row.rstrip().endswith("full: 2 of 2 slots used")
    assert _host_json("full-1")["state"] == "full"


def test_paused_host(fake: FakePrefectIO) -> None:
    # Busy too, but the pause is the reason that matters: it looks different from busy.
    fake.publish_host_report(
        _report(
            "paused-1",
            **{**_NEW, "busy": True, "busy_reason": "CPU 90 %"},
            accepting=False,
            guards=[GuardStatus(name="pause", ok=False, detail="paused (host:paused-1): manual")],
        )
    )
    assert _run("pause", "host:paused-1").exit_code == 0
    row = _host_row(_run("status").stdout, "paused-1")
    assert row.split()[1] == "no"
    assert row.rstrip().endswith("paused (host:paused-1): manual")
    view = _host_json("paused-1")
    assert (view["state"], view["reason"]) == ("paused", "paused (host:paused-1): manual")


def test_paused_by_a_pause_of_everything(fake: FakePrefectIO) -> None:
    fake.publish_host_report(_report("any-1", **_NEW))
    assert _run("pause", "all").exit_code == 0
    assert _host_json("any-1")["state"] == "paused"


def test_draining_host(fake: FakePrefectIO) -> None:
    fake.publish_host_report(
        _report(
            "drain-1",
            **{**_NEW, "slots": SlotInfo(limit=3, used=3, max=8)},
            accepting=False,
            draining=True,
        )
    )
    row = _host_row(_run("status").stdout, "drain-1")
    assert row.split()[1] == "draining"
    assert row.rstrip().endswith("draining")
    assert _host_json("drain-1")["state"] == "draining"


def test_broken_host(fake: FakePrefectIO) -> None:
    fake.publish_host_report(
        _report(
            "broken-1",
            **_NEW,
            accepting=False,
            guards=[GuardStatus(name="disk", ok=False, detail="2.0 GB free, need 10")],
        )
    )
    row = _host_row(_run("status").stdout, "broken-1")
    assert row.rstrip().endswith("broken: disk: 2.0 GB free, need 10")
    assert _host_json("broken-1")["state"] == "broken"


@pytest.mark.parametrize(
    "detail",
    [
        # This release's refusal, and the one of releases before it (no command in it).
        "version skew: the Bridge needs torca 1.6.0 or newer, this is 1.5.1; "
        "run `torca worker upgrade` on this machine",
        "version skew: the Bridge needs torca 1.6.0 or newer, this is 1.5.1; upgrade this machine",
    ],
)
def test_too_old_worker_says_why_and_the_fix(fake: FakePrefectIO, detail: str) -> None:
    fake.publish_host_report(
        _report(
            "old-1",
            **_NEW,
            version="1.5.1",
            accepting=False,
            guards=[
                GuardStatus(name="disk", ok=False, detail="2.0 GB free, need 10"),
                GuardStatus(name="version", ok=False, detail=detail),
            ],
        )
    )
    reason = "too old: 1.5.1 < 1.6.0; run `torca worker upgrade`"
    row = _host_row(_run("status").stdout, "old-1")
    assert row.split()[1] == "no"
    assert row.rstrip().endswith(reason)
    assert _host_json("old-1")["state"] == "broken"
    assert _host_json("old-1")["reason"] == reason


def test_contract_skew_is_shown_as_reported(fake: FakePrefectIO) -> None:
    detail = "version skew: the Bridge speaks contract major 2, this torca 1.0 speaks 1"
    fake.publish_host_report(
        _report(
            "skew-1",
            **_NEW,
            accepting=False,
            guards=[GuardStatus(name="version", ok=False, detail=detail)],
        )
    )
    assert str(_host_json("skew-1")["reason"]).startswith("broken: version: version skew: the")


def test_older_worker_shows_dashes(fake: FakePrefectIO) -> None:
    # An older worker reports none of the load facts and no maximum of slots.
    fake.publish_host_report(_report("old-1"))
    row = _host_row(_run("status").stdout, "old-1")
    assert row.split()[1:5] == ["yes", "-", "-", "1/2/-"]
    assert row.rstrip().endswith("free")
    view = _host_json("old-1")
    assert view["state"] == "free"
    for key in ("cpu_pct", "mem_pct", "busy", "busy_reason", "slots_max"):
        assert view[key] is None, key


def test_stale_host_takes_no_job(fake: FakePrefectIO) -> None:
    # The last report said free, but it is 10 minutes old: intake no longer counts the host.
    fake.publish_host_report(_report("stale-1", age_s=600, **_NEW))
    row = _host_row(_run("status").stdout, "stale-1")
    assert "10m (stale)" in row
    assert row.rstrip().endswith("stale: no report for 10m")
    view = _host_json("stale-1")
    assert (view["state"], view["reason"], view["stale"]) == (
        "stale",
        "stale: no report for 10m",
        True,
    )


def test_status_shows_what_holds_up_ready_tickets(
    fake: FakePrefectIO, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    store = Store(tmp_path / "torca.db")
    root, _ = store.add_ticket(project="api", title="Root", created_by="test")
    gone, _ = store.add_ticket(project="api", title="Gone", created_by="test")
    middle, _ = store.add_ticket(project="api", title="Middle", created_by="test", after=[root.id])
    store.add_ticket(project="api", title="Last", created_by="test", after=[middle.id])
    store.add_ticket(project="api", title="Other", created_by="test", after=[gone.id])
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'blocked' WHERE id = ?", (root.id,))
        db.execute("UPDATE tickets SET state = 'cancelled' WHERE id = ?", (gone.id,))

    text = _run("status")
    assert text.exit_code == 0, text.output
    assert "Held up by:\n  ticket 1 (api) Root: blocked, 2 waiting\n" in text.stdout
    assert "  ticket 2 (api) Gone: cancelled, 1 waiting" in text.stdout

    view = json.loads(_run("status", "--json").stdout)
    assert view["held_up_total"] == 2
    assert [(r["ticket"], r["state"], r["behind"]) for r in view["held_up"]] == [
        (1, "blocked", 2),
        (2, "cancelled", 1),
    ]


def test_status_has_no_held_up_block_without_roots(
    fake: FakePrefectIO, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    Store(tmp_path / "torca.db").add_ticket(project="api", title="Free", created_by="test")
    assert "Held up by" not in _run("status").stdout
    assert "held_up" not in json.loads(_run("status", "--json").stdout)


@pytest.mark.parametrize("version", [1, 9999])
def test_status_leaves_a_store_of_another_version_alone(
    fake: FakePrefectIO, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, version: int
) -> None:
    """An older store is not migrated and a newer one does not break the command."""
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    store = Store(tmp_path / "torca.db")
    root, _ = store.add_ticket(project="api", title="Root", created_by="test")
    store.add_ticket(project="api", title="Behind", created_by="test", after=[root.id])
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'blocked' WHERE id = ?", (root.id,))
        db.execute("UPDATE schema_version SET version = ?", (version,))

    result = _run("status", "--json")
    assert result.exit_code == 0, result.output
    assert "held_up" not in json.loads(result.stdout)
    with store.read() as db:
        assert db.execute("SELECT version FROM schema_version").fetchone()["version"] == version
    assert not list(tmp_path.glob("*.bak-*")), "no migration backup: nothing was migrated"
