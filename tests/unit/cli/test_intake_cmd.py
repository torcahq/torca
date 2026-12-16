"""``torca intake --now`` and ``--dry-run``."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.control import pauses
from torca.model import ItemState
from torca.plugins import TrackerUnavailable
from torca.prefect_io import INTAKE_DEPLOYMENT
from torca.store import DB_NAME, Store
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

[projects.web]
repo = "https://example.org/acme/web.git"
publisher = "github"
"""


@pytest.fixture
def store(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (config_folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return Store.in_data_dir(None)


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    prefect = FakePrefectIO(installation="inst01")
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    return prefect


def _run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def _ticket(store: Store, project: str, title: str) -> str:
    ticket = store.add_ticket(project=project, title=title, created_by="cli:octo-maintainer")[0]
    return f"tickets/{ticket.id}"


def _host(fake: FakePrefectIO, limit: int = 1) -> None:
    fake.publish_host_report(
        HostReport(
            host="host-a",
            ts=datetime.now(UTC),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=limit, used=0),
            runners={"claude": RunnerStatus(type="fake", available=True, authenticated=True)},
        )
    )


def test_intake_dry_run_reason_per_ticket(store: Store, fake: FakePrefectIO) -> None:
    _host(fake, limit=0)
    assert _run("pause", "project:web").exit_code == 0
    # Look-ahead 2 with no free slot: two would start, the third waits.
    started = [_ticket(store, "api", f"Task {n}") for n in range(2)]
    full = _ticket(store, "api", "Task 3")
    paused = _ticket(store, "web", "Page")
    unmatched = _ticket(store, "nowhere", "Lost")

    result = _run("intake", "--dry-run")

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [
        f"{started[0]}  would start",
        f"{started[1]}  would start",
        f"{full}  look-ahead full",
        f"{paused}  paused: project:web until resumed",
        f"{unmatched}  no project matches",
    ]
    # Nothing was claimed or submitted.
    assert fake.runs == {}
    assert [t.state for t in store.list_tickets()] == [ItemState.READY] * 5


def test_intake_dry_run_json(store: Store, fake: FakePrefectIO) -> None:
    ticket = _ticket(store, "api", "Task")
    view = json.loads(_run("intake", "--dry-run", "--json").stdout)
    assert view == {
        "tickets": [
            {"ticket": ticket, "would_start": False, "reason": "no host online for route default"}
        ]
    }


def test_intake_dry_run_without_tickets(store: Store, fake: FakePrefectIO) -> None:
    assert _run("intake", "--dry-run").stdout == "no ready tickets\n"


def test_intake_dry_run_with_the_tracker_down(
    store: Store, fake: FakePrefectIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    def down(*_: object) -> None:
        raise TrackerUnavailable("FAKE busy")

    monkeypatch.setattr(TicketsTracker, "list_ready", down)
    result = _run("intake", "--dry-run")
    assert result.exit_code == 1
    assert "unavailable" in result.stderr
    assert (store.path.name, result.stdout) == (DB_NAME, "")


def test_intake_now_triggers_run(store: Store, fake: FakePrefectIO) -> None:
    fake.add_deployment(INTAKE_DEPLOYMENT)
    result = _run("intake", "--now")
    assert result.exit_code == 0, result.output
    (run,) = fake.runs.values()
    assert run.deployment == INTAKE_DEPLOYMENT
    assert run.id in result.stdout


def test_intake_now_without_the_deployment_exits_6(store: Store, fake: FakePrefectIO) -> None:
    result = _run("intake", "--now")
    assert result.exit_code == 6
    assert "torca bridge run" in result.stderr


@pytest.mark.parametrize("flag", ["--now", "--dry-run"])
def test_intake_prefect_unavailable_exits_3(store: Store, fake: FakePrefectIO, flag: str) -> None:
    fake.unavailable = True
    assert _run("intake", flag).exit_code == 3


@pytest.mark.parametrize("arguments", [[], ["--now", "--dry-run"]])
def test_intake_needs_exactly_one_mode(arguments: list[str]) -> None:
    assert _run("intake", *arguments).exit_code == 2
