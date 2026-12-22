"""``torca plan``: the stored forecast as a table, and the ready tickets not in line."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.cli.plan import about
from torca.store import ForecastPass, ForecastRow, Store

AT = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


def run(*args: str) -> Result:
    return CliRunner().invoke(app, ["plan", *args])


@pytest.fixture
def stored(data: Path) -> None:
    store = Store.in_data_dir(clock=lambda: AT)
    for title, project in (("one", "app"), ("two", "web"), ("three", "app")):
        store.add_ticket(project=project, title=title, created_by="cli:alice@host-a")
    store.replace_wait_reasons(
        {
            1: ("full", {"position": "first", "route": "default"}, "look-ahead full"),
            2: ("full", {"position": "first", "route": "default"}, "look-ahead full"),
            3: (
                "paused",
                {"scope": "project", "value": "app"},
                "paused: project:app until resumed",
            ),
        },
        AT,
        forecast=(
            ForecastPass(at=AT, horizon_s=14400, lookahead=2, placed=2, cut=False),
            [ForecastRow(2, 1, "worker-1", 1, 290.0), ForecastRow(1, 2, "worker-2", 2, 4000.0)],
        ),
    )


def test_about() -> None:
    assert about(None) == "-"
    assert about(20) == "~now"
    assert about(290) == "~5 min"
    assert about(3600) == "~1 h"
    assert about(4000) == "~1 h 7 min"


@pytest.mark.usefixtures("stored")
def test_plan_table() -> None:
    result = run()
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert lines[0] == "forecast of the intake pass at 2026-12-22T10:00:00+00:00"
    assert lines[1].split() == ["POS", "TICKET", "PROJECT", "LIKELY", "HOST", "ABOUT", "WHEN"]
    assert lines[2].split() == ["1", "2", "web", "worker-1", "~5", "min"]
    assert lines[3].split() == ["2", "1", "app", "worker-2", "~1", "h", "7", "min"]
    assert "not in line:" in lines
    assert lines[-1].split() == ["3", "app", "paused:", "project:app", "until", "resumed"]


@pytest.mark.usefixtures("stored")
def test_plan_json() -> None:
    result = run("--json")
    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert view["at"] == "2026-12-22T10:00:00Z"
    assert [(t["position"], t["ticket_id"], t["likely_host"]) for t in view["line"]] == [
        (1, 2, "worker-1"),
        (2, 1, "worker-2"),
    ]
    assert view["line"][0]["starts_at"] == "2026-12-22T10:04:50Z"
    assert view["waiting"] == [
        {
            "ticket_id": 3,
            "project": "app",
            "code": "paused",
            "reason": "paused: project:app until resumed",
        }
    ]


def test_no_forecast_yet(data: Path) -> None:
    Store.in_data_dir()
    result = run()
    assert result.exit_code == 0, result.output
    assert "no forecast yet" in result.stdout
