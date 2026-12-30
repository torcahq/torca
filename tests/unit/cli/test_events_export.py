"""``torca events export`` (M2-E2-S3)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.store import Store

NOW = datetime.now(UTC)


@pytest.fixture(autouse=True)
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


@pytest.fixture
def history(data: Path) -> None:
    """Two tickets; the rows alternate between the two tables."""
    times = iter(NOW - timedelta(days=days) for days in (30, 29, 10, 3, 2, 1))
    store = Store.in_data_dir(clock=lambda: next(times))
    store.add_ticket(project="app", title="one", created_by="cli:alice@host-a")  # 30 days
    store.add_ticket(project="app", title="two", created_by="github:octo-maintainer")  # 29 days
    store.add_ticket_event(1, "comment", body="old")  # 10 days
    store.append_event("item.claimed", ticket_id=2, job_key="job-2", data={"run": 1})  # 3 days
    store.add_ticket_event(2, "flag", body="look")  # 2 days
    store.append_event("item.promoted", ticket_id=2, data={"source": "cli:bob@host-b"})  # 1 day


def run(*args: str) -> Result:
    return CliRunner().invoke(app, ["events", "export", *args])


def export(*args: str) -> list[dict[str, Any]]:
    result = run(*args)
    assert result.exit_code == 0, result.output
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    # The store writes ``ticket.added`` for each ready ticket; these tests are about the rest.
    return [row for row in rows if row["kind"] != "ticket.added"]


def kinds(*args: str) -> list[str]:
    return [row["kind"] for row in export(*args)]


def test_since_filter(history: None) -> None:
    assert kinds("--since", "7d") == ["item.claimed", "flag", "item.promoted"]
    exact = (NOW - timedelta(days=2)).isoformat()
    assert kinds("--since", exact) == ["flag", "item.promoted"]
    naive = (NOW - timedelta(days=2)).replace(tzinfo=None).isoformat()
    assert kinds("--since", naive) == ["flag", "item.promoted"]


@pytest.mark.parametrize("value", ["yesterday", "7w", "99999999999d"])
def test_bad_since_is_a_usage_error(history: None, value: str) -> None:
    assert run("--since", value).exit_code == 2


def test_actor_filter(history: None) -> None:
    assert kinds("--actor", "cli:alice@host-a") == ["comment"]
    assert kinds("--actor", "github:octo-maintainer") == ["item.claimed", "flag", "item.promoted"]
    assert kinds("--actor", "cli:bob@host-b") == ["item.promoted"]
    assert kinds("--actor", "cli:") == ["comment", "item.promoted"]
    assert kinds("--actor", "cli") == []


def test_ticket_and_kind_filters(history: None) -> None:
    assert kinds("--ticket", "1") == ["comment"]
    assert kinds("--kind", "flag") == ["flag"]
    assert kinds("--kind", "item.claimed", "--ticket", "1") == []


def test_jsonl_shape(history: None) -> None:
    rows = export()
    assert [r["kind"] for r in rows] == ["comment", "item.claimed", "flag", "item.promoted"]
    assert [r["table"] for r in rows] == ["ticket_events", "events"] * 2
    assert rows[1] == {
        "ts": rows[1]["ts"],
        "table": "events",
        "id": 3,  # after the two ``ticket.added`` rows of the ready tickets
        "kind": "item.claimed",
        "ticket_id": 2,
        "job_key": "job-2",
        "source": None,
        "created_by": "github:octo-maintainer",
        "body": None,
        "data": {"run": 1},
    }
    assert rows[0]["body"] == "old"


def test_event_without_ticket(data: Path) -> None:
    Store.in_data_dir().append_event("watch.route_served")
    (row,) = export()
    assert row["ticket_id"] is None
    assert row["created_by"] is None


def test_without_a_store_nothing_is_created(data: Path) -> None:
    result = run()
    assert result.exit_code == 6
    assert not data.exists()
