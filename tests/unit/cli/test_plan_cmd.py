"""``torca plan``: the stored forecast as a table, and the ready tickets not in line."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.cli.plan import about
from torca.model import ItemState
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
            "ticket": None,
            "path": None,
        }
    ]


def test_no_forecast_yet(data: Path) -> None:
    Store.in_data_dir()
    result = run()
    assert result.exit_code == 0, result.output
    assert "no forecast yet" in result.stdout


# ---------------------------------------------------------------------- plan --check


def _forecast(store: Store, at: datetime, order: list[int]) -> None:
    store.replace_wait_reasons(
        {t: ("full", {"position": "first"}, "look-ahead full") for t in order},
        at,
        forecast=(
            ForecastPass(at=at, horizon_s=14400, lookahead=2, placed=len(order), cut=False),
            [ForecastRow(t, i + 1, "worker-1", 1, None) for i, t in enumerate(order)],
        ),
    )


def _start(store: Store, ticket_id: int) -> None:
    store.append_event("job.submitted", job_key=f"k{ticket_id}", ticket_id=ticket_id, data={})


def test_check_with_no_data(data: Path) -> None:
    Store.in_data_dir()
    result = run("--check")
    assert result.exit_code == 0, result.output
    assert result.stdout.startswith("no forecasts kept in the last 7 days")
    view = json.loads(run("--check", "--json").stdout)
    assert (view["forecasts"], view["in_order"], view["out_of_order"], view["open"]) == (0, 0, 0, 0)
    assert view["in_order_pct"] is None


def test_check_counts_forecasts_in_order_changed_and_open(data: Path) -> None:
    now = datetime.now(UTC)
    clock = [now - timedelta(hours=3)]
    store = Store.in_data_dir(clock=lambda: clock[0])
    for n in range(1, 8):
        store.add_ticket(project="app", title=f"t{n}", created_by="cli:alice@host-a")
    _forecast(store, clock[0], [1, 2, 3])
    _forecast(store, clock[0], [1, 2, 3])  # the same first places: nothing kept
    clock[0] += timedelta(minutes=1)
    for t in (1, 2, 3):  # in order
        _start(store, t)
    clock[0] += timedelta(minutes=1)
    _forecast(store, clock[0], [4, 5, 6, 7])  # only the first three count
    clock[0] += timedelta(minutes=1)
    for t in (5, 4, 6):  # the order changed
        _start(store, t)
    clock[0] += timedelta(minutes=1)
    _forecast(store, clock[0], [7])  # fewer than three placed; not started yet

    view = json.loads(run("--check", "--json").stdout)
    assert (view["forecasts"], view["in_order"], view["out_of_order"], view["open"]) == (3, 1, 1, 1)
    assert view["in_order_pct"] == 50.0
    assert [c["tickets"] for c in view["checked"]] == [[1, 2, 3], [4, 5, 6], [7]]
    assert view["checked"][1]["started"] == [5, 4, 6]

    text = run("--check").stdout
    assert "forecasts of the last 7 days: 3" in text
    assert "first 3 places started in that order: 1 of 2 (50 %)" in text
    assert "started in another order: 1" in text
    assert "not all started yet: 1" in text
    assert "forecast 4, 5, 6  started 5, 4, 6" in text


def test_check_leaves_out_forecasts_older_than_seven_days(data: Path) -> None:
    now = datetime.now(UTC)
    clock = [now - timedelta(days=8)]
    store = Store.in_data_dir(clock=lambda: clock[0])
    for n in range(1, 3):
        store.add_ticket(project="app", title=f"t{n}", created_by="cli:alice@host-a")
    _forecast(store, clock[0], [1])
    clock[0] = now - timedelta(hours=1)
    _forecast(store, clock[0], [2])  # writing it deletes the row older than 7 days
    with store.read() as db:
        assert db.execute("SELECT count(*) FROM forecast_tops").fetchone()[0] == 1
    view = json.loads(run("--check", "--json").stdout)
    assert view["forecasts"] == 1


def test_forecast_tops_are_bounded(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca import store as store_module

    monkeypatch.setattr(store_module, "TOP_ROWS", 3)
    store = Store.in_data_dir(clock=lambda: AT)
    for n in range(1, 7):
        store.add_ticket(project="app", title=f"t{n}", created_by="cli:alice@host-a")
    for t in range(1, 7):
        _forecast(store, AT, [t])
    with store.read() as db:
        rows = [r[0] for r in db.execute("SELECT first FROM forecast_tops ORDER BY id")]
    assert rows == [4, 5, 6]


def test_check_judges_cancelled_held_overtaken_and_retried_tickets(data: Path) -> None:
    now = datetime.now(UTC)
    clock = [now - timedelta(hours=3)]
    store = Store.in_data_dir(clock=lambda: clock[0])
    for n in range(1, 13):
        store.add_ticket(project="app", title=f"t{n}", created_by="cli:alice@host-a")

    def tick() -> None:
        clock[0] += timedelta(minutes=1)

    def set_state(ticket_id: int, state: ItemState) -> None:
        with store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))

    _forecast(store, clock[0], [1, 2, 3])
    tick()
    set_state(1, ItemState.CANCELLED)  # cancelled; the others started
    _start(store, 2)
    _start(store, 3)
    tick()
    _forecast(store, clock[0], [4, 5, 6])
    tick()
    _start(store, 4)
    set_state(5, ItemState.HELD)  # held again: it cannot start in its place
    tick()
    _forecast(store, clock[0], [7, 8, 9])
    tick()
    _start(store, 8)  # 7 (moved to another queue, say) is overtaken before it started
    tick()
    _forecast(store, clock[0], [10, 11, 12])
    tick()
    for t in (10, 11):
        _start(store, t)
    _start(store, 10)  # a retry: only the first submit after the forecast counts
    _start(store, 12)

    view = json.loads(run("--check", "--json").stdout)
    assert [c["verdict"] for c in view["checked"]] == [
        "dropped",  # 1 was cancelled by a person; 2 and 3 started in order
        "dropped",
        "out_of_order",
        "in_order",
    ]
    assert (view["in_order"], view["out_of_order"], view["dropped"], view["open"]) == (1, 1, 2, 0)
    assert view["in_order_pct"] == 25.0
    text = run("--check").stdout
    assert "first 3 places started in that order: 1 of 4 (25 %)" in text
    assert "dropped out before all started: 2" in text


@pytest.mark.parametrize(
    ("order", "verdict"),
    [((2, 3), "dropped"), ((3, 2), "out_of_order"), ((2,), "dropped"), ((3,), "out_of_order")],
)
def test_check_leaves_out_a_cancelled_ticket_before_comparing(
    order: tuple[int, ...], verdict: str
) -> None:
    from torca.control.forecast import check_tops
    from torca.store import ForecastTop

    at = datetime(2026, 12, 23, 8, tzinfo=UTC)
    submits = [(t, n, at + timedelta(minutes=n)) for n, t in enumerate(order, 1)]
    states = {1: ItemState.CANCELLED, 2: ItemState.READY, 3: ItemState.READY}
    for t in order:
        states[t] = ItemState.RUNNING
    view = check_tops(
        [ForecastTop(at=at, tickets=(1, 2, 3))], submits, since=at, days=7, states=states
    )
    assert [c.verdict for c in view.checked] == [verdict]
