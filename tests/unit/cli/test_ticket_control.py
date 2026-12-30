"""QUEUES-TICKET-CONTROL: hold, set the priority and move tickets in their queue's line."""

import contextlib
import json
import sqlite3
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

import torca.store as store_module
from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.control import NotFound
from torca.control import tickets as control
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import ItemState
from torca.plan import _order
from torca.plugins import ItemRef
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
INSTALLATION = "inst"
CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""


@pytest.fixture
def config_file(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = config_folder / "torca.toml"
    path.write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return path


def with_intake(path: Path, intake: str) -> None:
    path.write_text(f"{CONFIG}\n[intake]\n{intake}\n")


@pytest.fixture
def store(config_file: Path) -> Store:
    return Store.in_data_dir(clock=lambda: NOW)


def add(store: Store, project: str = "api", **kw: Any) -> int:
    return store.add_ticket(project=project, title="t", created_by="cli:someone", **kw)[0].id


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["ticket", *arguments])


def ok_json(*arguments: str) -> dict[str, Any]:
    result = run(*arguments, "--json")
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def changes(store: Store, ticket_id: int) -> list[dict[str, Any]]:
    """The priority and place events of a ticket."""
    return [e.data for e in store.ticket_events(ticket_id) if "change" in e.data]


def claim(store: Store, ticket_id: int) -> None:
    tracker = TicketsTracker(store=store)
    item = tracker.get(ItemRef(tracker=tracker.name, id=str(ticket_id)))
    assert item is not None
    assert tracker.claim(item, f"claim-{ticket_id}", 1).ok


def ready_ids(store: Store) -> list[int]:
    return [t.id for t in store.list_tickets([ItemState.READY])]


# ------------------------------------------------------------------------------------- hold


def test_hold_and_approve_undoes_it(store: Store) -> None:
    one, two = add(store), add(store)

    assert ok_json("hold", str(one), str(two)) == {
        "held": [one, two],
        "unchanged": [],
        "skipped": [],
    }
    assert store.get_ticket(one).state is ItemState.HELD  # type: ignore[union-attr]
    event = store.ticket_events(one)[-1]
    assert event.data["from"] == "ready"
    assert event.data["to"] == "held"
    assert event.data["by"].startswith("cli:")
    count = len(store.ticket_events(one))

    again = ok_json("hold", str(one))
    assert again == {"held": [], "unchanged": [one], "skipped": []}
    assert len(store.ticket_events(one)) == count  # nothing recorded

    approved = run("approve", str(one), "--yes", "--json")
    assert approved.exit_code == 0, approved.output
    assert store.get_ticket(one).state is ItemState.READY  # type: ignore[union-attr]


def test_hold_of_a_started_ticket_points_to_cancel(store: Store) -> None:
    running = add(store)
    claim(store, running)

    result = run("hold", str(running), "9", "--json")

    assert result.exit_code == 7  # partial success, as approve
    skipped = json.loads(result.stdout)["skipped"]
    assert skipped[0]["id"] == running
    assert "already started" in skipped[0]["reason"]
    assert f"torca ticket cancel {running}" in skipped[0]["reason"]
    assert skipped[1] == {"id": 9, "reason": "no ticket 9"}
    assert store.get_ticket(running).state is ItemState.CLAIMED  # type: ignore[union-attr]


def test_hold_sees_a_claim_made_after_the_caller_looked(
    store: Store, config_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ticket = add(store)
    assert store.get_ticket(ticket).state is ItemState.READY  # type: ignore[union-attr]
    original = Store.transaction
    raced: list[bool] = []

    @contextlib.contextmanager
    def bridge_claims_first(self: Store) -> Iterator[sqlite3.Connection]:
        if not raced:  # the Bridge claims it just before the hold's transaction
            raced.append(True)
            claim(self, ticket)
        with original(self) as db:
            yield db

    monkeypatch.setattr(Store, "transaction", bridge_claims_first)
    view = control.hold(str(config_file), [ticket])

    assert view.held == []
    assert "claimed" in view.skipped[0].reason
    assert store.get_ticket(ticket).state is ItemState.CLAIMED  # type: ignore[union-attr]
    assert [e.data.get("to") for e in store.ticket_events(ticket)] != ["held"]


# ------------------------------------------------------------------------------------- set


@pytest.mark.parametrize(
    ("value", "stored", "band"),
    [("high", 80, "high"), ("Normal", 50, "normal"), ("low", 20, "low"), ("73", 73, "high")],
)
def test_set_stores_the_number_and_records_who(
    store: Store, value: str, stored: int, band: str
) -> None:
    ticket = add(store, priority=10 if stored != 10 else 90)

    view = ok_json("set", str(ticket), "--priority", value)

    assert (view["changed"], view["priority"], view["band"]) == (True, stored, band)
    saved = store.get_ticket(ticket)
    assert saved is not None
    assert saved.priority == stored
    assert saved.priority_set_by is not None
    assert saved.priority_set_by.startswith("cli:")
    assert saved.priority_set_at is not None
    assert abs(datetime.now(UTC) - saved.priority_set_at) < timedelta(minutes=5)
    [event] = changes(store, ticket)
    assert event["change"] == "priority"
    assert (event["old_priority"], event["new_priority"]) == (10, stored)
    assert event["by"] == saved.priority_set_by
    assert "to" not in event  # not a state change: the ticket's flags stay current

    again = ok_json("set", str(ticket), "--priority", value)
    assert again["changed"] is False
    assert len(changes(store, ticket)) == 1


def test_set_urgent_needs_urgent_priority(store: Store, config_file: Path) -> None:
    ticket = add(store)
    refused = run("set", str(ticket), "--priority", "urgent")
    assert refused.exit_code == 1
    assert "urgent_priority is not set" in refused.stderr
    assert changes(store, ticket) == []

    with_intake(config_file, "urgent_priority = 90")
    assert ok_json("set", str(ticket), "--priority", "urgent")["band"] == "urgent"


def test_words_never_make_a_ticket_urgent(store: Store, config_file: Path) -> None:
    with_intake(config_file, "urgent_priority = 75")
    ticket = add(store)
    view = ok_json("set", str(ticket), "--priority", "high")
    assert (view["priority"], view["band"]) == (74, "high")

    with_intake(config_file, "urgent_priority = 60")
    refused = run("set", str(ticket), "--priority", "high")
    assert refused.exit_code == 1
    assert "covers the whole High band" in refused.stderr
    assert ok_json("set", str(ticket), "--priority", "normal")["priority"] == 50


def test_set_rejects_a_bad_value(store: Store) -> None:
    ticket = add(store)
    for value in ("101", "-1", "soon"):
        result = run("set", str(ticket), "--priority", value)
        assert result.exit_code == 2, value


@pytest.mark.parametrize("arguments", [("set", "--priority", "high"), ("move", "--top")])
def test_a_started_ticket_is_refused(store: Store, arguments: tuple[str, ...]) -> None:
    ticket = add(store)
    add(store, priority=90)
    claim(store, ticket)
    command, *options = arguments

    result = run(command, str(ticket), *options)

    assert result.exit_code == 1
    assert "no effect on a started run" in result.stderr
    assert changes(store, ticket) == []


# ------------------------------------------------------------------------------------ move


def test_move_top_and_before_in_the_own_line(store: Store) -> None:
    a, b, c = add(store), add(store), add(store)

    top = ok_json("move", str(c), "--top")
    assert (top["changed"], top["old_position"], top["position"], top["before"]) == (
        True,
        3,
        1,
        a,
    )
    assert ready_ids(store) == [c, a, b]
    [event] = changes(store, c)
    assert (event["change"], event["old_position"], event["new_position"]) == ("place", 3, 1)
    assert event["by"].startswith("cli:")

    assert ok_json("move", str(c), "--top")["changed"] is False
    assert len(changes(store, c)) == 1

    ok_json("move", str(b), "--before", str(a))
    assert ready_ids(store) == [c, b, a]
    assert changes(store, a) == []  # renumbered, but not moved: no event


def line(store: Store, project: str = "api") -> list[int]:
    return [t.id for t in store.list_tickets() if t.project == project]


def test_a_ticket_added_after_a_move_goes_last(store: Store) -> None:
    a, b, c = add(store), add(store), add(store)
    ok_json("move", str(c), "--before", str(a))
    d = add(store)
    assert line(store) == [c, a, b, d]
    ok_json("move", str(d), "--before", str(b))
    e = add(store)
    assert line(store) == [c, a, d, b, e]
    ok_json("move", str(e), "--top")
    f = add(store)
    assert line(store) == [e, c, a, d, b, f]


def test_a_ticket_set_to_a_moved_group_waits_by_age(store: Store) -> None:
    a, b = add(store), add(store)
    late = add(store, priority=10)
    ok_json("move", str(b), "--top")
    ok_json("set", str(late), "--priority", "50")
    assert line(store) == [b, a, late]


def test_move_above_a_higher_band_raises_it(store: Store) -> None:
    high = add(store, priority=80)
    low = add(store, priority=20)

    view = ok_json("move", str(low), "--before", str(high))

    assert (view["old_band"], view["band"], view["priority"]) == ("low", "high", 80)
    assert any("raised from low to high" in note for note in view["notes"])
    assert ready_ids(store) == [low, high]
    plain = run("move", str(high), "--top")
    assert "raised" not in plain.stdout  # same band: no note
    assert ready_ids(store) == [high, low]


def test_move_never_makes_a_ticket_urgent(store: Store, config_file: Path) -> None:
    with_intake(config_file, "urgent_priority = 90")
    urgent = add(store, priority=95)
    normal = add(store, priority=50)
    low = add(store, priority=10)

    view = ok_json("move", str(low), "--before", str(urgent))

    assert view["band"] == "normal"
    assert view["before"] == normal
    assert any("never makes a ticket urgent" in note for note in view["notes"])
    assert ready_ids(store) == [urgent, low, normal]
    assert ok_json("move", str(normal), "--top")["band"] == "normal"
    assert ready_ids(store) == [urgent, normal, low]


def _queues(config_file: Path, store: Store, **by_queue: list[str]) -> None:
    """Make the queues (``name=[projects]``) the way ``torca queue add`` does."""
    config = load_config(str(config_file))
    queue_store.ensure_route_queues(store, config)
    for name, projects in by_queue.items():
        queue_store.add_queue(store, name, projects=projects, config=config, actor="cli:test")


def test_move_inside_a_queue_that_holds_two_repositories(store: Store, config_file: Path) -> None:
    _queues(config_file, store, gold=["api", "web"])
    api1, web1, api2, web2 = (
        add(store, "api"),
        add(store, "web"),
        add(store, "api"),
        add(store, "web"),
    )

    # A ticket of `web` goes before one of `api`: the queue is one line.
    config = load_config(str(config_file))
    view = ok_json("move", str(web2), "--before", str(api1))
    assert view["changed"] is True
    assert view["position"] == 1
    assert view["before"] == api1
    first = store.get_ticket(api1)
    assert first is not None
    assert [t.id for t in queue_store.line_in_store(store, config, first)] == [
        web2,
        api1,
        web1,
        api2,
    ]
    ok_json("move", str(api2), "--top")
    again = ok_json("move", str(api2), "--top")
    assert again["changed"] is False
    assert changes(store, api2)[-1]["change"] == "place"
    listed = ok_json("list")["tickets"]
    assert [(t["id"], t["queue"], t["queue_place"]) for t in listed][:2] == [
        (api2, "gold", 1),
        (web2, "gold", 2),
    ]
    shown = ok_json("show", str(web1))
    assert (shown["queue"], shown["queue_place"]) == ("gold", 4)


def test_move_before_a_ticket_of_another_queue_is_refused(store: Store, config_file: Path) -> None:
    _queues(config_file, store, gold=["api"], silver=["web"])
    api = add(store, project="api")
    web = add(store, project="web")

    result = run("move", str(api), "--before", str(web))

    assert result.exit_code == 1
    assert f"ticket {web} is in queue silver, ticket {api} in queue gold" in result.stderr
    assert changes(store, api) == []
    with pytest.raises(NotFound):
        control.move(str(config_file), api, before=99)


def test_move_needs_top_or_before(store: Store) -> None:
    ticket = add(store)
    assert run("move", str(ticket)).exit_code == 2
    assert run("move", str(ticket), "--top", "--before", "1").exit_code == 2
    assert run("move", str(ticket), "--top", "--bottom").exit_code == 2
    assert run("move", str(ticket), "--bottom", "--before", "1").exit_code == 2


def test_move_bottom_goes_last_of_its_priority_and_keeps_it(store: Store) -> None:
    a, b, c = add(store), add(store), add(store)
    low = add(store, priority=20)

    view = ok_json("move", str(a), "--bottom")

    assert (view["changed"], view["old_position"], view["position"]) == (True, 1, 3)
    assert (view["old_priority"], view["priority"]) == (50, 50)
    assert view["old_before"] == b
    assert line(store) == [b, c, a, low]
    [event] = changes(store, a)
    assert (event["change"], event["old_priority"], event["new_priority"]) == ("place", 50, 50)

    again = ok_json("move", str(a), "--bottom")
    assert again["changed"] is False
    assert again["old_before"] is None
    assert len(changes(store, a)) == 1  # a second call records nothing
    assert line(store) == [b, c, a, low]
    assert "moved to the bottom" in run("move", str(b), "--bottom").stdout
    assert line(store) == [c, a, b, low]


def test_move_bottom_of_a_ticket_moved_before_comes_after_the_others(store: Store) -> None:
    a, b, c = add(store), add(store), add(store)
    ok_json("move", str(c), "--top")
    assert line(store) == [c, a, b]
    ok_json("move", str(c), "--bottom")
    assert line(store) == [a, b, c]
    ok_json("move", str(a), "--bottom")
    assert line(store) == [b, c, a]


def test_show_prints_band_and_who_set_it(store: Store, config_file: Path) -> None:
    ticket = add(store)
    shown = run("show", str(ticket))
    assert "priority: 50 (normal)" in shown.stdout
    assert "priority set by" not in shown.stdout

    ok_json("set", str(ticket), "--priority", "high")
    shown = run("show", str(ticket))
    assert "priority: 80 (high)" in shown.stdout
    assert "priority set by: cli:" in shown.stdout
    detail = control.show(str(config_file), ticket)
    assert detail.priority_set_at is not None
    assert f"priority set: {detail.priority_set_at.isoformat()}" in shown.stdout
    assert detail.band == "high"


# ---------------------------------------------------------------------- one order everywhere


def test_store_tracker_plan_and_list_agree_after_moves(store: Store) -> None:
    # Twelve tickets, so that ids of two digits must sort as numbers (store) and as ids (plan).
    layout = [("api", 50)] * 4 + [("web", 50)] * 2 + [("api", 60)] + [("api", 50)] * 5
    ids = [add(store, project=project, priority=priority) for project, priority in layout]
    for moved, before in [(ids[3], ids[0]), (ids[10], None), (ids[8], ids[6])]:
        control.move(None, moved, before=before)

    from_store = ready_ids(store)
    tracker = TicketsTracker(store=store)
    from_window = [int(i.ref.id) for i in tracker.list_ready(100)]
    candidates = [SimpleNamespace(item=i) for i in tracker.list_ready(100)]
    from_plan = [int(c.item.ref.id) for c in sorted(candidates, key=_order)]  # type: ignore[arg-type]
    listed = [t["id"] for t in ok_json("list", "--state", "ready")["tickets"]]

    assert from_store == from_window == from_plan == listed
    assert from_store.index(ids[3]) < from_store.index(ids[0])


def test_intake_picks_in_the_new_order(store: Store, config_file: Path) -> None:
    config = load_config(config_file)
    prefect = FakePrefectIO(installation=INSTALLATION, clock=lambda: NOW)
    prefect.publish_host_report(
        HostReport(
            host="host-a",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=1, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    deps = IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: NOW,
    )
    first, second, third = add(store), add(store), add(store)

    def picked() -> list[int]:
        return [int(c.item.ref.id) for c in intake_pass(deps, dry_run=True).selected]

    assert picked()[0] == first
    control.set_priority(str(config_file), third, "high")
    assert picked()[0] == third
    control.move(str(config_file), second, before=third)
    assert picked()[0] == second
    assert picked() == [second, third, first]


# ------------------------------------------------------------------------------- migration


def test_a_store_of_the_previous_version_keeps_its_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.store_migrations import m0012_ticket_place

    path = tmp_path / DB_NAME
    before = store_module.MIGRATIONS.index(m0012_ticket_place.STATEMENTS)
    rows = [(50, "2026-01-02"), (70, "2026-01-03"), (50, "2026-01-01"), (50, "2026-01-02")]
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        with Store(path).transaction() as db:
            for priority, day in rows:
                stamp = f"{day}T00:00:00.000000Z"
                db.execute(
                    "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                    " created_by, created_at, updated_at, after_json, overrides_json)"
                    " VALUES ('api', 't', '', '[]', ?, 'ready', 'x', ?, ?, '[]', '{}')",
                    (priority, stamp, stamp),
                )

    store = Store(path)

    tickets = store.list_tickets()
    assert [t.id for t in tickets] == [2, 3, 1, 4]  # priority, then age, then id
    assert {(t.place, t.priority_set_by, t.priority_set_at) for t in tickets} == {(0, None, None)}
    assert path.with_name(f"{DB_NAME}.bak-{before}").exists()
