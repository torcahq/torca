"""PERF-TICKET-EVENTS: the events of one ticket use an index; ``ticket list`` makes a fixed number
of queries."""

import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import torca.store as store_module
from torca.control import tickets as control
from torca.model import ItemState
from torca.store import DB_NAME, MIGRATIONS, Store, StoreError
from torca.store_migrations import m0020_events_ticket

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


def _schema(path: Path) -> list[tuple[str, str | None]]:
    db = sqlite3.connect(path)
    try:
        return db.execute("SELECT name, sql FROM sqlite_master ORDER BY name").fetchall()
    finally:
        db.close()


def _plan(db: sqlite3.Connection, query: str, params: tuple[object, ...]) -> str:
    return " | ".join(row[3] for row in db.execute(f"EXPLAIN QUERY PLAN {query}", params))


def test_events_of_one_ticket_use_the_index(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    for n in range(50):
        store.append_event("job.finished", ticket_id=n % 5)
    store.append_event("note")
    seen: list[str] = []
    original = store._connect

    def traced() -> sqlite3.Connection:
        db = original()
        db.set_trace_callback(seen.append)
        return db

    store._connect = traced  # type: ignore[method-assign]
    one = store.list_events(ticket_id=3)
    every = store.list_events()

    assert [e.id for e in one] == [e.id for e in every if e.ticket_id == 3]
    assert [e.id for e in every] == sorted(e.id for e in every)
    assert len(every) == 51
    query = next(s for s in seen if "FROM events WHERE" in s)
    with store.read() as db:
        plan = _plan(db, query, ())
    assert "events_ticket" in plan, plan
    assert "SCAN events" not in plan, plan
    assert "TEMP B-TREE" not in plan, plan


def test_flag_events_of_tickets_use_an_index(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    with store.read() as db:
        plan = _plan(
            db,
            "SELECT * FROM ticket_events WHERE ticket_id IN (SELECT value FROM json_each(?))"
            " AND (kind IN ('flag', 'claim') OR json_type(data_json, '$.to') IS NOT NULL)"
            " ORDER BY id",
            ("[1, 2]",),
        )
    assert "SCAN ticket_events" not in plan, plan


def test_migration_from_the_previous_schema_with_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old = tmp_path / "old" / DB_NAME
    with monkeypatch.context() as patched:
        # The schema before m0020; later migrations add columns that today's add_ticket writes.
        previous = MIGRATIONS.index(m0020_events_ticket.STATEMENTS)
        patched.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        before = Store(old)
        with before.transaction() as db:
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at, after_json, overrides_json)"
                " VALUES ('api', 't', '', '[]', 50, 'ready', 'cli:a',"
                " '2026-06-01T12:00:00.000000Z', '2026-06-01T12:00:00.000000Z', '[]', '{}')"
            )
        ticket = SimpleNamespace(id=1)
        before.append_event("job.finished", ticket_id=ticket.id, data={"n": 1})
        before.append_event("note")
        # A read-only torca of the next version refuses a store of the previous one.
    with pytest.raises(StoreError, match="schema version"):
        Store(old, read_only=True)

    migrated = Store(old)

    fresh = tmp_path / "fresh" / DB_NAME
    Store(fresh)
    assert _schema(old) == _schema(fresh)
    assert [e.type for e in migrated.list_events(ticket.id)] == ["job.finished"]
    assert [e.type for e in migrated.list_events()] == ["job.finished", "note"]
    assert Store(old, read_only=True).list_events(ticket.id)[0].data == {"n": 1}


def _move(store: Store, ticket_id: int, to: ItemState) -> None:
    with store.transaction() as db:
        ticket = store.find_ticket(db, ticket_id)
        assert ticket is not None
        store.move(db, ticket, to)


def _fill(store: Store, count: int) -> None:
    """Tickets in several states with flags before and after state changes and claims."""
    for n in range(count):
        held = n % 3 == 0
        ticket = store.add_ticket(
            project=("api", "web")[n % 2],
            title=f"t{n}",
            created_by="cli:a",
            priority=n % 7,
            state=ItemState.HELD if held else ItemState.READY,
        )[0]
        store.add_ticket_event(ticket.id, "flag", body=f"old {n}")
        store.add_ticket_event(ticket.id, "comment", body="talk", data={"x": 1})
        if n % 4 == 1 and not held:
            for to in (ItemState.CLAIMED, ItemState.RUNNING):
                _move(store, ticket.id, to)
            store.add_ticket_event(ticket.id, "claim", data={"run": 1})
            store.add_ticket_event(ticket.id, "flag", body=f"run {n}")
            _move(store, ticket.id, ItemState.BLOCKED)
        if n % 5 == 2:
            store.add_ticket_event(ticket.id, "flag", body=f"new {n}")
            # Data with a `to` counts as a change of state whatever the kind.
            store.add_ticket_event(ticket.id, "link", data={"to": None})
            store.add_ticket_event(ticket.id, "flag", body=f"after link {n}")


def _one_by_one(store: Store, tickets: list[control.TicketView]) -> list[list[str]]:
    return [control._current_flags(t.state, store.ticket_events(t.id)) for t in tickets]


FILTERS: list[dict[str, Any]] = [
    {},
    {"states": (ItemState.BLOCKED,)},
    {"states": (ItemState.HELD, ItemState.READY), "project": "web"},
    {"attention": True},
]


def test_list_makes_the_same_number_of_queries_for_10_and_200(
    config_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    counts: dict[int, list[int]] = {}
    original = Store._connect
    for count in (10, 200):
        monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / f"data{count}"))
        store = Store.in_data_dir()
        _fill(store, count)
        for filters in FILTERS:
            seen: list[str] = []

            def traced(self: Store, seen: list[str] = seen) -> sqlite3.Connection:
                db = original(self)
                db.set_trace_callback(seen.append)
                return db

            with monkeypatch.context() as patched:
                patched.setattr(Store, "_connect", traced)
                view = control.list_tickets(str(config_file), **filters)
            counts.setdefault(count, []).append(
                sum(1 for s in seen if not s.lstrip().upper().startswith("PRAGMA"))
            )
            assert view.tickets, filters
            assert [t.flags for t in view.tickets] == _one_by_one(store, view.tickets)
            assert any(t.flags for t in view.tickets), filters
    assert counts[10] == counts[200]


def test_list_filters_keep_the_order_and_fields(config_file: Path) -> None:
    store = Store.in_data_dir()
    _fill(store, 30)
    every = control.list_tickets(str(config_file)).tickets
    for states in [(ItemState.READY,), (ItemState.BLOCKED, ItemState.HELD)]:
        got = control.list_tickets(str(config_file), states=states, project="api").tickets
        assert got == [t for t in every if t.state in states and t.project == "api"]


def test_flag_events_of_many_tickets_in_one_statement(tmp_path: Path) -> None:
    # More tickets than SQLite's old limit of 999 variables in one statement.
    store = Store(tmp_path / DB_NAME)
    with store.transaction() as db:
        db.executemany(
            "INSERT INTO tickets (project, repo, title, body, labels_json, priority, state,"
            " created_by, created_at, updated_at) VALUES ('api', '', 't', '', '[]', 1, 'ready',"
            " 'cli:a', '2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z')",
            [()] * 1500,
        )
    ids = [t.id for t in store.list_tickets()]
    store.add_ticket_event(ids[-1], "flag", body="last")
    assert {k: [e.body for e in v] for k, v in store.flag_events(ids).items()} == {
        ids[-1]: ["last"]
    }
