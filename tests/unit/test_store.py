"""The Bridge store: migrations, tickets, events, notification dedup."""

import json
import sqlite3
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

import torca.store as store_module
from torca.model import InvalidTransition, ItemState
from torca.redact import REDACTED, get_redactor
from torca.store import DB_NAME, Store, StoreError, Ticket

START = datetime(2026, 1, 1, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += timedelta(**delta)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(tmp_path: Path, clock: Clock) -> Store:
    return Store(tmp_path / DB_NAME, clock=clock)


@pytest.fixture(autouse=True)
def _clean_redactor() -> Iterator[None]:
    yield
    get_redactor().clear()


def add(store: Store, title: str = "Do it", **kwargs: Any) -> tuple[Ticket, bool]:
    return store.add_ticket(project="api", title=title, created_by="cli:octo-maintainer", **kwargs)


def get(store: Store, ticket_id: int) -> Ticket:
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    return ticket


def version_and_tables(path: Path) -> tuple[int, set[str]]:
    db = sqlite3.connect(path)
    try:
        version = db.execute("SELECT version FROM schema_version").fetchone()[0]
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master")}
    finally:
        db.close()
    return version, tables


def test_migrations_from_empty_and_old(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    latest = len(store_module.MIGRATIONS)
    wanted = {
        "tickets",
        "ticket_events",
        "events",
        "notifications",
        "tickets_state",
        "quota_windows",
    }

    empty = tmp_path / "empty" / DB_NAME
    empty.parent.mkdir()
    empty.touch()
    Store(empty)
    version, tables = version_and_tables(empty)
    assert (version, wanted <= tables) == (latest, True)
    assert not list(empty.parent.glob("*.bak-*"))

    old = tmp_path / "old" / DB_NAME
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:1])
        # Plain SQL: `add_ticket` writes columns that a version 1 file does not have.
        with Store(old).transaction() as db:
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at) VALUES ('api', 'from version 1', '', '[]',"
                " 50, 'ready', 'cli:octo-maintainer', '2026-01-01T00:00:00Z',"
                " '2026-01-01T00:00:00Z')"
            )
    assert version_and_tables(old)[0] == 1

    upgraded = Store(old)
    assert version_and_tables(old)[0] == latest
    assert wanted <= version_and_tables(old)[1]
    assert get(upgraded, 1).title == "from version 1"
    backup = old.with_name("torca.db.bak-1")
    version, tables = version_and_tables(backup)
    assert version == 1
    assert "tickets_state" not in tables
    Store(old)  # opening a current file makes no further copy
    assert [p.name for p in old.parent.glob("*.bak-*")] == ["torca.db.bak-1"]


def test_migration_adds_batch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / DB_NAME
    before = store_module.MIGRATIONS.index(("ALTER TABLE tickets ADD COLUMN batch TEXT",))
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        # Plain SQL: `add_ticket` writes the column that this file does not have yet.
        with Store(path).transaction() as db:
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at) VALUES ('api', 'older', '', '[]', 50,"
                " 'ready', 'cli:octo-maintainer', '2026-01-01T00:00:00Z',"
                " '2026-01-01T00:00:00Z')"
            )

    upgraded = Store(path)
    assert get(upgraded, 1).batch is None
    assert add(upgraded, batch="b-1")[0].batch == "b-1"
    backup = path.with_name(f"{DB_NAME}.bak-{before}")
    db = sqlite3.connect(backup)
    try:
        columns = {row[1] for row in db.execute("PRAGMA table_info(tickets)")}
    finally:
        db.close()
    assert "title" in columns
    assert "batch" not in columns


def test_migration_host_tokens(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.store_migrations import m0006_host_tokens

    path = tmp_path / DB_NAME
    before = store_module.MIGRATIONS.index(m0006_host_tokens.STATEMENTS)
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        Store(path)
    assert "host_tokens" not in version_and_tables(path)[1]

    upgraded = Store(path)
    version, tables = version_and_tables(path)
    assert (version, "host_tokens" in tables) == (len(store_module.MIGRATIONS), True)
    db = sqlite3.connect(path)
    try:
        columns = [row[1] for row in db.execute("PRAGMA table_info(host_tokens)")]
    finally:
        db.close()
    assert columns == [
        "id",
        "host",
        "prefix",
        "hash",
        "created_at",
        "created_by",
        "last_used_at",
        "revoked_at",
    ]
    row = upgraded.add_host_token("worker-1", "torca_h_AAAA", "scrypt$x", "cli:octo-maintainer")
    assert upgraded.find_host_token("torca_h_AAAA") == row
    with pytest.raises(sqlite3.IntegrityError):  # the prefix is unique
        upgraded.add_host_token("worker-2", "torca_h_AAAA", "scrypt$y", "cli:octo-maintainer")


def test_migration_agent_tokens(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A store of the version before gets the table; host tokens written in SQL stay."""
    from torca.store_migrations import m0030_agent_tokens

    path = tmp_path / DB_NAME
    before = store_module.MIGRATIONS.index(m0030_agent_tokens.STATEMENTS)
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        Store(path)
    assert "agent_tokens" not in version_and_tables(path)[1]
    db = sqlite3.connect(path)
    try:
        db.execute(
            "INSERT INTO host_tokens (host, prefix, hash, created_at, created_by)"
            " VALUES ('worker-1', 'torca_h_AAAA', 'scrypt$x', '2026-01-01T00:00:00Z', 'cli:x')"
        )
        db.commit()
    finally:
        db.close()

    upgraded = Store(path)
    version, tables = version_and_tables(path)
    assert (version, "agent_tokens" in tables) == (len(store_module.MIGRATIONS), True)
    db = sqlite3.connect(path)
    try:
        columns = [row[1] for row in db.execute("PRAGMA table_info(agent_tokens)")]
        hosts = db.execute("SELECT host, prefix FROM host_tokens").fetchall()
    finally:
        db.close()
    assert columns == [
        "id",
        "name",
        "prefix",
        "hash",
        "repos_json",
        "created_at",
        "created_by",
        "last_used_at",
        "revoked_at",
    ]
    assert hosts == [("worker-1", "torca_h_AAAA")]
    row = upgraded.add_agent_token("planner", "torca_a_AAAA", "scrypt$x", ["api"], "cli:x")
    assert upgraded.find_agent_token("torca_a_AAAA") == row
    assert row.repos == ("api",)
    with pytest.raises(sqlite3.IntegrityError):  # the prefix is unique
        upgraded.add_agent_token("other", "torca_a_AAAA", "scrypt$y", [], "cli:x")


def test_failed_migration_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / DB_NAME
    Store(path)
    latest = len(store_module.MIGRATIONS)
    broken = ("CREATE TABLE half (x)", "NOT SQL")
    monkeypatch.setattr(store_module, "MIGRATIONS", (*store_module.MIGRATIONS, broken))
    with pytest.raises(sqlite3.OperationalError):
        Store(path)
    version, tables = version_and_tables(path)
    assert version == latest
    assert "half" not in tables


def test_newer_schema_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / DB_NAME
    Store(path)
    monkeypatch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:1])
    with pytest.raises(StoreError, match="Upgrade torca"):
        Store(path)


def test_concurrent_first_open(tmp_path: Path) -> None:
    errors: list[Exception] = []
    barrier = threading.Barrier(6)

    def open_store() -> None:
        barrier.wait()
        try:
            Store(tmp_path / DB_NAME)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=open_store) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert version_and_tables(tmp_path / DB_NAME)[0] == len(store_module.MIGRATIONS)


def test_file_settings_and_location(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    store = Store.in_data_dir()
    assert store.path == tmp_path / "data" / "torca.db"
    with store.read() as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 5000


def test_external_ref_idempotent(store: Store) -> None:
    first, created = add(store, "one", external_ref="ws:a:s1", labels=["x"], priority=70)
    again, created_again = add(store, "changed", external_ref="ws:a:s1")
    assert (created, created_again) == (True, False)
    assert again == first
    assert (first.title, first.labels, first.priority) == ("one", ("x",), 70)
    assert first.created_by == "cli:octo-maintainer"
    assert first.state is ItemState.READY
    assert add(store)[0].id != add(store)[0].id  # no external_ref: always a new ticket


@pytest.mark.parametrize(
    "kwargs",
    [
        {"title": " "},
        {"priority": 101},
        {"external_ref": ""},
    ],
)
def test_add_ticket_refuses_bad_input(store: Store, kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="must"):
        add(store, **kwargs)
    assert store.list_tickets() == []


def test_events_dedup_and_redacted(store: Store) -> None:
    leak = "FAKE-secret-value-123"
    get_redactor().register(leak)
    token = "ghp_" + "FAKE" * 9
    data = {"log": f"used {leak}", "nested": [{"token": token}], "n": 3}
    assert store.append_event("job.finished", dedup_key="k1", job_key="j", ticket_id=7, data=data)
    assert not store.append_event("job.finished", dedup_key="k1", data={"other": 1})
    assert store.append_event("note")
    assert store.append_event("note")  # no key, no dedup

    events = store.list_events()
    assert [e.type for e in events] == ["job.finished", "note", "note"]
    assert events[0].data == {"log": f"used {REDACTED}", "nested": [{"token": REDACTED}], "n": 3}
    assert store.list_events(ticket_id=7) == events[:1]
    with store.read() as db:
        raw = json.dumps([r[0] for r in db.execute("SELECT data_json FROM events")])
    assert leak not in raw
    assert token not in raw


def test_ticket_events_dedup_and_redacted(store: Store) -> None:
    get_redactor().register("FAKE-secret-value-123")
    ticket = add(store)[0]
    assert store.add_ticket_event(
        ticket.id, "flag", body="GAP: FAKE-secret-value-123", dedup_key="f"
    )
    assert not store.add_ticket_event(ticket.id, "flag", body="again", dedup_key="f")
    assert [e.body for e in store.ticket_events(ticket.id)] == [f"GAP: {REDACTED}"]
    with pytest.raises(sqlite3.IntegrityError):
        store.add_ticket_event(999, "comment")


def test_set_result_counts_cost_once_per_key(store: Store) -> None:
    ticket = add(store)[0]
    assert store.set_result(ticket.id, dedup_key="r1", branch="torca/1/r1", cost_usd=0.5)
    assert not store.set_result(ticket.id, dedup_key="r1", branch="other", cost_usd=0.5)
    assert store.set_result(ticket.id, dedup_key="r2", cost_usd=0.25)
    assert store.set_result(ticket.id, dedup_key="r3")
    after = get(store, ticket.id)
    assert (after.branch, after.cost_usd) == ("torca/1/r1", 0.75)


def test_notify_cooldown(store: Store, clock: Clock) -> None:
    cooldown = timedelta(minutes=30)
    assert store.should_notify("blocked:1", cooldown, clock())
    assert store.should_notify("blocked:1", cooldown, clock())  # asking records nothing
    store.mark_notified("blocked:1", clock())
    clock.advance(minutes=29, seconds=59)
    assert not store.should_notify("blocked:1", cooldown, clock())
    assert store.should_notify("blocked:2", cooldown, clock())
    clock.advance(seconds=1)
    assert store.should_notify("blocked:1", cooldown, clock())
    store.mark_notified("blocked:1", clock())
    assert not store.should_notify("blocked:1", cooldown, clock())
    with store.read() as db:
        assert db.execute("SELECT count FROM notifications").fetchone()[0] == 2


def move(store: Store, ticket_id: int, to: ItemState) -> None:
    with store.transaction() as db:
        ticket = store.find_ticket(db, ticket_id)
        assert ticket is not None
        store.move(db, ticket, to)


def test_tickets_since_and_attention(store: Store, clock: Clock) -> None:
    quiet = add(store, "quiet")[0]
    flagged = add(store, "flagged")[0]
    blocked = add(store, "blocked")[0]
    clock.advance(hours=1)
    mark = clock()
    assert store.tickets_since(mark) == []

    for state in (ItemState.CLAIMED, ItemState.RUNNING, ItemState.BLOCKED):
        move(store, blocked.id, state)
    clock.advance(seconds=1)
    store.add_ticket_event(flagged.id, "flag", body="DECIDE: which one?")
    assert [t.id for t in store.tickets_since(mark)] == [blocked.id, flagged.id]
    offset = mark.astimezone(datetime.now().astimezone().tzinfo)
    assert store.tickets_since(offset) == store.tickets_since(mark)
    assert [t.id for t in store.tickets_since(START)] == [quiet.id, blocked.id, flagged.id]
    assert {t.id for t in store.tickets_needing_attention()} == {flagged.id, blocked.id}

    # A comment is not a state change; a state change clears the flag until a new one.
    store.add_ticket_event(flagged.id, "comment", body="seen")
    assert flagged.id in {t.id for t in store.tickets_needing_attention()}
    move(store, flagged.id, ItemState.CLAIMED)
    move(store, blocked.id, ItemState.READY)
    assert store.tickets_needing_attention() == []
    store.add_ticket_event(flagged.id, "flag", body="GAP: no test")
    assert [t.id for t in store.tickets_needing_attention()] == [flagged.id]


def test_list_tickets_per_project_window(store: Store, clock: Clock) -> None:
    def ticket(project: str, priority: int, **kw: Any) -> int:
        clock.advance(seconds=1)
        return store.add_ticket(
            project=project,
            title=project,
            created_by="cli:octo-maintainer",
            priority=priority,
            **kw,
        )[0].id

    busy = [ticket("api", 60) for _ in range(6)]
    web = [ticket("web", 50) for _ in range(3)]
    gate = ticket("cli", 90, state=ItemState.HELD)  # not done: holds what comes after it
    held = ticket("cli", 95, after=[gate])
    cli = ticket("cli", 40)
    every = [*busy, *web, cli]

    def ids(limit: int | None, per_project: bool = True) -> list[int]:
        found = store.list_tickets(
            [ItemState.READY], limit=limit, unblocked=True, per_project=per_project
        )
        return [t.id for t in found]

    # Below the limit (or without one) the same tickets in the same order as before.
    assert ids(None) == ids(None, per_project=False) == every
    assert ids(len(every)) == ids(100) == every
    # Above it: every project's best first, then the second best, ...; today's order kept.
    assert ids(1) == [busy[0]]
    assert ids(0) == []
    assert ids(2) == [busy[0], web[0]]
    assert ids(3) == [busy[0], web[0], cli]
    assert ids(5) == [busy[0], busy[1], web[0], web[1], cli]
    assert ids(8) == [*busy[:4], *web, cli]
    for limit in range(len(every) + 2):
        assert len(ids(limit)) == min(limit, len(every))
        assert held not in ids(limit)
    # Without per_project the plain first tickets overall, as before.
    assert ids(3, per_project=False) == busy[:3]


def test_move_follows_the_state_machine(store: Store) -> None:
    ticket = add(store)[0]
    with pytest.raises(InvalidTransition):
        move(store, ticket.id, ItemState.DONE)
    assert get(store, ticket.id).state is ItemState.READY
    assert store.ticket_events(ticket.id) == []
