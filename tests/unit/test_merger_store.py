"""The merger's tables, states and events (MERGER-STORE)."""

from __future__ import annotations

import itertools
import re
import sqlite3
from collections import deque
from dataclasses import replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

import pytest

import torca.store as store_module
from torca import backup, merger_store
from torca import restore as restore_module
from torca.cloud.allowlist import EVENT_FIELDS, allowed_event_data
from torca.core import gate, train
from torca.core.steps import landing_act, landing_detect
from torca.forges import merge_refusal
from torca.merger_model import (
    CAUSE_STARTS,
    CAUSE_TRANSITIONS,
    ENTRY_STARTS,
    ENTRY_TRANSITIONS,
    LANE_STARTS,
    LANE_TRANSITIONS,
    RUN_STARTS,
    RUN_TRANSITIONS,
    CauseClosedAs,
    CauseState,
    EntryKind,
    EntryState,
    InvalidStart,
    LaneState,
    MergerEventType,
    RunKind,
    RunState,
    dedup_key,
    protected_branch,
)
from torca.merger_store import (
    MAX_OUTPUT_TAIL,
    Cause,
    Entry,
    Lane,
    MergerEvent,
    MergerStoreError,
    Proof,
    Run,
    StaleRowError,
)
from torca.model import InvalidTransition, Transition
from torca.store import DB_NAME, MIGRATIONS, Store, StoreError

NOW = datetime(2026, 12, 21, 14, 2, tzinfo=UTC)
SHA = "3f9c2e1" + "0" * 33
_counter = itertools.count()


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME, clock=lambda: NOW)


def _event(what: MergerEventType = MergerEventType.SEEN) -> MergerEvent:
    return MergerEvent(what, discriminator=str(next(_counter)))


def _lane(state: LaneState = LaneState.UNTESTED) -> Lane:
    return Lane(project="app", state=state, head_sha=SHA)


def _entry(state: EntryState = EntryState.WAITING, number: int = 7) -> Entry:
    return Entry(
        project="app",
        pr_number=number,
        pr_url=f"https://github.com/example-org/app/pull/{number}",
        title="Add CSV export",
        author="octo",
        kind=EntryKind.WORK,
        head_branch=f"torca/{number}-csv/r1",
        head_sha=SHA,
        base="develop",
        state=state,
        first_seen_at=NOW,
        ticket_id=42,
    )


def _run(state: RunState = RunState.QUEUED) -> Run:
    return Run(project="app", kind=RunKind.HEAD, sha=SHA, state=state, queued_at=NOW)


def _cause(state: CauseState = CauseState.OPEN) -> Cause:
    return Cause(project="app", signature="sig-1", state=state, opened_at=NOW)


def _in_state[R: (Lane, Entry, Run, Cause)](row: R, state: StrEnum) -> R:
    if isinstance(row, Cause):
        closed = state is CauseState.CLOSED
        return replace(
            row,
            state=CauseState(state),
            closed_as=CauseClosedAs.BY_PERSON if closed else None,
            closed_at=NOW if closed else None,
        )
    return replace(row, state=state)  # type: ignore[arg-type]


def _path[S: StrEnum](starts: frozenset[S], rows: tuple[Transition[S], ...], goal: S) -> list[S]:
    """The states from a start state to ``goal`` along allowed edges (start included)."""
    queue: deque[list[S]] = deque([s] for s in sorted(starts))
    seen = set(starts)
    while queue:
        path = queue.popleft()
        if path[-1] == goal:
            return path
        for row in rows:
            if row.src == path[-1] and row.dst not in seen:
                seen.add(row.dst)
                queue.append([*path, row.dst])
    raise AssertionError(f"{goal} cannot be reached")


TABLES: dict[str, tuple[Any, Any, Any, Any]] = {
    "lane": (LANE_STARTS, LANE_TRANSITIONS, _lane, merger_store.save_lane),
    "entry": (ENTRY_STARTS, ENTRY_TRANSITIONS, _entry, merger_store.save_entry),
    "run": (RUN_STARTS, RUN_TRANSITIONS, _run, merger_store.save_run),
    "cause": (CAUSE_STARTS, CAUSE_TRANSITIONS, _cause, merger_store.save_cause),
}
EDGES = [
    pytest.param(table, row, id=f"{table}:{row.id}:{row.src}->{row.dst}")
    for table, (_, rows, _, _) in TABLES.items()
    for row in rows
]


def _walk(store: Store, table: str, states: list[StrEnum]):
    _, _, make, save = TABLES[table]
    saved = save(store, _in_state(make(), states[0]), _event())
    for state in states[1:]:
        row, event = _in_state(saved.row, state), _event()
        if state is EntryState.MERGED:  # from any state but merging: a merge by hand
            row = replace(row, merge_sha=SHA)
            event = replace(event, data={"by": "person"})
        saved = save(store, row, event)
        assert saved.written
    return saved.row


@pytest.mark.parametrize(("table", "edge"), EDGES)
def test_every_allowed_transition_is_written_with_its_event(
    store: Store, table: str, edge: Transition[StrEnum]
) -> None:
    starts, rows, _, _ = TABLES[table]
    row = _walk(store, table, [*_path(starts, rows, edge.src), edge.dst])
    assert row.state == edge.dst
    events = store.list_events()
    assert events[-1].id == row.event_id
    assert events[-1].data["state"] == edge.dst.value
    assert events[-1].data["from"] == edge.src.value


REFUSED = {
    "lane": (LaneState.GREEN, LaneState.RED),
    "entry": (EntryState.WAITING, EntryState.LANDED),
    "run": (RunState.PASSED, RunState.FAILED),
    "cause": (CauseState.CLOSED, CauseState.OPEN),
}


@pytest.mark.parametrize("table", TABLES)
def test_a_refused_transition_writes_nothing(store: Store, table: str) -> None:
    starts, rows, _, save = TABLES[table]
    src, dst = REFUSED[table]
    assert not any(r.src == src and r.dst == dst for r in rows)
    row = _walk(store, table, _path(starts, rows, src))
    before = store.list_events()
    with pytest.raises(InvalidTransition, match=f"no transition from '{src}' to '{dst}'"):
        save(store, _in_state(row, dst), _event())
    assert store.list_events() == before


@pytest.mark.parametrize("table", TABLES)
def test_a_new_row_starts_in_a_start_state(store: Store, table: str) -> None:
    starts, _, make, save = TABLES[table]
    other = next(s for s in type(next(iter(starts))) if s not in starts)
    with pytest.raises(InvalidStart):
        save(store, _in_state(make(), other), _event())
    assert store.list_events() == []


BY_HAND = MergerEvent(MergerEventType.MERGED, discriminator="by-hand", data={"by": "person"})


@pytest.mark.parametrize("state", ["waiting", "ready", "conflict", "held"])
def test_a_merge_by_hand_is_recorded_and_nothing_else_skips_merging(
    store: Store, state: str
) -> None:
    entry = _walk(store, "entry", _path(ENTRY_STARTS, ENTRY_TRANSITIONS, EntryState(state)))
    merged = replace(entry, state=EntryState.MERGED, merge_sha=SHA, merged_at=NOW)
    before = store.list_events()
    with pytest.raises(MergerStoreError, match="merged without merging"):
        merger_store.save_entry(store, merged, _event(MergerEventType.MERGED))
    with pytest.raises(MergerStoreError, match="merged without merging"):
        merger_store.save_entry(store, replace(merged, merge_sha=None), BY_HAND)
    for base, never in (("main", []), ("develop", ["dev*"])):
        with pytest.raises(MergerStoreError, match="record it as closed"):
            merger_store.save_entry(store, replace(merged, base=base), BY_HAND, never)
    assert store.list_events() == before
    assert merger_store.save_entry(store, merged, BY_HAND).written
    assert store.list_events()[-1].data["by"] == "person"


def test_nothing_merged_is_ever_merged_again() -> None:
    after = {EntryState.MERGED}
    while more := {r.dst for r in ENTRY_TRANSITIONS if r.src in after} - after:
        after |= more
    assert after.isdisjoint({EntryState.WAITING, EntryState.READY, EntryState.MERGING})


def test_the_same_state_again_is_not_a_transition(store: Store) -> None:
    lane = merger_store.save_lane(store, _lane(), _event()).row
    again = merger_store.save_lane(store, replace(lane, head_sha="a" * 40), _event()).row
    assert again.head_sha == "a" * 40
    assert again.event_id != lane.event_id


# ---------------------------------------------------------------------- row and event together


def test_a_row_without_its_event_cannot_be_stored(store: Store) -> None:
    with store.transaction() as db, pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO merger_lanes (project, state, updated_at, event_id)"
            " VALUES ('app', 'green', '2026-12-21T14:02:00.000000Z', 999)"
        )
    with store.transaction() as db, pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO merger_lanes (project, state, updated_at)"
            " VALUES ('app', 'green', '2026-12-21T14:02:00.000000Z')"
        )
    assert merger_store.lanes(store) == []


def test_a_failed_row_write_takes_its_event_back(store: Store) -> None:
    merger_store.save_entry(store, _entry(), _event())
    # A second row for the same pull request breaks UNIQUE (project, pr_number).
    with pytest.raises(sqlite3.IntegrityError):
        merger_store.save_entry(store, _entry(), _event())
    assert len(store.list_events()) == 1


def test_a_repeated_change_writes_nothing(store: Store) -> None:
    event = MergerEvent(MergerEventType.SEEN, discriminator="7")
    first = merger_store.save_entry(store, _entry(), event)
    second = merger_store.save_entry(store, _entry(), event)
    assert first.written
    assert not second.written
    assert second.row == first.row
    entry = first.row
    ready = MergerEvent(MergerEventType.READY, discriminator=SHA[:12])
    merger_store.save_entry(store, replace(entry, state=EntryState.READY), ready)
    stale = merger_store.save_entry(
        store, replace(entry, state=EntryState.READY, reason="other"), ready
    )
    assert not stale.written
    assert stale.row.reason == ""
    assert len(store.list_events()) == 2


def test_event_type_key_and_ticket(store: Store) -> None:
    entry = merger_store.save_entry(
        store, _entry(), MergerEvent(MergerEventType.SEEN, discriminator="7")
    ).row
    (event,) = store.list_events()
    assert event.type == "merger.seen"
    assert event.ticket_id == 42
    assert event.dedup_key == dedup_key("app", "pr:7", MergerEventType.SEEN, "7")
    assert event.dedup_key == "merger:app:pr:7:seen:7"
    assert event.data["pr_number"] == 7
    assert event.id == entry.event_id


def test_several_rows_in_one_transaction(store: Store) -> None:
    with store.transaction() as db:
        run = merger_store.write_run(store, db, _run(), _event()).row
        cause = merger_store.write_cause(
            store, db, replace(_cause(), first_run_id=run.id), _event()
        ).row
    assert merger_store.get_cause(store, cause.id or 0) == cause

    def fails_after_the_write() -> None:
        with store.transaction() as db:
            merger_store.write_lane(store, db, _lane(), _event())
            raise RuntimeError

    with pytest.raises(RuntimeError):
        fails_after_the_write()
    assert merger_store.get_lane(store, "app") is None
    assert len(store.list_events()) == 2


# ------------------------------------------------------------------------------- reads, text


def test_rows_read_back_as_written(store: Store) -> None:
    proof = Proof(
        job_key="torca:i:t:1:r1", commit=SHA, commands_digest="d1", passed=2, host="h1", at=NOW
    )
    entry = merger_store.save_entry(store, replace(_entry(), proof=proof), _event()).row
    assert merger_store.get_entry(store, entry.id or 0) == entry
    assert merger_store.entry_by_pr(store, "app", 7) == entry
    assert merger_store.entries(store, "app", [EntryState.READY]) == []
    assert merger_store.entries(store, "app") == [entry]
    run = merger_store.save_run(
        store, replace(_run(), job_key="k", failing=("t1", "t2"), output_tail="ok"), _event()
    ).row
    assert merger_store.run_by_job_key(store, "k") == run
    assert merger_store.runs(store, "app", [RunState.QUEUED]) == [run]
    cause = merger_store.save_cause(store, _cause(), _event()).row
    assert merger_store.open_cause(store, "app", "sig-1") == cause
    assert merger_store.causes(store, "app", open_only=True) == [cause]
    lane = merger_store.save_lane(store, _lane(), _event()).row
    assert merger_store.lanes(store) == [lane]


def test_outside_text_is_redacted_and_cut(store: Store) -> None:
    token = "ghp_" + "A1b2C3d4" * 5
    entry = merger_store.save_entry(
        store, replace(_entry(), title=f"x {token} " + "y" * 400), _event()
    ).row
    assert token not in entry.title
    assert len(entry.title) <= merger_store.MAX_TITLE
    assert token not in str(store.list_events()[-1].data)
    run = merger_store.save_run(
        store,
        replace(_run(), output_tail=f"{token}\n" + "é" * 9000 + "end", failing=("t",) * 80),
        _event(),
    ).row
    assert run.output_tail is not None
    assert run.output_tail.endswith("end")
    assert len(run.output_tail.encode()) <= MAX_OUTPUT_TAIL
    assert run.failing is not None
    assert len(run.failing) == merger_store.MAX_FAILING


def test_a_merge_into_a_protected_branch_is_refused(store: Store) -> None:
    entry = merger_store.save_entry(store, replace(_entry(), base="main"), _event()).row
    entry = merger_store.save_entry(store, replace(entry, state=EntryState.READY), _event()).row
    with pytest.raises(MergerStoreError, match="never merges into 'main'"):
        merger_store.save_entry(store, replace(entry, state=EntryState.MERGING), _event())


def test_a_merge_into_an_added_branch_is_refused(store: Store) -> None:
    entry = merger_store.save_entry(store, _entry(), _event()).row
    entry = merger_store.save_entry(store, replace(entry, state=EntryState.READY), _event()).row
    merging = replace(entry, state=EntryState.MERGING)
    with pytest.raises(MergerStoreError, match="never merges into 'develop'"):
        merger_store.save_entry(store, merging, _event(), never=["dev*"])
    assert merge_refusal("develop", "develop", ["Develop"]) is not None
    assert merge_refusal("develop", "develop") is None


@pytest.mark.parametrize(
    ("branch", "hit"),
    [
        ("main", "main"),
        ("refs/heads/master", "master"),
        ("release/1.5", "release/*"),
        ("production", "production"),
        ("develop", None),
        ("Main", "main"),
        (" main ", "main"),
        ("Release/2", "release/*"),
        ("mainline", None),
    ],
)
def test_protected_branch(branch: str, hit: str | None) -> None:
    assert protected_branch(branch) == hit
    assert protected_branch("staging", ["stag*"]) == "stag*"


def test_a_closed_cause_needs_how(store: Store) -> None:
    cause = merger_store.save_cause(store, _cause(), _event()).row
    with pytest.raises(MergerStoreError, match="closed_as"):
        merger_store.save_cause(store, replace(cause, state=CauseState.CLOSED), _event())
    # A new cause with the same signature may open once the first is closed.
    merger_store.save_cause(store, _in_state(cause, CauseState.CLOSED), _event())
    again = merger_store.save_cause(store, _cause(), _event()).row
    assert again.id != cause.id


def test_every_merger_event_type_is_in_the_allowlist() -> None:
    data = {
        "state": "red",
        "pr_url": "https://github.com/example-org/app/pull/1",
        "output_tail": "x",
    }
    for what in MergerEventType:
        assert ("events", what.type) in EVENT_FIELDS
        assert allowed_event_data("events", what.type, data, ["state"]) == {"state": "red"}
        shared = allowed_event_data("events", what.type, data, ["state", "tickets"])
        assert shared is not None
        assert "output_tail" not in shared


# --------------------------------------------------------------------- migration and backup


def test_the_previous_store_migrates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.store_migrations import m0016_merger

    path = tmp_path / DB_NAME
    previous = MIGRATIONS.index(m0016_merger.STATEMENTS)
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        old = Store(path, clock=lambda: NOW)
        # Plain SQL: today's add_ticket writes columns that later migrations add.
        with old.transaction() as db:
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at, after_json, overrides_json)"
                " VALUES ('app', 't', '', '[]', 50, 'ready', 'cli:octo',"
                " '2026-06-01T12:00:00.000000Z', '2026-06-01T12:00:00.000000Z', '[]', '{}')"
            )
        with old.read() as db, pytest.raises(sqlite3.OperationalError):
            db.execute("SELECT * FROM merger_lanes")
    new = Store(path, clock=lambda: NOW)
    assert path.with_name(f"{DB_NAME}.bak-{previous}").is_file()
    with new.read() as db:
        assert Store._version(db) == len(MIGRATIONS)
    assert len(new.list_tickets()) == 1
    assert merger_store.lanes(new) == []
    merger_store.save_lane(new, _lane(), _event())


def test_an_older_torca_refuses_this_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.store_migrations import m0016_merger

    path = tmp_path / DB_NAME
    Store(path)
    monkeypatch.setattr(
        store_module, "MIGRATIONS", MIGRATIONS[: MIGRATIONS.index(m0016_merger.STATEMENTS)]
    )
    with pytest.raises(StoreError, match="Upgrade torca"):
        Store(path)


def test_backup_and_restore_keep_the_rows(store: Store, tmp_path: Path) -> None:
    lane = merger_store.save_lane(store, _lane(), _event()).row
    entry = merger_store.save_entry(store, _entry(), _event()).row
    run = merger_store.save_run(store, _run(), _event()).row
    cause = merger_store.save_cause(store, _cause(), _event()).row
    data = store.path.parent
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    folder, _ = backup.create_backup(data, config_dir, target=tmp_path / "backups")
    merger_store.save_entry(store, replace(entry, state=EntryState.CLOSED), _event())
    merger_store.save_lane(store, replace(lane, state=LaneState.TESTING), _event())
    restore_module.restore(restore_module.check(folder, data))
    restored = Store(store.path, clock=store.clock)
    assert merger_store.get_lane(restored, "app") == merger_store.get_lane(store, "app")
    assert merger_store.get_lane(restored, "app").state is LaneState.UNTESTED  # type: ignore[union-attr]
    assert merger_store.get_entry(restored, entry.id or 0) == entry
    assert merger_store.get_run(restored, run.id or 0) == run
    assert merger_store.get_cause(restored, cause.id or 0) == cause


def test_a_pass_never_undoes_a_pause_a_person_set_meanwhile(store: Store) -> None:
    seen = merger_store.save_lane(store, _lane(), _event()).row  # the pass reads the lane
    paused = replace(seen, paused=True, paused_by="cli:octo", paused_at=NOW)
    merger_store.save_lane(store, paused, _event(MergerEventType.PAUSED))  # a person pauses it
    events = len(store.list_events())
    with pytest.raises(StaleRowError, match="read it again"):
        merger_store.save_lane(store, replace(seen, state=LaneState.GREEN), _event())
    now = merger_store.get_lane(store, "app")
    assert now is not None
    assert (now.paused, now.state) == (True, LaneState.UNTESTED)
    assert len(store.list_events()) == events  # the refused write left no event either
    # read again, it goes on and keeps the pause
    merger_store.save_lane(store, replace(now, state=LaneState.GREEN), _event())
    again = merger_store.get_lane(store, "app")
    assert again is not None
    assert (again.paused, again.state) == (True, LaneState.GREEN)


@pytest.mark.parametrize("kind", ["entry", "run", "cause"])
def test_an_old_copy_is_refused_for_every_row(store: Store, kind: str) -> None:
    if kind == "entry":
        first = merger_store.save_entry(store, _entry(), _event()).row
        merger_store.save_entry(store, replace(first, reason="waits"), _event())
        with pytest.raises(StaleRowError):
            merger_store.save_entry(store, replace(first, reason="other"), _event())
    elif kind == "run":
        run = merger_store.save_run(store, _run(), _event()).row
        merger_store.save_run(store, replace(run, host="w1"), _event())
        with pytest.raises(StaleRowError):
            merger_store.save_run(store, replace(run, host="w2"), _event())
    else:
        cause = merger_store.save_cause(store, _cause(), _event()).row
        merger_store.save_cause(store, replace(cause, fix_attempts=1), _event())
        with pytest.raises(StaleRowError):
            merger_store.save_cause(store, replace(cause, fix_attempts=2), _event())


def test_the_same_change_from_an_old_copy_is_a_repeat_not_an_error(store: Store) -> None:
    first = merger_store.save_entry(store, _entry(), _event()).row
    event = _event(MergerEventType.READY)
    ready = replace(first, state=EntryState.READY)
    assert merger_store.save_entry(store, ready, event).written
    assert not merger_store.save_entry(store, ready, event).written
    # also when the row has moved on since: a pass that repeats its work after a crash
    now = merger_store.get_entry(store, first.id or 0)
    assert now is not None
    merging = merger_store.save_entry(store, replace(now, state=EntryState.MERGING), _event()).row
    again = merger_store.save_entry(store, ready, event)
    assert (again.written, again.row) == (False, merging)


def test_a_new_cause_repeated_after_it_closed_is_a_repeat(store: Store) -> None:
    event = MergerEvent(MergerEventType.CAUSE_OPENED, discriminator="run-1")
    cause = merger_store.save_cause(store, _cause(), event).row
    closed = merger_store.save_cause(store, _in_state(cause, CauseState.CLOSED), _event()).row
    again = merger_store.save_cause(store, _cause(), event)
    assert (again.written, again.row) == (False, closed)


def test_every_gate_and_landing_event_type_is_in_the_allowlist() -> None:
    types = {
        value
        for module in (gate, train, landing_act, landing_detect)
        for name, value in vars(module).items()
        if name.isupper() and isinstance(value, str) and re.fullmatch(r"(gate|landing)\.\w+", value)
    }
    assert len(types) >= 19
    assert types <= {type_ for table, type_ in EVENT_FIELDS if table == "events"}
    data = {"branch": "b", "pr_url": "u", "detail": "output", "previous_attempt": {}, "repo": "r"}
    for type_ in types:
        assert allowed_event_data("events", type_, data, ["state"]) == {}
        sent = allowed_event_data("events", type_, data, ["state", "tickets"])
        assert sent is not None
        assert sent.keys() <= {"branch", "pr_url"}


def test_outside_text_is_stored_without_control_characters(store: Store) -> None:
    row = merger_store.save_entry(store, replace(_entry(), title="a\x1b[31m b\n c"), _event()).row
    assert row.title == "a[31m b c"
