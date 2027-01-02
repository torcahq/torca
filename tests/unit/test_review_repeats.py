"""REVIEW-REPEATS: a new review says which older one it repeats, and after_pass follows it."""

import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

import torca.store as store_module
from torca.control.queues import _hold_ups
from torca.core.intake import _prerequisite_reason
from torca.core.queue_idle import _counting, _unpassed, can_start
from torca.core.work_stuck import hold_up
from torca.model import ItemState
from torca.store import DB_NAME, BadRepeat, DependencyCycle, Store, UnknownPrerequisite
from torca.store_migrations import m0033_review_repeats


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME)


def add(store: Store, title: str = "t", project: str = "p", **kw: Any) -> int:
    ticket, _ = store.add_ticket(project=project, title=title, created_by="cli:x", **kw)
    return ticket.id


def review(store: Store, title: str = "review", **kw: Any) -> int:
    return add(store, title, delivers="review", **kw)


def finish(
    store: Store, ticket_id: int, verdict: str | None, state: ItemState = ItemState.DONE
) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))
        store.set_verdict(db, ticket_id, verdict)


def move(store: Store, ticket_id: int, state: ItemState) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))


def startable(store: Store) -> list[int]:
    return [t.id for t in store.list_tickets([ItemState.READY], unblocked=True)]


def reason(store: Store, waiting: int) -> tuple[str, str]:
    unmet = store.unmet_prerequisites()[waiting]
    code, _, text = _prerequisite_reason(unmet)
    return code, text


def test_a_passing_repeat_starts_the_waiting_ticket(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    finish(store, r1, "block")
    assert startable(store) == []
    r2 = review(store, "r2", repeats=r1)
    assert store.get_ticket(r2).repeats == r1  # type: ignore[union-attr]
    assert reason(store, waiting) == (
        "after_pass",
        f"waits for ticket {r2} to pass (it repeats {r1})",
    )
    finish(store, r2, "pass")
    assert startable(store) == [waiting]
    assert store.unfinished_prerequisites() == {}


def test_a_blocking_or_unfinished_repeat_keeps_it_waiting(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    finish(store, r1, "pass")
    assert startable(store) == [waiting]
    r2 = review(store, "r2", repeats=r1)
    assert waiting not in startable(store)  # a newer review that is not finished
    move(store, r2, ItemState.RUNNING)
    assert store.unfinished_prerequisites() == {waiting: [r1]}
    (unmet,) = store.unmet_prerequisites()[waiting]
    assert (unmet.prerequisite, unmet.counts, unmet.state) == (r1, r2, "running")
    finish(store, r2, "block")
    assert waiting not in startable(store)
    assert reason(store, waiting) == (
        "after_pass",
        f"waits for ticket {r2} to pass (it repeats {r1}); it said BLOCK",
    )
    # a cancelled repeat does not count: the first review counts again
    move(store, r2, ItemState.CANCELLED)
    assert startable(store) == [waiting]


def test_the_newest_of_a_chain_counts_also_through_others(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    r2 = review(store, "r2", repeats=r1)
    r3 = review(store, "r3", repeats=r2)
    r4 = review(store, "r4", repeats=r1)  # several repeat one
    for r, verdict in ((r1, "block"), (r2, "pass"), (r3, "block"), (r4, "pass")):
        finish(store, r, verdict)
    assert startable(store) == [waiting]  # r4 is the newest, and it passed
    finish(store, r3, "block", ItemState.DONE)
    move(store, r4, ItemState.CANCELLED)
    assert waiting not in startable(store)  # r3 is the newest now, and it blocked
    move(store, r3, ItemState.CANCELLED)
    assert startable(store) == [waiting]  # r2 passed
    (r3_row,) = [t for t in store.list_tickets() if t.id == r3]
    assert r3_row.repeats == r2


def test_the_newest_passing_chain_starts_it(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    r2 = review(store, "r2", repeats=r1)
    r3 = review(store, "r3", repeats=r2)
    finish(store, r1, "block")
    finish(store, r2, "block")
    finish(store, r3, "pass")
    assert startable(store) == [waiting]


def test_the_plain_after_of_the_first_review_stays(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    r2 = review(store, "r2", repeats=r1)
    finish(store, r2, "pass")
    assert waiting not in startable(store)  # r1 must be done as well
    assert store.unfinished_prerequisites() == {waiting: [r1]}
    finish(store, r1, "block")
    assert startable(store) == [waiting]


def test_two_independent_reviews_do_not_count_for_each_other(store: Store) -> None:
    ra = review(store, "a")
    rb = review(store, "b")
    waiting = add(store, "fix", after_pass=[ra, rb])
    ra2 = review(store, "a2", repeats=ra)
    finish(store, ra, "block")
    finish(store, rb, "block")
    finish(store, ra2, "pass")
    assert startable(store) == []
    assert store.unfinished_prerequisites() == {waiting: [rb]}
    rb2 = review(store, "b2", repeats=rb)
    finish(store, rb2, "pass")
    assert startable(store) == [waiting]


def test_without_a_repeat_nothing_changes(store: Store) -> None:
    r1 = review(store, "r1")
    other = review(store, "other")
    waiting = add(store, "fix", after_pass=[r1])
    finish(store, r1, "block")
    finish(store, other, "pass")
    assert startable(store) == []
    assert reason(store, waiting) == ("after_pass", f"waits for ticket {r1} to pass; it said BLOCK")


def test_a_started_ticket_is_not_stopped(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    finish(store, r1, "pass")
    move(store, waiting, ItemState.RUNNING)
    review(store, "r2", repeats=r1)  # only ready tickets wait
    assert store.unfinished_prerequisites() == {}
    assert store.get_ticket(waiting).state is ItemState.RUNNING  # type: ignore[union-attr]


def test_the_queries_of_a_pass_do_not_grow(store: Store) -> None:
    first = review(store, "r0")
    for n in range(40):
        add(store, f"w{n}", after_pass=[first])
    previous = first
    for n in range(30):
        previous = review(store, f"r{n + 1}", repeats=previous)
    counted: list[str] = []
    with store.read() as db:
        db.set_trace_callback(counted.append)
        store.unmet_prerequisites()
    # one statement: the walk is a recursive query, not a query per review
    assert len([s for s in counted if s.lstrip().upper().startswith("SELECT")]) <= 2
    assert len(store.counting_reviews([first])) == 1


def test_hold_up_follows_the_review_that_counts(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    finish(store, r1, "block")
    (root,) = hold_up(store.list_tickets(), {}).roots()
    assert (root.kind, root.ticket.id) == ("verdict", r1)
    r2 = review(store, "r2", repeats=r1)
    held = hold_up(store.list_tickets(), {})
    assert held.roots_of[waiting] == frozenset()  # r2 is ready: it waits for it, no person
    assert held.stuck() == []
    finish(store, r2, "block")
    held = hold_up(store.list_tickets(), {})
    (root,) = held.roots()
    assert (root.kind, root.ticket.id, root.what) == ("verdict", r2, "said BLOCK")
    finish(store, r2, "pass")
    assert hold_up(store.list_tickets(), {}).stuck() == []
    move(store, r2, ItemState.CANCELLED)  # r1 counts again, and it blocked
    (root,) = hold_up(store.list_tickets(), {}).roots()
    assert root.ticket.id == r1


def test_queue_show_proposes_a_repeat(store: Store) -> None:
    r1 = review(store, "r1")
    add(store, "fix", after_pass=[r1])
    finish(store, r1, "block")
    held = hold_up(store.list_tickets(), {})
    (line,) = _hold_ups(held, {i: "q" for i in held.ready}, "q")
    assert f"--repeats {r1}" in line.command
    assert "after_pass" not in line.command


def test_queue_idle_counts_the_review_that_counts(store: Store) -> None:
    r1 = review(store, "r1")
    waiting = add(store, "fix", after_pass=[r1])
    r2 = review(store, "r2", repeats=r1)
    finish(store, r1, "block")
    finish(store, r2, "pass")
    ticket = store.get_ticket(waiting)
    assert ticket is not None
    counting = _counting(store, [ticket])
    assert _unpassed(counting) == set()
    changed = {waiting: datetime(2026, 1, 1, tzinfo=UTC), r1: datetime(2026, 1, 2, tzinfo=UTC)}
    later = datetime(2026, 1, 3, tzinfo=UTC)
    newer = {r1: r2}
    assert can_start(ticket, changed, None, set(), newer) is None  # r2's time is not known
    assert can_start(ticket, {**changed, r2: later}, None, set(), newer) == later
    finish(store, r2, "block")
    assert _unpassed(_counting(store, [ticket])) == {r1}


def test_refused_repeats(store: Store) -> None:
    r1 = review(store, "r1", project="api")
    change = add(store, "change", project="api")
    with pytest.raises(BadRepeat, match="only a review can repeat"):
        add(store, "c", project="api", repeats=r1)
    with pytest.raises(BadRepeat, match="only a review can repeat"):
        add(store, "rep", project="api", delivers="report", repeats=r1)
    with pytest.raises(BadRepeat, match="not a review"):
        review(store, "x", project="api", repeats=change)
    with pytest.raises(BadRepeat, match="another repository"):
        review(store, "x", project="web", repeats=r1)
    with pytest.raises(UnknownPrerequisite):
        review(store, "x", project="api", repeats=999)
    with pytest.raises(UnknownPrerequisite):
        review(store, "x", project="api", repeats="nobody")
    with pytest.raises(DependencyCycle):
        review(store, "x", project="api", external_ref="me", repeats="me")
    assert len(store.list_tickets()) == 2


def test_a_repeat_cannot_wait_for_its_own_pass(store: Store) -> None:
    r1 = review(store, "r1")
    other = review(store, "other")
    waiting = add(store, "x", after_pass=[r1])
    last = add(store, "y", after=[waiting])
    finish(store, r1, "block")
    with pytest.raises(DependencyCycle, match="wait for itself"):
        review(store, "r2", repeats=r1, after_pass=[r1])
    r2 = review(store, "r2", repeats=r1, after=[r1], after_pass=[other])  # both are fine
    with pytest.raises(DependencyCycle, match="wait for itself"):
        review(store, "r3", repeats=r2, after_pass=[r1])
    for before in (waiting, last):  # directly, and through another ticket
        with pytest.raises(DependencyCycle, match=f"cannot come after ticket {waiting}"):
            review(store, "r3", repeats=r2, after=[before])
    assert len(store.list_tickets()) == 5


def test_a_repeat_can_come_after_work_that_is_past_waiting(store: Store) -> None:
    r1 = review(store, "r1")
    fix = add(store, "x", after_pass=[r1])
    finish(store, r1, "pass")
    move(store, fix, ItemState.IN_REVIEW)
    first = review(store, "r2", repeats=r1, after=[fix])
    move(store, fix, ItemState.DONE)
    finish(store, first, "pass")
    review(store, "r3", repeats=r1, after=[fix])
    assert len(startable(store)) == 1


def test_an_edit_cannot_close_a_loop_through_a_repeat(store: Store) -> None:
    r1 = review(store, "r1")
    work = add(store, "x")
    r2 = review(store, "r2", repeats=r1, after=[work])
    with store.transaction() as db:
        with pytest.raises(DependencyCycle, match=f"cannot come after ticket {r2}"):
            store.edit_after_pass(db, work, [r1])
        with pytest.raises(DependencyCycle, match="give itself"):
            store.edit_after_pass(db, r2, [r1])
        assert store.edit_prerequisites(db, work, [r1]) == [r1]  # done is enough: no loop


def test_a_repeat_by_external_ref(store: Store) -> None:
    r1 = review(store, "r1", external_ref="first")
    r2 = review(store, "r2", repeats="first")
    assert store.get_ticket(r2).repeats == r1  # type: ignore[union-attr]
    with store.read() as db:
        assert store.repeated_by(db, r1) == [r2]


def test_the_migration_adds_an_empty_column(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "old" / DB_NAME
    path.parent.mkdir()
    before = store_module.MIGRATIONS.index(m0033_review_repeats.STATEMENTS)
    assert before == len(store_module.MIGRATIONS) - 1
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        old = Store(path)
        first = add(old, "one", delivers="review")
    upgraded = Store(path)
    ticket = upgraded.get_ticket(first)
    assert ticket is not None
    assert ticket.repeats is None
    second = add(upgraded, "two", delivers="review", repeats=first)
    db = sqlite3.connect(path)
    try:
        assert db.execute("SELECT repeats FROM tickets WHERE id = ?", (second,)).fetchone() == (
            first,
        )
        names = {r[1] for r in db.execute("PRAGMA index_list(tickets)")}
        assert "tickets_repeats" in names
    finally:
        db.close()
