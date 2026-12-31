"""AFTER-PASS: a ticket that starts only after a review says PASS."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca.core.queue_idle import can_start
from torca.core.work_stuck import hold_up
from torca.model import ItemState
from torca.store import DB_NAME, DependencyCycle, NotAReview, Store

NOW = datetime(2026, 12, 31, tzinfo=UTC)


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME)


def add(store: Store, title: str = "t", **kw: object) -> int:
    ticket, _ = store.add_ticket(project="p", title=title, created_by="cli:x", **kw)  # type: ignore[arg-type]
    return ticket.id


def finish(store: Store, ticket_id: int, verdict: str | None) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (ItemState.DONE.value, ticket_id))
        store.set_verdict(db, ticket_id, verdict)


def startable(store: Store) -> list[int]:
    return [t.id for t in store.list_tickets([ItemState.READY], unblocked=True)]


def test_a_pass_starts_the_waiting_ticket(store: Store) -> None:
    review = add(store, "review", delivers="review")
    waiting = add(store, "fix", after_pass=[review])
    assert startable(store) == [review]
    finish(store, review, "pass")
    assert startable(store) == [waiting]
    assert store.unfinished_prerequisites() == {}


@pytest.mark.parametrize("verdict", ["block", None])
def test_block_leaves_it_waiting_and_a_plain_after_starts(
    store: Store, verdict: str | None
) -> None:
    review = add(store, "review", delivers="review")
    strict = add(store, "strict", after_pass=[review])
    plain = add(store, "plain", after=[review])
    finish(store, review, verdict)
    assert startable(store) == [plain]
    assert store.unfinished_prerequisites() == {strict: [review]}
    (unmet,) = store.unmet_prerequisites()[strict]
    assert (unmet.must_pass, unmet.state, unmet.verdict) == (True, "done", verdict)


def test_hold_up_makes_the_block_a_root(store: Store) -> None:
    review = add(store, "review", delivers="review")
    strict = add(store, "strict", after_pass=[review])
    plain = add(store, "plain", after=[review])
    finish(store, review, "block")
    held = hold_up(store.list_tickets(), {})
    assert held.stuck() == [strict]
    assert held.roots_of[plain] == frozenset()
    (root,) = held.roots()
    assert (root.kind, root.ticket.id, root.behind, root.what) == (
        "verdict",
        review,
        1,
        "said BLOCK",
    )
    finish(store, review, None)
    (silent,) = hold_up(store.list_tickets(), {}).roots()
    assert silent.what == "gave no verdict"
    finish(store, review, "pass")
    assert hold_up(store.list_tickets(), {}).stuck() == []


def test_can_start_needs_the_pass(store: Store) -> None:
    review = add(store, "review", delivers="review")
    waiting = add(store, "fix", after_pass=[review])
    finish(store, review, "block")
    ticket = store.get_ticket(waiting)
    assert ticket is not None
    changed = {waiting: NOW, review: NOW}
    assert can_start(ticket, changed, None) == NOW
    assert can_start(ticket, changed, None, unpassed={review}) is None


def test_only_a_review_can_be_waited_for(store: Store) -> None:
    change = add(store, "change")
    with pytest.raises(NotAReview):
        add(store, "x", after_pass=[change])
    assert [t.title for t in store.list_tickets()] == ["change"]


def test_a_cycle_through_after_pass_is_refused(store: Store) -> None:
    review = add(store, "review", delivers="review")
    second = add(store, "second", delivers="review", after_pass=[review])
    with store.transaction() as db:
        with pytest.raises(DependencyCycle):
            store.edit_after_pass(db, review, [second])
        with pytest.raises(DependencyCycle):
            store.edit_prerequisites(db, review, [second])


def test_an_edit_cannot_drop_what_must_pass(store: Store) -> None:
    review = add(store, "review", delivers="review")
    other = add(store, "other")
    waiting = add(store, "fix", after_pass=[review])
    with store.transaction() as db:
        assert store.edit_prerequisites(db, waiting, [other]) == [other, review]
        store.edit_ticket(db, waiting, after=[other])
    ticket = store.get_ticket(waiting)
    assert ticket is not None
    assert (ticket.after, ticket.after_pass) == ((other, review), (review,))
    with store.transaction() as db:
        store.edit_ticket(db, waiting, after_pass=[])
    cleared = store.get_ticket(waiting)
    assert cleared is not None
    assert (cleared.after, cleared.after_pass) == ((other, review), ())
