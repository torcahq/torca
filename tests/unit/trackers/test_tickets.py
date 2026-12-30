"""torca tickets as a TrackerAdapter."""

import sqlite3
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import pytest

from torca.config.secrets import SecretResolver
from torca.contracts.parts import ItemRef
from torca.model import ItemState
from torca.plugins import (
    TrackerAdapter,
    TrackerError,
    TrackerUnavailable,
    WorkItem,
    load,
)
from torca.store import DB_NAME, Store
from torca.trackers import tickets as tickets_module
from torca.trackers.tickets import TicketsTracker


@pytest.fixture
def tracker(tmp_path: Path) -> TicketsTracker:
    return TicketsTracker(store=Store(tmp_path / DB_NAME))


def add(tracker: TicketsTracker, title: str = "Do it", **kwargs: Any) -> WorkItem:
    ticket = tracker.store.add_ticket(
        project="api", title=title, created_by="cli:octo-maintainer", **kwargs
    )[0]
    item = tracker.get(ItemRef(tracker="tickets", id=str(ticket.id)))
    assert item is not None
    return item


def now(tracker: TicketsTracker, item: WorkItem) -> WorkItem:
    found = tracker.get(item.ref)
    assert found is not None
    return found


def running(tracker: TicketsTracker, item: WorkItem, claim_id: str = "c1") -> None:
    assert tracker.claim(item, claim_id, now(tracker, item).next_run).ok
    tracker.set_state(item.ref, ItemState.RUNNING)


def kinds(tracker: TicketsTracker, item: WorkItem) -> list[str]:
    return [e.kind for e in tracker.store.ticket_events(int(item.ref.id))]


def ready_ids(tracker: TicketsTracker) -> list[str]:
    return [i.ref.id for i in tracker.list_ready(100)]


def claim_is_idempotent(t: TicketsTracker) -> None:
    item = add(t)
    assert t.claim(item, "c1", 1).ok
    assert t.claim(item, "c1", 1).ok
    assert kinds(t, item) == ["claim"]
    assert t.confirm_claim(item.ref, "c1")
    after = now(t, item)
    assert (after.state, after.runs, after.extra["claim_id"]) == (ItemState.CLAIMED, 1, "c1")
    assert [i.ref for i in t.list_claimed()] == [item.ref]


def second_claim_loses(t: TicketsTracker) -> None:
    item = add(t)
    assert t.claim(item, "c1", 1).ok
    lost = t.claim(item, "c2", 2)
    assert (lost.ok, lost.reason) == (False, "already claimed")
    assert not t.confirm_claim(item.ref, "c2")
    assert t.confirm_claim(item.ref, "c1")


def released_claim_and_old_run_are_refused(t: TicketsTracker) -> None:
    item = add(t)
    assert t.claim(item, "c1", 1).ok
    t.release(item.ref, "c1", "ready", "submit failed", "none")
    assert t.claim(item, "c1", 2).reason == "claim id already used"
    assert t.claim(item, "c2", 1).reason == "run 1 is not new"
    assert t.claim(item, "c2", 2).ok


def list_ready_excludes(t: TicketsTracker) -> None:
    low = add(t, "low", priority=10)
    high = add(t, "high", priority=90)
    claimed, blocked, cancelled, held = (add(t, n) for n in ("cl", "bl", "ca", "re"))
    assert t.claim(claimed, "c-claimed", 1).ok
    running(t, blocked, "c-blocked")
    t.release(blocked.ref, "c-blocked", "blocked", "gave up", "attempt")
    t.cancel(cancelled.ref)
    running(t, held, "c-held")
    t.release(held.ref, "c-held", "retry", "again", "infra")
    assert now(t, held).state is ItemState.RETRY
    assert ready_ids(t) == [high.ref.id, low.ref.id]
    assert [i.ref.id for i in t.list_ready(1)] == [high.ref.id]
    assert t.list_ready(0) == []
    # Only the retry hold (and ready) can be claimed.
    assert t.claim(held, "c-next", 2).ok
    assert t.claim(blocked, "c-x", 2).reason == "not ready: blocked"
    assert t.claim(cancelled, "c-y", 1).reason == "not ready: cancelled"


def release_counters(t: TicketsTracker) -> None:
    item = add(t)

    def run(
        claim_id: str,
        to: Literal["ready", "blocked", "retry"],
        counted: Literal["attempt", "infra", "none"],
    ) -> tuple[int, int, int, ItemState]:
        running(t, item, claim_id)
        t.release(item.ref, claim_id, to, "why", counted)
        t.release(item.ref, claim_id, to, "why", counted)  # counted once
        after = now(t, item)
        assert after.extra["claim_id"] is None
        return after.runs, after.attempts, after.infra_failures, after.state

    assert run("c1", "retry", "infra") == (1, 0, 1, ItemState.RETRY)
    assert run("c2", "retry", "infra") == (2, 0, 2, ItemState.RETRY)
    assert run("c3", "ready", "none") == (3, 0, 2, ItemState.READY)
    assert run("c4", "blocked", "attempt") == (4, 1, 0, ItemState.BLOCKED)
    assert kinds(t, item).count("release") == 4


def stale_release_does_nothing(t: TicketsTracker) -> None:
    item = add(t)
    running(t, item)
    t.release(item.ref, "other", "blocked", "late", "attempt")
    after = now(t, item)
    assert (after.state, after.attempts) == (ItemState.RUNNING, 0)


def release_after_success_keeps_the_state(t: TicketsTracker) -> None:
    for state in (ItemState.IN_REVIEW, ItemState.DONE):
        item = add(t)
        running(t, item, f"c-{state.value}")
        t.set_state(item.ref, state)
        t.release(item.ref, f"c-{state.value}", "ready", "success", "attempt")
        after = now(t, item)
        assert (after.state, after.attempts, after.extra["claim_id"]) == (state, 1, None)


def comment_dedup(t: TicketsTracker) -> None:
    item, other = add(t), add(t)
    t.comment(item.ref, "first", "result:1")
    t.comment(item.ref, "second", "result:1")
    t.comment(other.ref, "same key, other ticket", "result:1")
    assert [e.body for e in t.store.ticket_events(int(item.ref.id))] == ["first"]
    assert kinds(t, other) == ["comment"]


def link_pr(t: TicketsTracker) -> None:
    item = add(t)
    url = "https://example.org/example-org/api/pull/1"
    t.link_pr(item.ref, url)
    t.link_pr(item.ref, url)
    assert now(t, item).extra["pr_url"] == url
    assert kinds(t, item) == ["link"]


def get_missing_is_none(t: TicketsTracker) -> None:
    item = add(t)
    for tracker_name, ref_id in [
        ("tickets", "999"),
        ("tickets", "abc"),
        ("tickets", "01"),
        ("tickets", "9" * 40),
        ("other", item.ref.id),
    ]:
        assert t.get(ItemRef(tracker=tracker_name, id=ref_id)) is None
    missing = ItemRef(tracker="tickets", id="999")
    assert not t.confirm_claim(missing, "c1")
    assert t.claim(item.model_copy(update={"ref": missing}), "c1", 1).reason == "no such ticket"
    with pytest.raises(TrackerError, match="no such ticket"):
        t.comment(missing, "x", "k")


def cancel_and_requeue(t: TicketsTracker) -> None:
    item = add(t)
    running(t, item)
    t.cancel(item.ref, "not needed")
    t.cancel(item.ref)
    assert (now(t, item).state, now(t, item).extra["claim_id"]) == (ItemState.CANCELLED, None)
    t.release(item.ref, "c1", "ready", "late report", "none")
    assert now(t, item).state is ItemState.CANCELLED
    t.requeue(item.ref)
    assert (now(t, item).state, now(t, item).next_run) == (ItemState.READY, 2)


def requeue_reset(t: TicketsTracker) -> None:
    item = add(t)
    running(t, item)
    t.release(item.ref, "c1", "blocked", "failed", "attempt")
    t.requeue(item.ref)
    assert now(t, item).attempts == 1
    t.requeue(item.ref, reset=True)
    after = now(t, item)
    assert (after.state, after.runs, after.attempts, after.infra_failures) == ("ready", 1, 0, 0)
    assert "reset" in kinds(t, item)


def refused_changes(t: TicketsTracker) -> None:
    item = add(t)
    t.set_state(item.ref, ItemState.READY)  # no change
    for state in (ItemState.DONE, ItemState.CLAIMED, ItemState.RETRY):
        with pytest.raises(TrackerError):
            t.set_state(item.ref, state)
    running(t, item)
    with pytest.raises(TrackerError, match="cannot requeue"):
        t.requeue(item.ref)
    t.set_state(item.ref, ItemState.IN_REVIEW)
    t.release(item.ref, "c1", "blocked", "review rejected", "attempt")
    assert now(t, item).state is ItemState.BLOCKED


def cancel_in_review(t: TicketsTracker) -> None:
    item = add(t)
    running(t, item)
    t.set_state(item.ref, ItemState.IN_REVIEW)
    t.link_pr(item.ref, "https://example.com/example-org/api/pull/7")
    t.cancel(item.ref)
    after = now(t, item)
    assert after.state is ItemState.CANCELLED
    assert after.extra.get("pr_url") == "https://example.com/example-org/api/pull/7"


@pytest.mark.parametrize(
    "case",
    [
        claim_is_idempotent,
        second_claim_loses,
        released_claim_and_old_run_are_refused,
        list_ready_excludes,
        release_counters,
        stale_release_does_nothing,
        release_after_success_keeps_the_state,
        comment_dedup,
        link_pr,
        get_missing_is_none,
        cancel_and_requeue,
        requeue_reset,
        refused_changes,
        cancel_in_review,
    ],
)
def test_tracker_contract(tracker: TicketsTracker, case: Callable[[TicketsTracker], None]) -> None:
    case(tracker)


def test_conditional_update_one_winner(tmp_path: Path) -> None:
    path = tmp_path / DB_NAME
    first = TicketsTracker(store=Store(path))
    second = TicketsTracker(store=Store(path))
    for n in range(20):
        item = add(first, f"t{n}")
        barrier = threading.Barrier(2)
        results: dict[str, bool] = {}

        def claim(tracker: TicketsTracker, claim_id: str) -> None:
            barrier.wait()  # noqa: B023 - the threads are joined within the iteration
            results[claim_id] = tracker.claim(item, claim_id, 1).ok  # noqa: B023

        threads = [
            threading.Thread(target=claim, args=(first, f"a{n}")),
            threading.Thread(target=claim, args=(second, f"b{n}")),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert sorted(results.values()) == [False, True]
        winner = next(c for c, ok in results.items() if ok)
        assert first.confirm_claim(item.ref, winner)
        assert kinds(first, item) == ["claim"]


def test_item_fields_and_loading(tmp_path: Path) -> None:
    cls = load("tracker", "tickets")
    tracker = cls("tickets", {"data_dir": str(tmp_path)}, SecretResolver())
    assert isinstance(tracker, TicketsTracker)
    protocol: TrackerAdapter = tracker  # mypy checks the signatures against the Protocol
    assert isinstance(protocol, TrackerAdapter)
    assert tracker.healthcheck().ok
    item = add(
        tracker,
        "Fix",
        repo="example-org/api",
        body="text",
        labels=["a"],
        external_ref="ws:1",
        start_ref="feature",
        push_to="feature",
    )
    assert (item.external_ref, item.ref.external_ref) == ("ws:1", "ws:1")
    assert (item.repo, item.body, item.labels) == ("example-org/api", "text", ["a"])
    assert (item.start_ref, item.push_to) == ("feature", "feature")
    assert item.extra["created_by"] == "cli:octo-maintainer"


def test_locked_store_is_unavailable(
    tracker: TicketsTracker, monkeypatch: pytest.MonkeyPatch
) -> None:
    item = add(tracker)
    monkeypatch.setattr("torca.store.BUSY_TIMEOUT_MS", 10)
    other = sqlite3.connect(tracker.store.path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(TrackerUnavailable):
            tracker.claim(item, "c1", 1)
        assert not tracker.healthcheck().ok
    finally:
        other.close()
    assert tracker.claim(item, "c1", 1).ok


@pytest.mark.parametrize(
    ("code", "busy"),
    [
        (sqlite3.SQLITE_BUSY, True),
        (sqlite3.SQLITE_LOCKED, True),
        (sqlite3.SQLITE_BUSY | (2 << 8), True),  # SQLITE_BUSY_SNAPSHOT, an extended code
        (sqlite3.SQLITE_IOERR, False),
        (None, False),
    ],
)
def test_busy_is_read_from_the_error_code(code: int | None, busy: bool) -> None:
    """The code decides, not the text: "locked" alone is no busy store."""
    error = sqlite3.OperationalError("database table is locked" if code is None else "whatever")
    if code is not None:
        error.sqlite_errorcode = code
    expected = TrackerUnavailable if busy else TrackerError
    with pytest.raises((TrackerError, TrackerUnavailable)) as caught, tickets_module._errors():
        raise error
    assert type(caught.value) is expected
