"""Typed event kinds and payloads (EVENT-TYPES): stored rows load, broken rows are skipped."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from torca import events
from torca.events import (
    PAYLOADS,
    EventDataError,
    EventKind,
    ItemClaimed,
    JobFinished,
    MergeQueued,
    StoredPlan,
    append,
    payload,
    payloads,
    require,
)
from torca.store import Store

# A row of each kind with a payload model, as the present writers store it.
ROWS: list[tuple[EventKind, dict[str, Any]]] = [
    (EventKind.ITEM_CLAIMED, {"claim_id": "intake-1", "run": 1, "project": "api"}),
    (EventKind.ITEM_RELEASED, {"to": "retry", "counted": "infra"}),
    (
        EventKind.ITEM_RELEASED,
        {"claim_id": "intake-1", "run": 1, "to": "ready", "reason": "not confirmed"},
    ),
    (EventKind.ITEM_BLOCKED, {"to": "blocked", "counted": "attempt"}),
    (EventKind.ITEM_IN_REVIEW, {"to": "in_review", "counted": "attempt"}),
    (EventKind.ITEM_DONE, {"to": "done", "counted": "attempt"}),
    (EventKind.ITEM_CANCELLED, {"to": "cancelled", "counted": "none"}),
    (
        EventKind.JOB_SUBMITTED,
        {
            "run_id": "r-2",
            "scheduled_at": "2026-12-16T10:05:00+00:00",
            "runner": "claude",
            "tier": None,
            "tier_step": 1,
            "failed_step": 0,
        },
    ),
    (
        EventKind.JOB_SUBMITTED,
        {
            "flow_run_id": "r-1",
            "route": "default",
            "runner": "claude",
            "tier": "t",
            "tier_step": 0,
            "queue": "q1",
            "skipped": ["claude-big"],
        },
    ),
    (EventKind.PAUSE_SET, {"scope": "runner:claude"}),
    (EventKind.LANDING_CONFLICT, {"branch": "torca/1-x/r1", "base": "a" * 40, "paths": ["x.py"]}),
    (
        EventKind.LANDING_REBUILD_WANTED,
        {"branch": "torca/1-x/r1", "base": "a" * 40, "pr_url": "https://example.com/pull/1"},
    ),
    (
        EventKind.LANDING_MERGE_QUEUED,
        {"run": 2, "runner": "merger", "branch": "torca/1-x/r1", "base": "a" * 40},
    ),
    (
        EventKind.LANDING_MERGE_NOTHING,
        {"run": 2, "branch": "torca/1-x/r1", "base": "a" * 40},
    ),
    (
        EventKind.LANDING_REBUILD,
        {
            "run": 3,
            "pr_url": None,
            "previous_attempt": {
                "branch": "torca/1-x/r1",
                "base": "a" * 40,
                "paths": ["x.py"],
                "why": "verify_failed",
            },
        },
    ),
    (
        EventKind.LANDING_BLOCKED,
        {"run": 3, "branch": "b", "base": "a" * 40, "paths": ["x.py"], "rebuilds": 2},
    ),
    (EventKind.LANDING_SUPERSEDED, {"branch": "torca/1-x/r1", "pr_url": "https://e/pull/1"}),
    (
        EventKind.LANDING_SUPERSEDED_CLOSED,
        {"pr_url": "https://e/pull/1", "superseded_by": "https://e/pull/2"},
    ),
    (
        EventKind.RECONCILE_WORK_STUCK,
        {"waiting": 3, "roots": [3800], "since": "2026-12-23T08:00:00+00:00"},
    ),
    (
        EventKind.RECONCILE_QUEUE_IDLE,
        {
            "queue": "q_k3x9ab",
            "name": "nightly",
            "waiting": 4,
            "since": "2026-12-23T02:00:00+00:00",
            "reason": "limit reached",
        },
    ),
    (EventKind.RECONCILE_QUEUE_IDLE_ENDED, {"queue": "q_k3x9ab"}),
]


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / "torca.db")


def test_every_kind_with_a_model_has_a_row_here() -> None:
    assert {kind for kind, _ in ROWS} | {EventKind.JOB_FINISHED} == set(PAYLOADS)


@pytest.mark.parametrize(
    ("kind", "data"), ROWS, ids=[f"{k.value}-{i}" for i, (k, _) in enumerate(ROWS)]
)
def test_stored_rows_load_and_write_back_the_same(
    store: Store, kind: EventKind, data: dict[str, Any]
) -> None:
    store.append_event(kind.value, ticket_id=1, data=data)
    (event,) = store.list_events(1)
    model = PAYLOADS[kind]
    found = require(event, model)
    # Written again with the typed append, the row holds the same fields (unknown ones aside).
    append(store, kind, found, ticket_id=2)
    (again,) = store.list_events(2)
    assert again.type == kind
    assert again.data == {k: v for k, v in data.items() if k in model.model_fields}


def test_append_refuses_a_payload_of_another_kind(store: Store) -> None:
    with pytest.raises(TypeError):
        append(store, EventKind.ITEM_CLAIMED, MergeQueued(run=1, runner="m", branch="b", base="c"))
    assert store.list_events() == []


def test_unknown_kind_stays_readable_as_a_plain_event(store: Store) -> None:
    store.append_event("future.kind", ticket_id=1, data={"what": 1})
    (event,) = store.list_events(1)
    assert (event.type, event.data) == ("future.kind", {"what": 1})
    assert payloads([event], EventKind.ITEM_CLAIMED, ItemClaimed) == []


def test_older_and_newer_rows_load(store: Store) -> None:
    # An old job.finished without the fields added later, and a newer one with a field unknown here.
    store.append_event("job.finished", ticket_id=1, data={"outcome": "declined"})
    store.append_event(
        "job.finished", ticket_id=1, data={"outcome": "success", "from_the_future": [1]}
    )
    old, new = (d for _, d in payloads(store.list_events(1), EventKind.JOB_FINISHED, JobFinished))
    assert (old.outcome, old.changed_files, old.verify_signature) == ("declined", [], None)
    assert new.outcome == "success"


def test_a_row_that_does_not_fit_is_skipped_and_logged_once(
    store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    store.append_event("item.claimed", ticket_id=1, data={"run": "s3cr3t-value"})
    store.append_event("item.claimed", ticket_id=1, data={"run": 2})
    caplog.set_level(logging.WARNING, logger=events.__name__)
    for _ in range(3):
        found = payloads(store.list_events(1), EventKind.ITEM_CLAIMED, ItemClaimed)
        assert [d.run for _, d in found] == [2]
    (record,) = caplog.records
    bad = store.list_events(1)[0]
    assert f"event {bad.id} (item.claimed)" in record.getMessage()
    assert "run" in record.getMessage()
    assert "s3cr3t" not in record.getMessage()


def test_require_raises_naming_the_event_and_the_field_not_the_value(store: Store) -> None:
    store.append_event(
        "job.finished",
        ticket_id=1,
        data={
            "decided": "success",
            "counted": "attempt",
            "decided_at": "2026-12-16T10:00:00+00:00",
            "notify": ["s3cr3t_kind"],
        },
    )
    (event,) = store.list_events(1)
    assert payload(event, JobFinished) is not None  # the facts still read
    with pytest.raises(EventDataError) as raised:
        require(event, StoredPlan)
    text = str(raised.value)
    assert f"event {event.id} (job.finished)" in text
    assert "notify" in text
    assert "s3cr3t" not in text
