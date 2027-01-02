"""The kinds of the store's lifecycle events and their payloads (EVENT-TYPES).

A row of ``events`` has a kind (``type``) and a JSON payload (``data_json``). :class:`EventKind`
names the kinds torca writes; each kind that the report, the verify pause and the landing step
read has a payload model here (:data:`PAYLOADS`). They are written with :func:`append` and read
with :func:`payload` (skip a row that does not fit) or :func:`require` (stop on it).

Rows already stored keep loading: a field a payload model added later has a default and a field
it does not know is ignored, so rows of older and newer versions read alike. A row whose payload
does not fit its model is logged once, with its id and kind and the fields that did not fit (never
their values), and no decision is made from it: :func:`payload` returns ``None`` for it, where
leaving the row out is safe, and :func:`require` raises :class:`EventDataError`, where it is not.

:meth:`torca.store.Store.append_event` and :attr:`torca.store.Event.data` stay for the modules
that still write and read events by name; an event of a kind not listed here (or of a newer
version) stays readable that way.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    JsonValue,
    StrictInt,
    ValidationError,
    field_serializer,
)

from torca.model import Counted, ItemState, Outcome, Pause
from torca.policy import CommentKind, NoticeKind, ReleaseTo

if TYPE_CHECKING:
    from torca.store import Event, Store

__all__ = [
    "PAYLOADS",
    "Blocked",
    "Conflict",
    "EventDataError",
    "EventKind",
    "EventPayload",
    "ItemChange",
    "ItemClaimed",
    "JobFinished",
    "JobSubmitted",
    "MergeNothing",
    "MergeQueued",
    "PauseSet",
    "QueueIdle",
    "QueueIdleEnded",
    "Rebuild",
    "RebuildWanted",
    "StoredPlan",
    "Superseded",
    "SupersededClosed",
    "WorkStuck",
    "append",
    "payload",
    "payloads",
    "require",
]

_log = logging.getLogger(__name__)


class EventKind(StrEnum):
    """The kinds of lifecycle events torca writes (``events.type``).

    Events named ``merger.<what>`` that an older store holds are still read; torca writes none.
    """

    # items and jobs (intake, report)
    ITEM_CLAIMED = "item.claimed"
    ITEM_RELEASED = "item.released"
    ITEM_BLOCKED = "item.blocked"
    ITEM_IN_REVIEW = "item.in_review"
    ITEM_DONE = "item.done"
    ITEM_CANCELLED = "item.cancelled"
    ITEM_PROMOTED = "item.promoted"
    JOB_SUBMITTED = "job.submitted"
    JOB_FINISHED = "job.finished"
    PAUSE_SET = "pause.set"
    BUDGET_PAUSED = "budget.paused"
    TICKET_NEXT_RUN = "ticket.next_run"
    # landing (docs/landing.md)
    LANDING_CHECKED = "landing.checked"
    LANDING_CONFLICT = "landing.conflict"
    LANDING_LANDED = "landing.landed"
    LANDING_LANDED_CHECKED = "landing.landed_checked"
    LANDING_READY_CHECKED = "landing.ready_checked"
    LANDING_MERGE_QUEUED = "landing.merge_queued"
    LANDING_MERGE_NOTHING = "landing.merge_nothing"
    LANDING_REBUILD = "landing.rebuild"
    LANDING_REBUILD_WANTED = "landing.rebuild_wanted"
    LANDING_BLOCKED = "landing.blocked"
    LANDING_SUPERSEDED = "landing.superseded"
    LANDING_SUPERSEDED_CLOSED = "landing.superseded_closed"
    # the merge gate and the batch train, no longer produced; old events stay readable
    # (docs/removed-gate.md)
    GATE_MERGED = "gate.merged"
    GATE_BLOCKED = "gate.blocked"
    GATE_DENIED = "gate.denied"
    GATE_WAITING = "gate.waiting"
    GATE_BATCH_STARTED = "gate.batch_started"
    GATE_BATCH_LANDED = "gate.batch_landed"
    GATE_BATCH_FAILED = "gate.batch_failed"
    GATE_BATCH_RED = "gate.batch_red"
    GATE_BATCH_SUBMITTED = "gate.batch_submitted"
    GATE_BATCH_TESTED = "gate.batch_tested"
    GATE_BATCH_TEST_LOST = "gate.batch_test_lost"
    # pull requests, forges and hosts
    PR_SETTLED = "pr.settled"
    PR_REOPENED = "pr.reopened"
    GITHUB_SYNC = "github.sync"
    OUTAGE_STATE = "outage.state"
    REPOS_PRUNE = "repos.prune"
    RECONCILE_DISK_PRESSURE = "reconcile.disk_pressure"
    RECONCILE_WORK_STUCK = "reconcile.work_stuck"
    RECONCILE_QUEUE_IDLE = "reconcile.queue_idle"
    RECONCILE_QUEUE_IDLE_ENDED = "reconcile.queue_idle_ended"
    WATCH_AUTH_FAILED = "watch.auth_failed"
    WATCH_AUTH_CLEARED = "watch.auth_cleared"
    WATCH_ROUTE_SERVED = "watch.route_served"
    WATCH_ROUTE_UNSERVED = "watch.route_unserved"
    WATCH_ROUTE_STARVED = "watch.route_starved"


class EventDataError(ValueError):
    """A stored event's payload does not fit its kind's model; the message names the event's id,
    its kind and the fields, never their values."""


class EventPayload(BaseModel):
    """The base of the payload models: unknown fields are ignored, missing ones get defaults."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    def dump(self) -> dict[str, JsonValue]:
        """The JSON form stored in ``data_json``: the fields that were given, as they were."""
        return self.model_dump(mode="json", exclude_unset=True)


# ------------------------------------------------------------------------- items and jobs


class ItemClaimed(EventPayload):
    """``item.claimed``: a run was claimed for the ticket."""

    claim_id: str | None = None
    run: StrictInt | None = None
    project: str | None = None


class ItemChange(EventPayload):
    """``item.in_review``, ``item.done``, ``item.blocked``, ``item.released`` and
    ``item.cancelled`` as the report writes them; intake's ``item.released`` adds ``claim_id``,
    ``run`` and ``reason``."""

    to: str | None = None
    counted: str | None = None
    claim_id: str | None = None
    run: StrictInt | None = None
    reason: str | None = None


class JobSubmitted(EventPayload):
    """``job.submitted``: a job run was submitted. The report writes ``run_id``, intake
    ``flow_run_id``, ``route``, ``queue`` and ``skipped``."""

    run_id: str | None = None
    flow_run_id: str | None = None
    scheduled_at: str | None = None
    route: str | None = None
    runner: str | None = None
    #: ``tier``, ``tier_step`` and ``failed_step`` are no longer written (LEAN-TIERS-OUT); rows
    #: of older runs still carry them.
    tier: str | None = None
    tier_step: StrictInt | None = None
    failed_step: StrictInt | None = None
    queue: str | None = None


class PauseSet(EventPayload):
    """``pause.set``: the report set a pause of this scope."""

    scope: str


class StoredPlan(BaseModel):
    """The decision part of a ``job.finished`` payload, validated when the report replays it.

    Every value is checked against what this version knows: a value only a newer version writes
    (a notice kind, a comment kind) does not fit, and the replay stops for that ticket.
    """

    model_config = ConfigDict(extra="ignore", frozen=True)

    decided: Outcome
    target: ItemState | None = None
    release_to: ReleaseTo | None = None
    counted: Counted
    requeue: bool = False
    scheduled_at: datetime | None = None
    pause: Pause | None = None
    notify: tuple[NoticeKind, ...] = ()
    comment: CommentKind | None = None
    decided_at: datetime
    runner: str | None = None
    project: str | None = None
    account: str | None = None
    verdict: Literal["pass", "block"] | None = None
    """The verdict of a finished review; an event without it reads as ``None``."""


class JobFinished(EventPayload):
    """``job.finished``: the facts of one reported run and the report's decision (its dedup key
    is ``report:<job_key>``). The decision is read with :class:`StoredPlan`.

    The fields here are what readers other than the replay use; each has a default, so a row of
    an older version (or one with a broken decision) still gives its facts.
    """

    outcome: str | None = None
    """An :class:`~torca.model.Outcome` value, or one that only a newer version knows."""
    detail: str | None = None
    decided: str | None = None
    decline_reason: str | None = None
    decline_scope: str | None = None
    cause: str | None = None
    """The raw cause; read it with :meth:`torca.contracts.cause.Cause.read` (a newer one is
    unknown here)."""
    cause_paths: list[str] = []
    target: str | None = None
    release_to: str | None = None
    counted: str | None = None
    requeue: bool | None = None
    scheduled_at: datetime | None = None
    pause: dict[str, JsonValue] | None = None
    notify: list[str] = []
    comment: str | None = None
    decided_at: datetime | None = None
    runner: str | None = None
    project: str | None = None
    account: str | None = None
    host: str | None = None
    started_at: datetime | None = None
    cost_usd: float | None = None
    pr_url: str | None = None
    branch: str | None = None
    commit: str | None = None
    verify_ran: bool | None = None
    verify_passed: bool | None = None
    base_commit: str | None = None
    changed_files: list[str] = []
    verify_signature: str | None = None
    summary_md: str | None = None
    verdict: Literal["pass", "block"] | None = None

    @field_serializer("scheduled_at", "decided_at", "started_at")
    def _iso(self, value: datetime | None) -> str | None:
        # As the report always stored them: ``isoformat()`` (``+00:00``, not pydantic's ``Z``).
        return None if value is None else value.isoformat()


# -------------------------------------------------------------------------------- landing


class Conflict(EventPayload):
    """``landing.conflict``: the result branch conflicts with the base (``landing_detect``)."""

    branch: str | None = None
    base: str | None = None
    paths: list[str] = []


class RebuildWanted(Conflict):
    """``landing.rebuild_wanted``: the merger asks for a rebuild of a draft whose verify failed."""

    pr_url: str | None = None


class MergeQueued(EventPayload):
    """``landing.merge_queued``: a ``merge`` run was queued for a branch and base."""

    run: StrictInt
    runner: str
    branch: str
    base: str


class MergeNothing(EventPayload):
    """``landing.merge_nothing``: the ``merge`` run ``run`` found the branch already holding the
    base (outcome ``no_changes``); nothing more is queued for that conflict."""

    run: StrictInt
    branch: str
    base: str


class Rebuild(EventPayload):
    """``landing.rebuild``: a rebuild on the current base was queued as run ``run``."""

    run: StrictInt
    pr_url: str | None = None
    previous_attempt: dict[str, JsonValue] | None = None
    """``branch``, ``base``, ``paths`` and maybe ``why``, as the rebuild's task text has them."""


class Blocked(EventPayload):
    """``landing.blocked``: the ticket was blocked after its rebuilds."""

    run: StrictInt = -1
    branch: str | None = None
    base: str | None = None
    paths: list[str] = []
    rebuilds: StrictInt | None = None


class Superseded(EventPayload):
    """``landing.superseded``: a result branch (and its pull request) was replaced."""

    branch: str | None = None
    pr_url: str | None = None


class SupersededClosed(EventPayload):
    """``landing.superseded_closed``: the superseded pull request was closed."""

    pr_url: str | None = None
    superseded_by: str | None = None


# ------------------------------------------------------------------------------- reconcile


class WorkStuck(EventPayload):
    """``reconcile.work_stuck``: the ``work_stuck`` notice of one episode was sent
    (:mod:`torca.core.work_stuck`); the dedup key names the episode."""

    waiting: StrictInt = 0
    """How many ready tickets wait behind a ticket that needs a person."""
    roots: list[StrictInt] = []
    """The tickets the notice listed, most waiting first."""
    since: str | None = None
    """When the episode began (ISO 8601)."""


class QueueIdle(EventPayload):
    """``reconcile.queue_idle``: the ``queue_idle`` notice of one episode of a queue was sent
    (:mod:`torca.core.queue_idle`); the dedup key names the queue and the episode."""

    queue: str = ""
    """The queue's id."""
    name: str = ""
    """Its name when the notice was sent."""
    waiting: StrictInt = 0
    """How many of its tickets could start."""
    since: str | None = None
    """Since when it started none (ISO 8601)."""
    reason: str = ""
    """The most common stored wait reason of those tickets."""


class QueueIdleEnded(EventPayload):
    """``reconcile.queue_idle_ended``: a new wait of the queue starts no earlier than this event.
    Only ``nothing_to_start`` and ``started`` also end an episode whose notice was sent
    (:mod:`torca.core.queue_idle`)."""

    queue: str = ""
    """The queue's id; ``*`` for every queue (``all`` paused, an outage, a Bridge start)."""
    why: str = "nothing_to_start"
    """``nothing_to_start`` (its notice was sent and it has nothing that could start),
    ``started`` (it started something after its notice), ``held`` (a person paused it, its
    project or ``all``, or an outage pause holds), ``resumed`` (that hold ended) or
    ``bridge_start`` (queue ``*``: the first pass after an upgrade or after the Bridge was off)."""


PAYLOADS: dict[EventKind, type[EventPayload]] = {
    EventKind.ITEM_CLAIMED: ItemClaimed,
    EventKind.ITEM_RELEASED: ItemChange,
    EventKind.ITEM_BLOCKED: ItemChange,
    EventKind.ITEM_IN_REVIEW: ItemChange,
    EventKind.ITEM_DONE: ItemChange,
    EventKind.ITEM_CANCELLED: ItemChange,
    EventKind.JOB_SUBMITTED: JobSubmitted,
    EventKind.JOB_FINISHED: JobFinished,
    EventKind.PAUSE_SET: PauseSet,
    EventKind.LANDING_CONFLICT: Conflict,
    EventKind.LANDING_REBUILD_WANTED: RebuildWanted,
    EventKind.LANDING_MERGE_QUEUED: MergeQueued,
    EventKind.LANDING_MERGE_NOTHING: MergeNothing,
    EventKind.LANDING_REBUILD: Rebuild,
    EventKind.LANDING_BLOCKED: Blocked,
    EventKind.LANDING_SUPERSEDED: Superseded,
    EventKind.LANDING_SUPERSEDED_CLOSED: SupersededClosed,
    EventKind.RECONCILE_WORK_STUCK: WorkStuck,
    EventKind.RECONCILE_QUEUE_IDLE: QueueIdle,
    EventKind.RECONCILE_QUEUE_IDLE_ENDED: QueueIdleEnded,
}
"""The payload model of each kind that has one."""

# --------------------------------------------------------------------------- write and read


def append(
    store: Store,
    kind: EventKind,
    data: EventPayload,
    *,
    dedup_key: str | None = None,
    job_key: str | None = None,
    ticket_id: int | None = None,
) -> bool:
    """Append an event of ``kind`` with payload ``data`` (redacted, as
    :meth:`~torca.store.Store.append_event` does); False if ``dedup_key`` was used."""
    want = PAYLOADS.get(kind)
    if want is None or not isinstance(data, want):
        raise TypeError(f"event {kind}: the payload must be a {want.__name__ if want else '?'}")
    return store.append_event(
        kind.value, dedup_key=dedup_key, job_key=job_key, ticket_id=ticket_id, data=data.dump()
    )


_reported: set[tuple[int, str, str, str]] = set()
"""The rows already logged as not fitting (id, kind, time, model), so each is logged once."""


def _fields(exc: ValidationError) -> str:
    """The fields of a validation error, without their values (a value may be a secret)."""
    names = sorted({".".join(str(p) for p in e["loc"]) or "(payload)" for e in exc.errors()})
    return ", ".join(names)


def _parse[P: BaseModel](event: Event, model: type[P]) -> P:
    try:
        return model.model_validate(event.data)
    except ValidationError as exc:
        raise EventDataError(
            f"event {event.id} ({event.type}): the payload does not fit {model.__name__} "
            f"(fields: {_fields(exc)})"
        ) from None


def _report(event: Event, model: type[BaseModel], error: EventDataError) -> None:
    key = (event.id, event.type, event.ts.isoformat(), model.__name__)
    if key not in _reported:
        _reported.add(key)
        _log.warning("%s; the event is skipped", error)


def payload[P: BaseModel](event: Event, model: type[P]) -> P | None:
    """The payload of ``event`` as ``model``, or ``None`` (logged once) if it does not fit.

    For readers that can leave the row out: no decision is made from a row that does not fit.
    """
    try:
        return _parse(event, model)
    except EventDataError as error:
        _report(event, model, error)
        return None


def require[P: BaseModel](event: Event, model: type[P]) -> P:
    """The payload of ``event`` as ``model``; raises :class:`EventDataError` (logged once) if it
    does not fit. For readers that cannot leave the row out."""
    try:
        return _parse(event, model)
    except EventDataError as error:
        _report(event, model, error)
        raise


def payloads[P: BaseModel](
    events: Iterable[Event], kind: EventKind, model: type[P]
) -> list[tuple[Event, P]]:
    """The events of ``kind`` with their payloads, oldest first; rows that do not fit are left
    out (and logged once)."""
    found: list[tuple[Event, P]] = []
    for event in events:
        if event.type == kind:
            data = payload(event, model)
            if data is not None:
                found.append((event, data))
    return found
