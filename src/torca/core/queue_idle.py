"""A queue that starts nothing for hours (QUEUES-NOTICE): one ``queue_idle`` notice per episode.

**Which tickets count.** A ticket *could start* when it is ``ready``, every ticket in its
``after`` exists and is ``done``, and its stored wait reason is not ``after`` or ``overlap``: it
waits for no other ticket. A ticket of a project a person paused does not count. The tickets
that wait for another ticket are those :mod:`torca.core.work_stuck` speaks for, so the two notices
never name the same tickets.

**When.** The reconcile step ``queue_idle`` (:func:`check`) sends one notice (warning) per ticket
queue that has had a ticket that could start, and started none, for ``[reconcile]
queue_idle_after_s``. The wait begins at the later of the queue's last start (its newest
``job.submitted`` event) and the time its oldest ticket that could start became so (its own last
change, or the last change of its newest prerequisite). Nothing is sent while a person paused
``all`` or the queue, while an outage pause holds, or when the setting is 0.

**One per episode.** The dedup key of the event ``reconcile.queue_idle`` names the queue and the
newest of its last start and its last ``reconcile.queue_idle_ended`` event. The latter is written
once, when a queue whose notice was sent has nothing that could start; a start ends the episode by
itself. So neither a second pass nor a Bridge restart sends the notice again.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from torca.config.schema import TorcaConfig
from torca.events import EventKind, QueueIdle, QueueIdleEnded, append
from torca.model import ItemState, Pause, PauseReason
from torca.plugins import Notification
from torca.queue_store import Queue, QueueMap, queue_map
from torca.store import Store, Ticket, WaitReasonRow

__all__ = ["END_EVENT", "EVENT", "Idle", "can_start", "check", "notice_for", "reason_label"]

EVENT = EventKind.RECONCILE_QUEUE_IDLE
"""The event that records a sent notice; its dedup key names the episode."""

END_EVENT = EventKind.RECONCILE_QUEUE_IDLE_ENDED
"""The event that ends an episode in which the queue had nothing to start."""

_SUBMITTED = EventKind.JOB_SUBMITTED.value
_OUTAGE_REASONS = (PauseReason.TRACKER_DOWN, PauseReason.FORGE_DOWN)
_WAITS_FOR_TICKET = ("after", "overlap")


@dataclass(frozen=True, slots=True)
class Idle:
    """One queue that started nothing for too long."""

    queue: Queue
    waiting: int
    since: datetime
    reason: str
    """The most common stored wait reason of its tickets (:func:`reason_label`)."""
    reason_count: int


def reason_label(reason: WaitReasonRow | None) -> str:
    """A short name for a stored wait reason: ``limit reached``, ``queue paused``, ``no machine``,
    ``machines full``, ``behind queue <name>``, …"""
    if reason is None:
        return "no reason stored"
    args = reason.args
    match reason.code:
        case "cap":
            return "limit reached"
        case "paused":
            return "queue paused" if args.get("queue") or args.get("scope") == "queue" else "paused"
        case "budget":
            return "budget reached"
        case "quota":
            return "quota reserve reached"
        case "no_machine":
            return "no machine"
        case "full":
            if args.get("position") == "behind_queue" and args.get("queue"):
                return f"behind queue {args['queue']}"
            return "machines full"
        case "max_claims":
            return "claims per pass used up"
        case "no_project":
            return "no project"
        case _:
            return "not started"


def can_start(
    ticket: Ticket, by_id: Mapping[int, Ticket], reason: WaitReasonRow | None
) -> datetime | None:
    """When ``ticket`` became a ticket that could start, or ``None`` if it cannot (not ready, or it
    waits for another ticket)."""
    if ticket.state is not ItemState.READY:
        return None
    if reason is not None and reason.code in _WAITS_FOR_TICKET:
        return None
    since = ticket.updated_at
    for dep in ticket.after:
        other = by_id.get(dep)
        if other is None or other.state is not ItemState.DONE:
            return None
        since = max(since, other.updated_at)
    return since


def _last_by_queue(
    store: Store, qmap: QueueMap, by_id: Mapping[int, Ticket]
) -> dict[str, tuple[int, datetime]]:
    """Per queue id the newest start: (event id, time). A run submitted before queues had ids
    counts for its ticket's present queue."""
    found: dict[str, tuple[int, datetime]] = {}

    def keep(queue_id: str, event_id: int, ts: str) -> None:
        if queue_id not in found or found[queue_id][0] < event_id:
            found[queue_id] = (event_id, datetime.fromisoformat(ts))

    with store.read() as db:
        tagged = db.execute(
            "SELECT json_extract(data_json, '$.queue') AS q, MAX(id) AS id, ts FROM events"
            " WHERE type = ? AND json_extract(data_json, '$.queue') IS NOT NULL GROUP BY q",
            (_SUBMITTED,),
        ).fetchall()
        bare = db.execute(
            "SELECT ticket_id, MAX(id) AS id, ts FROM events WHERE type = ?"
            " AND json_extract(data_json, '$.queue') IS NULL AND ticket_id IS NOT NULL"
            " GROUP BY ticket_id",
            (_SUBMITTED,),
        ).fetchall()
    for row in tagged:
        keep(str(row["q"]), int(row["id"]), row["ts"])
    for row in bare:
        ticket = by_id.get(int(row["ticket_id"]))
        if ticket is not None:
            keep(qmap.of(ticket).id, int(row["id"]), row["ts"])
    return found


def _last_event_by_queue(store: Store, kind: EventKind) -> dict[str, int]:
    with store.read() as db:
        rows = db.execute(
            "SELECT json_extract(data_json, '$.queue') AS q, MAX(id) AS id FROM events"
            " WHERE type = ? GROUP BY q",
            (kind.value,),
        ).fetchall()
    return {str(r["q"]): int(r["id"]) for r in rows if r["q"] is not None}


def notice_for(idle: Idle, key: str) -> Notification:
    """The ``queue_idle`` notice of one queue."""
    q = idle.queue
    count = f"{idle.waiting} ticket{'s' if idle.waiting != 1 else ''}"
    body = (
        f"The queue {q.name} has had {count} that could start since "
        f"{idle.since.isoformat(timespec='seconds')} and started none. Most of them wait for: "
        f"{idle.reason} ({idle.reason_count} of {idle.waiting}).\n\n"
        "`torca intake --dry-run` gives the reason of every ticket, `torca queue show "
        f"{q.name}` the queue's limit and pause, and `torca queue list` the queues ahead of it. "
        'See docs/ticket-queues.md, "When a queue starts nothing".'
    )
    return Notification(
        kind="queue_idle",
        severity="warning",
        title=f"queue {q.name} started nothing: {count} wait",
        body_md=body,
        dedup_key=key,
        facts={
            "queue": q.name,
            "queue_id": q.id,
            "waiting": str(idle.waiting),
            "since": idle.since.isoformat(),
            "reason": idle.reason,
        },
    )


def _manual(pause: Pause) -> bool:
    return pause.reason is PauseReason.MANUAL


def check(
    store: Store,
    config: TorcaConfig,
    *,
    pauses: Sequence[Pause],
    now: datetime,
    after: timedelta,
) -> list[Notification]:
    """The ``queue_idle`` notices due now, recorded as sent; also ends the episodes of the queues
    that have nothing to start. ``after`` of 0 sends nothing."""
    if after <= timedelta(0):
        return []
    active = [p for p in pauses if p.active_at(now)]
    if any(p.reason in _OUTAGE_REASONS for p in active):
        return []
    if any(p.scope.kind == "all" and _manual(p) for p in active):
        return []
    held_queues = {p.scope.value for p in active if p.scope.kind == "queue" and _manual(p)}
    held_projects = {p.scope.value for p in active if p.scope.kind == "project" and _manual(p)}
    qmap = queue_map(store, config)
    tickets = store.list_tickets()
    by_id = {t.id: t for t in tickets}
    reasons = store.wait_reasons()
    waiting: dict[str, list[tuple[Ticket, datetime]]] = {}
    for ticket in tickets:
        if ticket.project in held_projects:
            continue
        since = can_start(ticket, by_id, reasons.get(ticket.id))
        if since is not None:
            waiting.setdefault(qmap.of(ticket).id, []).append((ticket, since))
    starts = _last_by_queue(store, qmap, by_id)
    sent = _last_event_by_queue(store, EVENT)
    ended = _last_event_by_queue(store, END_EVENT)
    notices: list[Notification] = []
    for queue in qmap.queues.values():
        start_id, start_ts = starts.get(queue.id, (0, None))
        mark = max(start_id, ended.get(queue.id, 0))
        mine = waiting.get(queue.id, [])
        if not mine:
            last = sent.get(queue.id, 0)
            if last > mark:  # the episode of the notice sent ends: nothing to start
                append(
                    store,
                    END_EVENT,
                    QueueIdleEnded(queue=queue.id),
                    dedup_key=f"queue_idle_ended:{queue.id}:{last}",
                )
            continue
        if queue.id in held_queues:
            continue
        since = min(s for _, s in mine)
        if start_ts is not None:
            since = max(since, start_ts)
        if now - since < after:
            continue
        idle = _idle(queue, mine, reasons, since)
        key = f"queue_idle:{queue.id}:{mark}"
        data = QueueIdle(
            queue=queue.id,
            name=queue.name,
            waiting=idle.waiting,
            since=since.isoformat(),
            reason=idle.reason,
        )
        if append(store, EVENT, data, dedup_key=key):
            notices.append(notice_for(idle, key))
    return notices


def _idle(
    queue: Queue,
    mine: Iterable[tuple[Ticket, datetime]],
    reasons: Mapping[int, WaitReasonRow],
    since: datetime,
) -> Idle:
    labels = Counter(reason_label(reasons.get(t.id)) for t, _ in mine)
    # The most common; on a tie the first by name, so the notice does not depend on the order.
    label, count = min(labels.items(), key=lambda kv: (-kv[1], kv[0]))
    return Idle(
        queue=queue, waiting=sum(labels.values()), since=since, reason=label, reason_count=count
    )
