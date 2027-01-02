"""A queue that starts nothing for hours (QUEUES-NOTICE): one ``queue_idle`` notice per episode.

**Which tickets count.** A ticket *could start* when it is ``ready``, every ticket in its
``after`` exists and is ``done``, and its stored wait reason is not ``after`` or ``overlap``: it
waits for no other ticket. A ticket of a project a person paused does not count. The tickets
that wait for another ticket are those :mod:`torca.core.work_stuck` speaks for, so the two notices
never name the same tickets.

**When.** The reconcile step ``queue_idle`` (:func:`check`) sends one notice (warning) per ticket
queue that has had a ticket that could start, and started none, for ``[reconcile]
queue_idle_after_s``. The wait begins at the latest of the queue's last start (its newest
``job.submitted`` event), the time its oldest ticket that could start became so (its own last
change, or the last change of its newest prerequisite), the end of its last hold and the last
start of the Bridge. Nothing is sent while a person paused ``all`` or the queue, while an
outage pause holds, or when the setting is 0.

**Holds.** Such a pause, or a person-paused project that leaves the queue with nothing else that
could start, is a hold: the event ``reconcile.queue_idle_ended`` with ``why`` ``held`` marks its
start and one with ``resumed`` the first pass after it (queue ``*`` for ``all`` and outages), each
written once. So the time a queue was held does not count, and a stale ``queue paused`` reason
never makes a notice right after the resume.

**Bridge starts.** Each pass runs in a new process, so nothing is kept in memory between passes:
the time of the last pass is the one row of the table ``queue_idle_pass``. When there was none (a
fresh upgrade) or it is more than ``gap`` ago (the Bridge was off), the pass writes
``reconcile.queue_idle_ended`` with queue ``*`` and ``why`` ``bridge_start``, so the time nobody
looked does not count. A pass in between writes no event.

**One per episode.** The dedup key of the event ``reconcile.queue_idle`` names the queue and its
newest ``reconcile.queue_idle_ended`` event (of the queue or of ``*``). An episode whose notice was
sent ends only with an event of that queue whose ``why`` is ``nothing_to_start`` or ``started`` (a
start after the notice). A hold or a Bridge start moves where a new wait begins, but ends no
episode: the queue still started nothing, so its notice does not come again.

**Cost.** A pass reads the ready, unblocked tickets without their bodies, the stored reasons and
the few events above; it reads the starts only for the queues whose wait is long enough or whose
notice was sent, newest first and only back to the start of that wait.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from torca.config.schema import TorcaConfig
from torca.events import EventKind, QueueIdle, QueueIdleEnded, append
from torca.model import ItemState, Pause, PauseReason
from torca.plugins import Notification
from torca.queue_store import Queue, QueueMap, queue_map
from torca.store import Counting, Store, Ticket, WaitReasonRow

__all__ = ["END_EVENT", "EVENT", "Idle", "can_start", "check", "notice_for", "reason_label"]

EVENT = EventKind.RECONCILE_QUEUE_IDLE
"""The event that records a sent notice; its dedup key names the episode."""

END_EVENT = EventKind.RECONCILE_QUEUE_IDLE_ENDED
"""The event that ends an episode in which the queue had nothing to start."""

_SUBMITTED = EventKind.JOB_SUBMITTED.value
_OUTAGE_REASONS = (PauseReason.TRACKER_DOWN, PauseReason.FORGE_DOWN)
_WAITS_FOR_TICKET = ("after", "after_pass", "overlap", "push_to")
_CLOSES = ("nothing_to_start", "started")
"""The ``why`` of the events that end an episode whose notice was sent."""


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
        case "machines":
            return "none of its machines takes work"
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
    ticket: Ticket,
    changed_at: Mapping[int, datetime],
    reason: WaitReasonRow | None,
    unpassed: Collection[int] = (),
    counting: Mapping[int, int] | None = None,
) -> datetime | None:
    """When ``ticket`` became a ticket that could start, or ``None`` if it cannot (not ready, or it
    waits for another ticket). ``changed_at`` holds when the ticket and each of its ``done``
    prerequisites last changed state; ``unpassed`` holds the prerequisites that have not the verdict
    ``pass``, and one of them in ``after_pass`` keeps the ticket from starting. ``counting`` maps
    a review in ``after_pass`` to the newer review that repeats it and counts in its place: that
    one's change counts too (``unpassed`` already judges the review that counts)."""
    if ticket.state is not ItemState.READY:
        return None
    if reason is not None and reason.code in _WAITS_FOR_TICKET:
        return None
    since = changed_at.get(ticket.id, ticket.created_at)
    for dep in ticket.after:
        if dep not in changed_at or (dep in ticket.after_pass and dep in unpassed):
            return None
        since = max(since, changed_at[dep])
        newer = (counting or {}).get(dep)
        if dep in ticket.after_pass and newer is not None:
            if newer not in changed_at:
                return None
            since = max(since, changed_at[newer])
    return since


@dataclass(frozen=True, slots=True)
class _Mark:
    """The newest event of a kind for one queue."""

    id: int
    ts: datetime
    why: str = ""


def _marks(store: Store, kind: EventKind, *, why: Sequence[str] = ()) -> dict[str, _Mark]:
    """Per queue id its newest event of ``kind``, of those with one of ``why`` if given (these
    events are few: one per episode, hold or Bridge start)."""
    wanted = json.dumps(list(why))
    with store.read() as db:
        rows = db.execute(
            "SELECT e.id, e.ts, e.data_json FROM events e JOIN (SELECT"
            " json_extract(data_json, '$.queue') AS q, MAX(id) AS id FROM events WHERE type = ?"
            # an event leaves out a field that has its default
            " AND (? = '[]' OR coalesce(json_extract(data_json, '$.why'), 'nothing_to_start') IN"
            " (SELECT value FROM json_each(?)))"
            " GROUP BY q) m ON m.id = e.id",
            (kind.value, wanted, wanted),
        ).fetchall()
    found: dict[str, _Mark] = {}
    for row in rows:
        data = json.loads(row["data_json"])
        if data.get("queue") is not None:
            found[str(data["queue"])] = _Mark(
                int(row["id"]), datetime.fromisoformat(row["ts"]), str(data.get("why") or "")
            )
    return found


def _starts(store: Store, qmap: QueueMap, floors: Mapping[str, datetime]) -> dict[str, _Mark]:
    """Per queue of ``floors`` its newest start (``job.submitted``) at or after its floor.

    Reads the starts newest first and stops once every queue has one or the floor of every
    queue left is passed, so it reads only the starts of the window that matters. A run
    submitted before queues had ids counts for its ticket's present queue."""
    found: dict[str, _Mark] = {}
    if not floors:
        return found
    lowest = min(floors.values())
    owners: dict[int, str | None] = {}
    with store.read() as db:
        rows = db.execute(
            "SELECT id, ts, ticket_id, data_json FROM events WHERE type = ? ORDER BY id DESC",
            (_SUBMITTED,),
        )
        for row in rows:
            ts = datetime.fromisoformat(row["ts"])
            if ts < lowest or len(found) == len(floors):
                break
            queue = json.loads(row["data_json"]).get("queue")
            if queue is None and row["ticket_id"] is not None:
                ticket_id = int(row["ticket_id"])
                if ticket_id not in owners:
                    ticket = Store.find_ticket(db, ticket_id)
                    owners[ticket_id] = None if ticket is None else qmap.of(ticket).id
                queue = owners[ticket_id]
            if queue is None or queue in found or queue not in floors or ts < floors[queue]:
                continue
            found[str(queue)] = _Mark(int(row["id"]), ts)
    return found


def _changed_at(
    store: Store, tickets: Sequence[Ticket], counting: Mapping[int, int] | None = None
) -> dict[int, datetime]:
    """When each of ``tickets`` and their prerequisites last changed state, by id (one read).

    Not ``updated_at``: a comment, a flag or a move in the line changes that too, and would start
    the wait again. A ticket whose state never changed counts from when it was added."""
    ids = sorted({i for t in tickets for i in (t.id, *t.after, *(counting or {}).values())})
    if not ids:
        return {}
    with store.read() as db:
        rows = db.execute(
            "SELECT t.id, coalesce((SELECT MAX(e.ts) FROM ticket_events e WHERE e.ticket_id = t.id"
            " AND e.kind IN ('state', 'claim', 'release')"
            " AND json_extract(e.data_json, '$.to') IS NOT NULL), t.created_at) AS at"
            " FROM tickets t WHERE t.id IN (SELECT value FROM json_each(?))",
            (json.dumps(ids),),
        ).fetchall()
    return {int(r["id"]): datetime.fromisoformat(r["at"]) for r in rows}


def _counting(store: Store, tickets: Sequence[Ticket]) -> dict[int, Counting]:
    """The review that counts for each review ``tickets`` must wait for a PASS of (one read)."""
    return store.counting_reviews({i for t in tickets for i in t.after_pass})


def _unpassed(counting: Mapping[int, Counting]) -> set[int]:
    """The reviews of ``counting`` whose counting review has not the verdict ``pass``."""
    return {i for i, c in counting.items() if c.verdict != "pass"}


def _joined_at(
    store: Store, qmap: QueueMap, waiting: Sequence[tuple[Ticket, datetime]]
) -> dict[int, datetime]:
    """When a person's change last moved each ticket of ``waiting`` to another queue, by id: an
    assign of it or its project, a queue deleted or restored, another default queue. A ticket is
    missing if that did not happen since its own time in ``waiting``.

    Reads ``queue_events`` newest first and only back to the oldest of these times."""
    found: dict[int, datetime] = {}
    if not waiting:
        return found
    lowest = min(since for _, since in waiting)
    with store.read() as db:
        rows = db.execute("SELECT ts, old_json, new_json FROM queue_events ORDER BY id DESC")
        for row in rows:
            ts = datetime.fromisoformat(row["ts"])
            if ts < lowest or len(found) == len(waiting):
                break
            old, new = json.loads(row["old_json"]), json.loads(row["new_json"])
            tickets = {int(t) for part in (old, new) for t in part.get("tickets") or ()}
            projects = {p for part in (old, new) for p in part.get("projects") or ()}
            default = "default_was" in old
            for ticket, since in waiting:
                if ticket.id in found or ts < since:
                    continue
                own = ticket.id in qmap.tickets  # moved by itself: its project does not count
                if (
                    ticket.id in tickets
                    or (not own and ticket.project in projects)
                    or (default and not own and ticket.project not in qmap.projects)
                ):
                    found[ticket.id] = ts
    return found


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


def _hold(store: Store, queue_id: str, held: bool, ends: dict[str, _Mark], now: datetime) -> None:
    """Mark where a hold of ``queue_id`` began (``held``) or ended, once each: the wait of the
    queue starts again no earlier than the end of a hold."""
    last = ends.get(queue_id)
    was_held = last is not None and last.why == "held"
    if held == was_held:
        return
    why = "held" if held else "resumed"
    append(
        store,
        END_EVENT,
        QueueIdleEnded(queue=queue_id, why=why),
        dedup_key=f"queue_idle_{why}:{queue_id}:{0 if last is None else last.id}",
    )
    ends[queue_id] = _Mark(_NEW, now, why)


_NEW = 2**62
"""The id that stands for an event written in this pass (newer than any read)."""

_ALL = "*"
"""The queue id of the marks that hold for every queue."""


def check(
    store: Store,
    config: TorcaConfig,
    *,
    pauses: Sequence[Pause],
    now: datetime,
    after: timedelta,
    gap: timedelta,
) -> list[Notification]:
    """The ``queue_idle`` notices due now, recorded as sent; also ends the episodes of the queues
    that have nothing to start or started something, and marks the holds. ``after`` of 0 sends
    nothing. When the last pass is more than ``gap`` ago, or there was none, this pass marks a
    Bridge start: no wait starts before it."""
    if after <= timedelta(0):
        return []
    last_pass = store.swap_queue_idle_pass(now)
    if last_pass is None or now - last_pass > gap:
        append(
            store,
            END_EVENT,
            QueueIdleEnded(queue=_ALL, why="bridge_start"),
            dedup_key=f"queue_idle_bridge_start:{now.isoformat()}",
        )
    active = [p for p in pauses if p.active_at(now)]
    ends = _marks(store, END_EVENT)
    held_all = any(p.reason in _OUTAGE_REASONS for p in active) or any(
        p.scope.kind == "all" and _manual(p) for p in active
    )
    _hold(store, _ALL, held_all, ends, now)
    if held_all:
        return []
    held_queues = {p.scope.value for p in active if p.scope.kind == "queue" and _manual(p)}
    held_projects = {p.scope.value for p in active if p.scope.kind == "repo" and _manual(p)}
    qmap = queue_map(store, config)
    tickets = store.list_tickets([ItemState.READY], unblocked=True, bodies=False)
    counting = _counting(store, tickets)
    newer = {i: c.id for i, c in counting.items() if c.id != i}
    changed_at = _changed_at(store, tickets, newer)
    unpassed = _unpassed(counting)
    reasons = store.wait_reasons()
    startable = [
        (ticket, since)
        for ticket in tickets
        if (since := can_start(ticket, changed_at, reasons.get(ticket.id), unpassed, newer))
        is not None
    ]
    joined_at = _joined_at(store, qmap, startable)
    waiting: dict[str, list[tuple[Ticket, datetime]]] = {}
    left_out: set[str] = set()  # queues with a ticket of a project a person paused
    for ticket, ready in startable:
        since = joined_at.get(ticket.id, ready)
        queue_id = qmap.of(ticket).id
        if ticket.project in held_projects:
            left_out.add(queue_id)
        else:
            waiting.setdefault(queue_id, []).append((ticket, since))
    sent = _marks(store, EVENT)
    closed = _marks(store, END_EVENT, why=_CLOSES)
    every = ends.get(_ALL)
    floors: dict[str, datetime] = {}
    open_since: dict[str, _Mark] = {}
    for queue in qmap.queues.values():
        mine = waiting.get(queue.id, [])
        held = queue.id in held_queues or (not mine and queue.id in left_out)
        _hold(store, queue.id, held, ends, now)
        end = ends.get(queue.id)
        notice = sent.get(queue.id)
        close = closed.get(queue.id)
        if notice is not None and (close is None or notice.id > close.id):
            open_since[queue.id] = notice
        if queue.id in held_queues or not mine:
            if not mine and not held and queue.id in open_since:
                # the episode of the notice sent ends: nothing to start
                append(
                    store,
                    END_EVENT,
                    QueueIdleEnded(queue=queue.id),
                    dedup_key=f"queue_idle_ended:{queue.id}:{open_since[queue.id].id}",
                )
            continue
        bounds = [m.ts for m in (end, every) if m is not None]
        since = max([min(s for _, s in mine), *bounds])
        if queue.id in open_since:
            floors[queue.id] = open_since[queue.id].ts
        elif now - since >= after:
            floors[queue.id] = since
    # The starts are read only for the queues whose wait is long enough or whose notice was sent.
    starts = _starts(store, qmap, floors)
    notices: list[Notification] = []
    for queue_id, since in floors.items():
        start = starts.get(queue_id)
        notice = open_since.get(queue_id)
        if notice is not None:
            if start is not None and start.id > notice.id:  # it started something: the end
                append(
                    store,
                    END_EVENT,
                    QueueIdleEnded(queue=queue_id, why="started"),
                    dedup_key=f"queue_idle_started:{queue_id}:{notice.id}",
                )
            continue
        if start is not None:
            since = start.ts
        if now - since < after:
            continue
        queue = qmap.queues[queue_id]
        mine = waiting[queue_id]
        idle = _idle(queue, mine, reasons, since)
        last_end = max((m.id for m in (ends.get(queue_id), every) if m is not None), default=0)
        key = f"queue_idle:{queue_id}:{last_end}"
        data = QueueIdle(
            queue=queue_id,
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
