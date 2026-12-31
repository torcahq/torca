"""The ticket queues in the Bridge store (``docs/ticket-queues.md``): tables ``queues``,
``queue_aliases``, ``project_queues``, ``ticket_queues`` and ``queue_events``.

Every change runs in one :meth:`torca.store.Store.transaction` that reads the present state, checks
it and writes one row of ``queue_events``. A change to the value a queue already has writes
nothing. The rules themselves (names, limits, the order of :func:`torca.queues.pick_queue`) are in
:mod:`torca.queues`.
"""

from __future__ import annotations

import difflib
import json
import logging
import random
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from torca import queues as rules
from torca.bases import check_base
from torca.config.schema import TorcaConfig
from torca.machines import check_selectors
from torca.model import ItemState, Pause, PauseScope
from torca.queue_spec import NEW, QueueSpec
from torca.store import Store, Ticket

_log = logging.getLogger(__name__)

__all__ = [
    "CONFIG_ACTOR",
    "MOVABLE_STATES",
    "Change",
    "HandOver",
    "Queue",
    "QueueConflict",
    "QueueEvent",
    "QueueMap",
    "QueueNotFound",
    "QueueStale",
    "add_queue",
    "assign_project_in",
    "assign_queue",
    "budget_fold_pending",
    "close_queue",
    "delete_queue",
    "ensure_route_queues",
    "find_queue",
    "fold_budgets",
    "fold_pending",
    "fold_projects",
    "hand_over_in",
    "line_in",
    "line_in_store",
    "line_places",
    "list_queues",
    "person_queue_in",
    "project_queue_in",
    "queue_events",
    "queue_id_of_item",
    "queue_map",
    "queue_of_ticket",
    "queue_spec_problem",
    "reconcile_closing",
    "rename_queue",
    "reopen_queue",
    "restore_queue",
    "set_queue",
    "share_pct",
    "stored_project_queue_in",
    "unassign_project_in",
]

#: Why the catch-all queue cannot be chosen.
DEFAULT_REFUSED = (
    "there is no default queue to choose: every call that adds tickets makes a queue of its own "
    "(add more tickets with `torca ticket add ... --queue NAME`), and `torca queue assign NAME "
    "--project REPO` gives a repository a queue"
)
#: Who made the queues of the configured routes.
CONFIG_ACTOR = "torca:config"
#: Who makes the queues of projects at the upgrade to one rule.
UPGRADE_ACTOR = "torca:upgrade"
#: Who closes and opens the queues in a reconcile pass.
RECONCILE_ACTOR = "torca:reconcile"
#: A queue is closed only when every ticket in it is in one of these states, by hand or by itself.
FINISHED_STATES = (ItemState.DONE, ItemState.CANCELLED)
#: Every other state keeps a queue open (a state added later does too): held, ready, claimed,
#: running, in review, blocked and retry. Worked out from :data:`FINISHED_STATES` so the rule by
#: hand and the one at a reconcile pass cannot differ.
OPEN_STATES = tuple(s for s in ItemState if s not in FINISHED_STATES)
#: ``origin`` of a queue made by a person, a route or the upgrade, and of one a hand-over made.
PERSON = "person"
HANDOVER = "handover"
#: A ticket can be moved to another queue only while it waits.
MOVABLE_STATES = (ItemState.HELD, ItemState.READY)

Keep = Literal["keep"]

Guard = Callable[["Queue"], None]
"""Runs inside the transaction of a change with the queue as it is there; raises
:class:`QueueStale` when it is no longer as the person saw it (a request's ``expect``)."""


class QueueNotFound(LookupError):
    """No queue, old name or id matches (or no ticket with that id)."""


class QueueConflict(ValueError):
    """The change does not fit the present state, such as a name that is taken."""


class QueueStale(QueueConflict):
    """The queue changed after the person who asked saw it (raised by a :data:`Guard`)."""


@dataclass(frozen=True, slots=True)
class Queue:
    """One row of ``queues``."""

    id: str
    name: str
    priority: str
    weight: int
    max_running: int | None
    route: str | None
    is_default: bool
    created_at: datetime
    created_by: str
    changed_at: datetime
    changed_by: str
    deleted_at: datetime | None = None
    deleted_by: str | None = None
    machines: tuple[str, ...] | None = None
    """The selectors of the machines it may use; ``None`` is any machine (QUEUES-MACHINES)."""
    base: str | None = None
    """The base branch of its tickets that name none; ``None``: the project's (LEAN-TICKET-BASE)."""
    closed_at: datetime | None = None
    """When the queue was closed; ``None`` while it is open (LEAN-QUEUE-CLOSE)."""
    origin: str = PERSON
    """``person`` or ``handover``: how the queue was made. Only a hand-over's closes by itself."""
    budget_day_usd: float | None = None
    budget_day_jobs: int | None = None
    budget_month_usd: float | None = None
    budget_month_jobs: int | None = None
    """The most dollars and finished jobs per day and per month; ``None`` is no cap."""
    tags: tuple[str, ...] = ()
    """What the queue is about (QUEUE-TAGS): sorted, without doubles, at most 10. Nothing reads
    them to decide: the planner, the forecast, budgets and closing ignore them."""

    def settings(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name,
            "priority": self.priority,
            "weight": self.weight,
            "max_running": self.max_running,
            "default": self.is_default,
        }
        if self.machines is not None:
            out["machines"] = list(self.machines)
        if self.base is not None:
            out["base"] = self.base
        if self.tags:
            out["tags"] = list(self.tags)
        for key in rules.BUDGET_KEYS:
            if getattr(self, key) is not None:
                out[key] = getattr(self, key)
        return out


@dataclass(frozen=True, slots=True)
class QueueEvent:
    """One row of ``queue_events``."""

    id: int
    queue_id: str
    ts: datetime
    actor: str
    what: str
    old: dict[str, Any]
    new: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Change:
    """What a change left. ``changed`` is False when nothing was written; ``alias`` is the old
    name the queue was given by."""

    queue: Queue
    changed: bool
    alias: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)


# ------------------------------------------------------------------------------------- rows


def _stamp(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _time(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)


def _queue(row: sqlite3.Row) -> Queue:
    return Queue(
        id=row["id"],
        name=row["name"],
        priority=row["priority"],
        weight=int(row["weight"]),
        max_running=row["max_running"],
        route=row["route"],
        is_default=bool(row["is_default"]),
        created_at=datetime.fromisoformat(row["created_at"]),
        created_by=row["created_by"],
        changed_at=datetime.fromisoformat(row["changed_at"]),
        changed_by=row["changed_by"],
        deleted_at=_time(row["deleted_at"]),
        deleted_by=row["deleted_by"],
        machines=_machines(row),
        base=row["base"] if "base" in row.keys() else None,  # noqa: SIM118 - sqlite3.Row
        closed_at=_time(row["closed_at"]) if "closed_at" in row.keys() else None,  # noqa: SIM118
        origin=row["origin"] if "origin" in row.keys() else PERSON,  # noqa: SIM118 - sqlite3.Row
        tags=tuple(json.loads(row["tags"])) if "tags" in row.keys() else (),  # noqa: SIM118
        **{k: row[k] for k in rules.BUDGET_KEYS if k in row.keys()},  # noqa: SIM118
    )


def _machines(row: sqlite3.Row) -> tuple[str, ...] | None:
    text = row["machines"] if "machines" in row.keys() else None  # noqa: SIM118 - sqlite3.Row
    return None if text is None else tuple(json.loads(text))


def _get(db: sqlite3.Connection, queue_id: str) -> Queue:
    return _queue(db.execute("SELECT * FROM queues WHERE id = ?", (queue_id,)).fetchone())


def _default(db: sqlite3.Connection) -> Queue | None:
    row = db.execute("SELECT * FROM queues WHERE is_default = 1").fetchone()
    return None if row is None else _queue(row)


def _event(
    db: sqlite3.Connection,
    queue_id: str,
    now: datetime,
    actor: str,
    what: str,
    old: Mapping[str, Any],
    new: Mapping[str, Any],
) -> None:
    db.execute(
        "INSERT INTO queue_events (queue_id, ts, actor, what, old_json, new_json)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (queue_id, _stamp(now), actor, what, json.dumps(old), json.dumps(new)),
    )


def _touch(db: sqlite3.Connection, queue_id: str, now: datetime, actor: str) -> None:
    db.execute(
        "UPDATE queues SET changed_at = ?, changed_by = ? WHERE id = ?",
        (_stamp(now), actor, queue_id),
    )


# ------------------------------------------------------------------------------------ names


def _holder(db: sqlite3.Connection, name: str, now: datetime, but: str | None = None) -> str | None:
    """Why ``name`` cannot be given to a queue (other than ``but``) now; ``None`` when it can."""
    row = db.execute(
        "SELECT id FROM queues WHERE name = ? AND deleted_at IS NULL AND id IS NOT ?", (name, but)
    ).fetchone()
    if row is not None:
        return f"queue {name!r} exists"
    row = db.execute(
        "SELECT a.until, q.name FROM queue_aliases a JOIN queues q ON q.id = a.queue_id"
        " WHERE a.name = ? AND a.until > ? AND a.queue_id IS NOT ?",
        (name, _stamp(now), but),
    ).fetchone()
    if row is not None:
        until = row["until"][:10]
        return f"{name!r} is the old name of queue {row['name']!r} until {until}"
    row = db.execute(
        "SELECT deleted_at FROM queues WHERE name = ? AND deleted_at > ? AND id IS NOT ?",
        (name, _stamp(now - rules.RESTORE_KEEP), but),
    ).fetchone()
    if row is not None:
        until = (datetime.fromisoformat(row["deleted_at"]) + rules.RESTORE_KEEP).date()
        return f"{name!r} belongs to a deleted queue that can be restored until {until}"
    return None


def _taken(db: sqlite3.Connection, now: datetime) -> Any:  # noqa: ANN401 - a predicate
    def taken(name: str) -> bool:
        return (
            name in rules.RESERVED
            or name == rules.DEFAULT_NAME
            or _holder(db, name, now) is not None
        )

    return taken


def _new_id(db: sqlite3.Connection, rng: random.Random) -> str:
    while True:
        queue_id = rules.new_id(rng)
        if db.execute("SELECT 1 FROM queues WHERE id = ?", (queue_id,)).fetchone() is None:
            return queue_id


def _find(
    db: sqlite3.Connection, ref: str, now: datetime, *, deleted: bool = False
) -> tuple[Queue, str | None]:
    """The queue that ``ref`` (a name, an old name or an id) names, and the old name if one was
    used. ``deleted`` also finds a deleted queue (by id, or by the name it had)."""
    row = db.execute(
        "SELECT * FROM queues WHERE (id = ? OR name = ?) AND deleted_at IS NULL", (ref, ref)
    ).fetchone()
    if row is not None:
        return _queue(row), None
    alias = db.execute(
        "SELECT q.* FROM queue_aliases a JOIN queues q ON q.id = a.queue_id"
        " WHERE a.name = ? AND a.until > ?",
        (ref, _stamp(now)),
    ).fetchone()
    if alias is not None and (deleted or alias["deleted_at"] is None):
        return _queue(alias), ref
    if deleted:
        row = db.execute(
            "SELECT * FROM queues WHERE id = ? OR name = ? ORDER BY deleted_at DESC LIMIT 1",
            (ref, ref),
        ).fetchone()
        if row is not None:
            return _queue(row), None
    raise QueueNotFound(f"no queue {ref!r}")


# ------------------------------------------------------------------------------------ reads


def find_queue(store: Store, ref: str, *, deleted: bool = False) -> tuple[Queue, str | None]:
    """The queue ``ref`` names and the old name used, if any. Raises :class:`QueueNotFound`."""
    with store.read() as db:
        return _find(db, ref, store.clock(), deleted=deleted)


def find_queue_in(db: sqlite3.Connection, ref: str, now: datetime) -> tuple[Queue, str | None]:
    """:func:`find_queue` inside a transaction the caller holds."""
    return _find(db, ref, now)


def list_queues(store: Store, *, deleted: bool = False) -> list[Queue]:
    """The live queues by name (with ``deleted``, the deleted ones as well)."""
    where = "" if deleted else "WHERE deleted_at IS NULL"
    with store.read() as db:
        rows = db.execute(f"SELECT * FROM queues {where} ORDER BY name, id").fetchall()  # noqa: S608
    return [_queue(row) for row in rows]


def queue_events(store: Store, queue_id: str) -> list[QueueEvent]:
    """The events of one queue, oldest first."""
    with store.read() as db:
        rows = db.execute(
            "SELECT * FROM queue_events WHERE queue_id = ? ORDER BY id", (queue_id,)
        ).fetchall()
    return [
        QueueEvent(
            id=row["id"],
            queue_id=row["queue_id"],
            ts=datetime.fromisoformat(row["ts"]),
            actor=row["actor"],
            what=row["what"],
            old=json.loads(row["old_json"]),
            new=json.loads(row["new_json"]),
        )
        for row in rows
    ]


@dataclass(frozen=True)
class QueueMap:
    """What decides the queue of a ticket, read once (:meth:`of`)."""

    queues: dict[str, Queue]
    default: Queue
    by_route: dict[str, str]
    projects: dict[str, str]
    tickets: dict[int, str]
    config: TorcaConfig
    #: Deleted queues that finished tickets still point at, by ticket id.
    gone: dict[int, Queue] = field(default_factory=dict)

    def route_of(self, ticket: Ticket) -> str:
        project = self.config.projects.get(ticket.project)
        return next(
            r
            for r in (
                ticket.overrides.route,
                None if project is None else project.route,
                self.config.defaults.route,
            )
            if r is not None
        )

    def project_queue(self, project: str) -> Queue:
        """The queue of a project's tickets that no person moved."""
        route = (p.route if (p := self.config.projects.get(project)) else None) or (
            self.config.defaults.route
        )
        chosen = rules.pick_queue(
            None, self.projects.get(project), self.by_route.get(route), self.default.id
        )
        return self.queues[chosen]

    def of(self, ticket: Ticket) -> Queue:
        """The queue of ``ticket``: see :func:`torca.queues.pick_queue`. A finished ticket of a
        deleted queue stays in it."""
        if ticket.id in self.gone and ticket.state in FINISHED_STATES:
            return self.gone[ticket.id]
        chosen = rules.pick_queue(
            self.tickets.get(ticket.id),
            self.projects.get(ticket.project),
            self.by_route.get(self.route_of(ticket)),
            self.default.id,
        )
        return self.queues[chosen]

    def of_item(self, ticket: Ticket | None, project: str, route: str) -> Queue:
        """The queue of a work item: of its ``ticket``, or (an item of another tracker, which has
        none) by its project, then its route."""
        if ticket is not None:
            return self.of(ticket)
        chosen = rules.pick_queue(
            None, self.projects.get(project), self.by_route.get(route), self.default.id
        )
        return self.queues[chosen]


def _queue_map(db: sqlite3.Connection, config: TorcaConfig) -> QueueMap:
    live = {
        q.id: q
        for q in map(
            _queue, db.execute("SELECT * FROM queues WHERE deleted_at IS NULL ORDER BY created_at")
        )
    }
    default = next((q for q in live.values() if q.is_default), None)
    if default is None:
        raise QueueNotFound("there is no default queue yet; start the Bridge once")
    by_route: dict[str, str] = {}
    for q in live.values():
        if q.route is not None:
            by_route.setdefault(q.route, q.id)
    projects = {
        r["project"]: r["queue_id"]
        for r in db.execute("SELECT * FROM project_queues")
        if r["queue_id"] in live
    }
    tickets = {
        r["ticket_id"]: r["queue_id"]
        for r in db.execute("SELECT * FROM ticket_queues")
        if r["queue_id"] in live
    }
    gone: dict[int, Queue] = {}
    deleted = {
        q.id: q
        for q in map(_queue, db.execute("SELECT * FROM queues WHERE deleted_at IS NOT NULL"))
    }
    if deleted:
        gone = {
            r["ticket_id"]: deleted[r["queue_id"]]
            for r in db.execute("SELECT * FROM ticket_queues")
            if r["queue_id"] in deleted
        }
    return QueueMap(live, default, by_route, projects, tickets, config, gone)


def queue_map_in(db: sqlite3.Connection, config: TorcaConfig) -> QueueMap:
    """:func:`queue_map` inside a transaction the caller holds."""
    return _queue_map(db, config)


def queue_map(store: Store, config: TorcaConfig) -> QueueMap:
    """A :class:`QueueMap` for many tickets at once."""
    with store.read() as db:
        return _queue_map(db, config)


def queue_bases(
    store: Store, tickets: Iterable[Ticket], config: TorcaConfig | None
) -> dict[int, tuple[str, str]]:
    """The queue name and base branch of each of ``tickets`` whose queue has a base.

    With the configuration the queue is the one of :meth:`QueueMap.of`. Without it (a tracker
    built without one) the queue a person moved the ticket to, else its project's stored queue,
    else the default queue decides: the queue made from a route needs the configuration. A store
    without queues yet gives nothing."""
    wanted = list(tickets)
    if not wanted:
        return {}
    with store.read() as db:
        if config is not None:
            try:
                lookup = _queue_map(db, config)
            except QueueNotFound:
                return {}
            queues, of = lookup.queues, lookup.of
        else:
            live = {
                q.id: q
                for q in map(_queue, db.execute("SELECT * FROM queues WHERE deleted_at IS NULL"))
            }
            default = next((q for q in live.values() if q.is_default), None)
            if default is None or not any(q.base for q in live.values()):
                return {}
            moved = {
                r["ticket_id"]: r["queue_id"] for r in db.execute("SELECT * FROM ticket_queues")
            }
            stored = {
                r["project"]: r["queue_id"] for r in db.execute("SELECT * FROM project_queues")
            }

            def of(ticket: Ticket) -> Queue:
                for found in (moved.get(ticket.id), stored.get(ticket.project)):
                    if found in live:
                        return live[found]
                return default

            queues = live
    out: dict[int, tuple[str, str]] = {}
    if not any(q.base for q in queues.values()):
        return out
    for ticket in wanted:
        queue = of(ticket)
        if queue.base:
            out[ticket.id] = (queue.name, queue.base)
    return out


def queue_of_ticket(store: Store, ticket: Ticket, config: TorcaConfig) -> Queue:
    """The queue of one ticket: the queue a person moved it to, else its project's stored queue,
    else the queue made from its route, else the default queue."""
    return queue_map(store, config).of(ticket)


def queue_id_of_item(
    store: Store, config: TorcaConfig, ticket_id: int | None, project: str, route: str
) -> str | None:
    """The queue id for the tag of a run that is submitted outside an intake pass (a requeue, or
    the repair of a claim without a run); ``None`` while the store has no queues."""
    try:
        lookup = queue_map(store, config)
    except QueueNotFound:
        return None
    ticket = store.get_ticket(ticket_id) if ticket_id is not None else None
    return lookup.of_item(ticket, project, route).id


def share_pct(queue: Queue, queues: Iterable[Queue]) -> float:
    """The share of ``queue``, in per cent, as the planner gives it: its weight over the weights
    of the open queues of the same priority (a higher priority goes first, whatever the weights).
    A deleted or closed queue has none, and does not count for the others.
    Rounded to one place, so the same queues always give the same number."""
    if queue.deleted_at is not None or queue.closed_at is not None:
        return 0.0
    total = sum(
        max(1, q.weight)
        for q in queues
        if q.deleted_at is None
        and q.closed_at is None
        and q.priority == queue.priority
        and q.id != queue.id
    ) + max(1, queue.weight)
    return round(100 * max(1, queue.weight) / total, 1)


# ---------------------------------------------------------------------------------- changes


def _make_default(db: sqlite3.Connection, queue_id: str, now: datetime, actor: str) -> str | None:
    """Move the default flag to ``queue_id``; the id of the queue that had it."""
    before = _default(db)
    if before is not None and before.name == rules.DEFAULT_NAME:
        raise QueueConflict(
            f"queue {rules.DEFAULT_NAME!r} stays the default queue: only the default queue may "
            f"have that name, and torca does not rename queues"
        )
    if before is not None:
        db.execute("UPDATE queues SET is_default = 0 WHERE id = ?", (before.id,))
        _touch(db, before.id, now, actor)
    db.execute("UPDATE queues SET is_default = 1 WHERE id = ?", (queue_id,))
    return None if before is None else before.id


def _insert(
    db: sqlite3.Connection,
    *,
    queue_id: str,
    name: str,
    priority: str,
    weight: int,
    max_running: int | None,
    route: str | None,
    now: datetime,
    actor: str,
    origin: str = PERSON,
    tags: Sequence[str] = (),
) -> None:
    db.execute(
        "INSERT INTO queues (id, name, priority, weight, max_running, route, is_default,"
        " created_at, created_by, changed_at, changed_by) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)",
        (
            queue_id,
            name,
            priority,
            weight,
            max_running,
            route,
            _stamp(now),
            actor,
            _stamp(now),
            actor,
        ),
    )
    if origin != PERSON:  # a store of the version before has no such column
        db.execute("UPDATE queues SET origin = ? WHERE id = ?", (origin, queue_id))
    if tags:
        db.execute("UPDATE queues SET tags = ? WHERE id = ?", (json.dumps(list(tags)), queue_id))


def _check_base(base: str) -> str:
    try:
        return check_base(base)
    except ValueError as error:
        raise rules.QueueRuleError(f"base: {error}") from None


def _check_priority(priority: str) -> str:
    if priority not in rules.PRIORITIES:
        raise rules.QueueRuleError(
            f"priority must be one of {', '.join(rules.PRIORITIES)}, not {priority!r}"
        )
    return priority


def add_queue(
    store: Store,
    name: str | None = None,
    *,
    priority: str = "normal",
    weight: int = 1,
    max_running: int | None = None,
    default: bool = False,
    actor: str,
    rng: random.Random | None = None,
    projects: Sequence[str] = (),
    config: TorcaConfig | None = None,
    machines: Sequence[str] | None = None,
    base: str | None = None,
    tags: Sequence[str] = (),
) -> Change:
    """Make a queue; without ``name`` one is drawn (:func:`torca.queues.generate_name`).
    ``machines`` ``None`` lets it use any machine. ``base`` is the base branch of its tickets that
    name none.

    ``projects`` are stored in the new queue in the same transaction (an ``assign`` event): all of
    it is done, or nothing. The caller checks that they exist."""
    rng = rng or random.SystemRandom()
    _check_priority(priority)
    rules.check_weight(weight)
    rules.check_max_running(max_running)
    if base is not None:
        base = _check_base(base)
    tags = rules.check_tags(tags)
    if name is not None:
        rules.check_name(name, default=default)
    now = store.clock()
    with store.transaction() as db:
        if name is None:
            name = rules.generate_name(_taken(db, now), rng)
        elif (why := _holder(db, name, now)) is not None:
            raise QueueConflict(why)
        queue_id = _new_id(db, rng)
        _insert(
            db,
            queue_id=queue_id,
            name=name,
            priority=priority,
            weight=weight,
            max_running=max_running,
            route=None,
            now=now,
            actor=actor,
            tags=tags,
        )
        if machines is not None:
            db.execute(
                "UPDATE queues SET machines = ? WHERE id = ?",
                (json.dumps(list(check_selectors(machines))), queue_id),
            )
        if base is not None:
            db.execute("UPDATE queues SET base = ? WHERE id = ?", (base, queue_id))
        old: dict[str, Any] = {}
        if default:
            old["default_was"] = _make_default(db, queue_id, now, actor)
        queue = _get(db, queue_id)
        _event(db, queue_id, now, actor, "add", old, queue.settings())
        detail: dict[str, Any] = {}
        if old.get("default_was") is not None:
            detail["default_was"] = old["default_was"]
        if projects:
            assigned = _assign_in(db, queue, None, projects, (), now, actor, config)
            detail.update(assigned.detail)
        return Change(queue, True, detail=detail)


def set_queue(
    store: Store,
    ref: str,
    *,
    priority: str | None = None,
    weight: int | None = None,
    max_running: int | Keep | None = "keep",
    default: bool = False,
    machines: Sequence[str] | Keep | None = "keep",
    base: str | Keep | None = "keep",
    budget: Mapping[str, float | None] | None = None,
    actor: str,
    guard: Guard | None = None,
) -> Change:
    """Change a queue's settings; ``budget`` maps some of :data:`torca.queues.BUDGET_KEYS` to a
    cap or ``None`` (no cap); ``default`` moves the default flag to it. ``machines``
    ``None`` lets the queue use any machine again, a list binds it (``"keep"``: unchanged).
    ``base`` ``None`` clears the queue's base branch (``"keep"``: unchanged).

    ``detail`` holds ``old`` and ``new``: the settings that changed, before and after
    (``default_was`` is the queue that was the default before)."""
    if priority is not None:
        _check_priority(priority)
    if weight is not None:
        rules.check_weight(weight)
    if max_running != "keep":
        rules.check_max_running(max_running)
    if machines != "keep" and machines is not None:
        machines = list(check_selectors(machines))
    if base != "keep" and base is not None:
        base = _check_base(base)
    caps = {k: rules.check_budget(k, v) for k, v in (budget or {}).items()}
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        wanted: dict[str, Any] = dict(caps)
        if priority is not None:
            wanted["priority"] = priority
        if weight is not None:
            wanted["weight"] = weight
        if max_running != "keep":
            wanted["max_running"] = max_running
        if machines != "keep":
            wanted["machines"] = machines
        if base != "keep":
            wanted["base"] = base
        have = queue.settings()
        have.setdefault("machines", None)
        have.setdefault("base", None)
        for key in rules.BUDGET_KEYS:
            have.setdefault(key, None)
        new = {k: v for k, v in wanted.items() if have[k] != v}
        old = {k: have[k] for k in new}
        if default and not queue.is_default:
            old["default"], new["default"] = False, True
            old["default_was"] = _make_default(db, queue.id, now, actor)
        if not new:
            return Change(queue, False, alias)
        columns = {k: v for k, v in new.items() if k in ("priority", "weight", "max_running")}
        for column, value in columns.items():
            # ``column`` is one of three names above; values go through parameters.
            db.execute(f"UPDATE queues SET {column} = ? WHERE id = ?", (value, queue.id))  # noqa: S608
        if "machines" in new:
            text = None if new["machines"] is None else json.dumps(new["machines"])
            db.execute("UPDATE queues SET machines = ? WHERE id = ?", (text, queue.id))
        if "base" in new:
            db.execute("UPDATE queues SET base = ? WHERE id = ?", (new["base"], queue.id))
        for key in rules.BUDGET_KEYS:
            if key in new:
                # ``key`` is one of the four names of BUDGET_KEYS; the value is a parameter.
                db.execute(f"UPDATE queues SET {key} = ? WHERE id = ?", (new[key], queue.id))  # noqa: S608
        _touch(db, queue.id, now, actor)
        _event(db, queue.id, now, actor, "set", old, new)
        return Change(_get(db, queue.id), True, alias, detail={"old": old, "new": new})


def tag_queue(
    store: Store,
    ref: str,
    *,
    add: Sequence[str] = (),
    remove: Sequence[str] = (),
    actor: str,
    guard: Guard | None = None,
) -> Change:
    """Add and remove tags of a queue (a closed or deleted-looking one too: it stays as it is).
    One ``tag`` event holds the tags before and after; the same tags again write nothing and
    leave ``changed_at`` alone. Tags never change what a queue does."""
    adding = rules.check_tags(add)
    removing = rules.check_tags(remove)
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        wanted = rules.check_tags([*(set(queue.tags) - set(removing)), *adding])
        if wanted == queue.tags:
            return Change(queue, False, alias)
        db.execute("UPDATE queues SET tags = ? WHERE id = ?", (json.dumps(list(wanted)), queue.id))
        _touch(db, queue.id, now, actor)
        old, new = {"tags": list(queue.tags)}, {"tags": list(wanted)}
        _event(db, queue.id, now, actor, "tag", old, new)
        return Change(_get(db, queue.id), True, alias, detail={"old": old, "new": new})


def rename_queue(
    store: Store, ref: str, new_name: str, *, actor: str, guard: Guard | None = None
) -> Change:
    """Give a queue a new name. The id stays; the old name is an alias for
    :data:`torca.queues.ALIAS_KEEP`. ``detail["old_name"]`` is the name it had."""
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        rules.check_name(new_name, default=queue.is_default)
        if new_name == queue.name:
            return Change(queue, False, alias)
        if (why := _holder(db, new_name, now, but=queue.id)) is not None:
            raise QueueConflict(why)
        db.execute("DELETE FROM queue_aliases WHERE name IN (?, ?)", (new_name, queue.name))
        db.execute(
            "INSERT INTO queue_aliases (name, queue_id, until) VALUES (?, ?, ?)",
            (queue.name, queue.id, _stamp(now + rules.ALIAS_KEEP)),
        )
        db.execute("UPDATE queues SET name = ? WHERE id = ?", (new_name, queue.id))
        _touch(db, queue.id, now, actor)
        _event(db, queue.id, now, actor, "rename", {"name": queue.name}, {"name": new_name})
        return Change(_get(db, queue.id), True, alias, detail={"old_name": queue.name})


def delete_queue(
    store: Store,
    ref: str,
    *,
    actor: str,
    config: TorcaConfig,
    guard: Guard | None = None,
) -> Change:
    """Delete a queue (softly). Refused while it has a ticket that is not done or cancelled, and
    the catch-all queue. The projects stored in it go back to their route; finished tickets keep
    pointing at the deleted queue, so its record stays true."""
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        if queue.is_default:
            raise QueueConflict(
                f"queue {queue.name!r} holds the tickets that have no queue of their own and "
                "cannot be deleted"
            )
        if busy := _tickets_by_queue(db, config, OPEN_STATES).get(queue.id):
            raise QueueConflict(
                f"queue {queue.name!r} has {busy} ticket(s) that are not done or cancelled: "
                "move them with `torca queue assign <queue> --ticket <id>` or stop them with "
                "`torca ticket cancel <id>`, then delete the queue"
            )
        projects = [
            r[0]
            for r in db.execute(
                "SELECT project FROM project_queues WHERE queue_id = ? ORDER BY project",
                (queue.id,),
            )
        ]
        # Finished tickets that reach this queue only through a project keep naming it.
        lookup = _queue_map(db, config)
        for (ticket_id,) in db.execute(
            "SELECT id FROM tickets WHERE state IN (?, ?)", tuple(s.value for s in FINISHED_STATES)
        ).fetchall():
            ticket = Store.find_ticket(db, ticket_id)
            if (
                ticket is not None
                and ticket.id not in lookup.tickets
                and ticket.id not in lookup.gone
                and lookup.of(ticket).id == queue.id
            ):
                db.execute(
                    "INSERT INTO ticket_queues (ticket_id, queue_id) VALUES (?, ?)",
                    (ticket.id, queue.id),
                )
        db.execute("DELETE FROM project_queues WHERE queue_id = ?", (queue.id,))
        db.execute(
            "UPDATE queues SET deleted_at = ?, deleted_by = ? WHERE id = ?",
            (_stamp(now), actor, queue.id),
        )
        _touch(db, queue.id, now, actor)
        moved = {"projects": projects, "tickets": [], "moved_to": None}
        _event(db, queue.id, now, actor, "delete", moved, {"deleted": True})
        return Change(_get(db, queue.id), True, alias, detail=moved)


def restore_queue(store: Store, ref: str, *, actor: str, guard: Guard | None = None) -> Change:
    """Bring back a deleted queue within :data:`torca.queues.RESTORE_KEEP`: its id, name and
    settings, the projects still in the queue they were moved to, and the moved tickets that have
    not started."""
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now, deleted=True)
        if guard is not None:
            guard(queue)
        if queue.deleted_at is None:
            return Change(queue, False, alias)
        if queue.deleted_at <= now - rules.RESTORE_KEEP:
            days = rules.RESTORE_KEEP.days
            raise QueueConflict(
                f"queue {queue.name!r} was deleted more than {days} days ago; it cannot be restored"
            )
        if (why := _holder(db, queue.name, now, but=queue.id)) is not None:
            raise QueueConflict(why)
        row = db.execute(
            "SELECT old_json FROM queue_events WHERE queue_id = ? AND what = 'delete'"
            " ORDER BY id DESC LIMIT 1",
            (queue.id,),
        ).fetchone()
        moved = json.loads(row["old_json"]) if row is not None else {}
        moved_to = moved.get("moved_to")
        projects = [
            p
            for p in moved.get("projects", [])
            if (
                db.execute(
                    "INSERT OR IGNORE INTO project_queues (project, queue_id) VALUES (?, ?)",
                    (p, queue.id),
                ).rowcount
                if moved_to is None
                else db.execute(
                    "UPDATE project_queues SET queue_id = ? WHERE project = ? AND queue_id = ?",
                    (queue.id, p, moved_to),
                ).rowcount
            )
        ]
        waiting = tuple(s.value for s in MOVABLE_STATES)
        tickets = [
            t
            for t in moved.get("tickets", [])
            if db.execute(
                "UPDATE ticket_queues SET queue_id = ? WHERE ticket_id = ? AND queue_id = ?"
                " AND ticket_id IN (SELECT id FROM tickets WHERE state IN (?, ?))",
                (queue.id, t, moved_to, *waiting),
            ).rowcount
        ]
        db.execute(
            "UPDATE queues SET deleted_at = NULL, deleted_by = NULL WHERE id = ?", (queue.id,)
        )
        _touch(db, queue.id, now, actor)
        back = {"projects": projects, "tickets": tickets}
        _event(db, queue.id, now, actor, "restore", {"deleted": True}, back)
        return Change(_get(db, queue.id), True, alias, detail=back)


def _assign(
    db: sqlite3.Connection,
    table: Literal["project_queues", "ticket_queues"],
    key: str,
    values: Sequence[str | int],
    queue: Queue,
    now: datetime,
    actor: str,
) -> dict[str, Any]:
    old: dict[str, str | None] = {}
    for value in dict.fromkeys(values):
        row = db.execute(
            f"SELECT queue_id FROM {table} WHERE {key} = ?",  # noqa: S608 - constants
            (value,),
        ).fetchone()
        before = None if row is None else row["queue_id"]
        if before == queue.id:
            continue
        old[str(value)] = before
        db.execute(
            f"INSERT INTO {table} ({key}, queue_id) VALUES (?, ?)"  # noqa: S608 - constants
            f" ON CONFLICT ({key}) DO UPDATE SET queue_id = excluded.queue_id",
            (value, queue.id),
        )
    return old


def assign_queue(
    store: Store,
    ref: str,
    *,
    projects: Iterable[str] = (),
    tickets: Iterable[int] = (),
    actor: str,
    guard: Guard | None = None,
    config: TorcaConfig | None = None,
) -> Change:
    """Store ``projects`` in the queue ``ref`` and move ``tickets`` to it, in one transaction.

    The catch-all queue is never the queue a person gave a project: ``projects`` assigned to it
    forget their stored queue instead (the undo of an assign sends that).

    The caller checks that the projects exist; each ticket must exist and be held or ready. With
    ``config``, ``detail`` also holds ``old_projects`` and ``old_tickets``: the queue each one was
    in before, for an undo: a ticket's by :meth:`QueueMap.of`, a project's the one a person gave
    it, else the catch-all.
    """
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        return _assign_in(db, queue, alias, projects, tickets, now, actor, config)


def _assign_in(
    db: sqlite3.Connection,
    queue: Queue,
    alias: str | None,
    projects: Iterable[str],
    tickets: Iterable[int],
    now: datetime,
    actor: str,
    config: TorcaConfig | None,
) -> Change:
    project_list = list(dict.fromkeys(projects))
    ticket_list = list(dict.fromkeys(tickets))
    found: list[Ticket] = []
    for ticket_id in ticket_list:
        ticket = Store.find_ticket(db, ticket_id)
        if ticket is None:
            raise QueueNotFound(f"no ticket {ticket_id}")
        if ticket.state not in MOVABLE_STATES:
            raise QueueConflict(
                f"ticket {ticket_id} is {ticket.state.value}; only a held or ready ticket "
                "can be moved to another queue"
            )
        found.append(ticket)
    before: dict[str, dict[str, str]] = {}
    if config is not None and (project_list or found):
        lookup = _queue_map(db, config)
        # A project no person gave a queue has the catch-all as its old one, also when its
        # route has a queue: assigning it back there forgets the stored queue.
        before["projects"] = {p: person_queue_in(db, p) or lookup.default.id for p in project_list}
        before["tickets"] = {str(t.id): lookup.of(t).id for t in found}
    old: dict[str, Any] = {}
    new: dict[str, Any] = {}
    detail: dict[str, Any] = {}
    if queue.is_default:
        gone = [
            p for p in project_list if unassign_project_in(db, p, now=now, actor=actor) is not None
        ]
        if gone:
            detail["projects"] = sorted(gone)
            if before:
                detail["old_projects"] = {p: before["projects"][p] for p in sorted(gone)}
        project_list = []
    moved = _assign(db, "project_queues", "project", project_list, queue, now, actor)
    if moved:
        old["projects"], new["projects"] = moved, dict.fromkeys(moved, queue.id)
        detail["projects"] = sorted(moved)
        if before:
            detail["old_projects"] = {p: before["projects"][p] for p in sorted(moved)}
    moved = _assign(db, "ticket_queues", "ticket_id", ticket_list, queue, now, actor)
    if moved:
        old["tickets"], new["tickets"] = moved, dict.fromkeys(moved, queue.id)
        detail["tickets"] = sorted(int(t) for t in moved)
        if before:
            detail["old_tickets"] = {t: before["tickets"][t] for t in sorted(moved, key=int)}
    if not new:
        return Change(queue, bool(detail), alias, detail=detail)
    _event(db, queue.id, now, actor, "assign", old, new)
    if "tickets" in new and queue.closed_at is not None:
        _reopen_in(db, queue, now, actor)
        queue = _get(db, queue.id)
    return Change(queue, True, alias, detail=detail)


@dataclass(frozen=True, slots=True)
class HandOver:
    """The queue a new ticket named. ``created``: it was made for this ticket (or earlier in the
    same call); ``settings_kept``: details were given for a queue that already existed and differ
    from its own, and were not applied."""

    queue: Queue
    created: bool
    settings_kept: bool = False


def _unknown(db: sqlite3.Connection, name: str, now: datetime) -> str:
    """The refusal for a queue name no queue has: a hand-over never makes a queue with a name."""
    names = [r["name"] for r in db.execute("SELECT name FROM queues WHERE deleted_at IS NULL")]
    names += [
        r["name"]
        for r in db.execute("SELECT name FROM queue_aliases WHERE until > ?", (_stamp(now),))
    ]
    close = difflib.get_close_matches(name, names, n=1, cutoff=0.5)
    hint = f"; the closest queue is {close[0]!r}" if close else ""
    return (
        f"no queue {name!r}{hint}. torca names new queues: leave the queue out of a story file, "
        f"or use {NEW!r}, for a new one"
    )


def queue_spec_problem(db: sqlite3.Connection, spec: QueueSpec, now: datetime) -> str | None:
    """Why a hand-over naming ``spec`` would be refused (no queue has the name, or it is the
    catch-all), or ``None``. Writes nothing."""
    if spec.is_new:
        return None
    try:
        queue, _ = _find(db, spec.name, now)
    except QueueNotFound:
        return _unknown(db, spec.name, now)
    return DEFAULT_REFUSED if queue.is_default else None


def _ensure_in(
    db: sqlite3.Connection,
    spec: QueueSpec,
    now: datetime,
    actor: str,
    rng: random.Random | None,
    generated: bool,
) -> HandOver:
    """The live queue ``spec`` names (its name or an old name within 30 days). An existing queue is
    never changed. A name no queue has is refused, unless torca drew it (``generated``): then the
    queue is made with the given details."""
    details = spec.details()
    try:
        queue, _ = _find(db, spec.name, now)
    except QueueNotFound:
        pass
    else:
        if queue.is_default:
            raise QueueConflict(DEFAULT_REFUSED)
        settings = queue.settings()
        settings.setdefault("base", None)
        settings.setdefault("tags", [])
        kept = any(settings[key] != value for key, value in details.items())
        return HandOver(queue, False, kept)
    if not generated:
        raise QueueConflict(_unknown(db, spec.name, now))
    queue_id = _new_id(db, rng or random.SystemRandom())
    _insert(
        db,
        queue_id=queue_id,
        name=spec.name,
        priority=spec.priority or "normal",
        weight=spec.weight or 1,
        max_running=None if spec.max_running in (None, "none") else int(spec.max_running),
        route=None,
        now=now,
        actor=actor,
        origin=HANDOVER,
        tags=spec.tags or (),
    )
    if spec.base is not None:
        db.execute("UPDATE queues SET base = ? WHERE id = ?", (spec.base, queue_id))
    queue = _get(db, queue_id)
    _event(db, queue_id, now, actor, "add", {}, queue.settings())
    return HandOver(queue, True)


def hand_over_in(
    db: sqlite3.Connection,
    ticket_id: int,
    spec: QueueSpec,
    *,
    now: datetime,
    actor: str,
    config: TorcaConfig | None = None,
    rng: random.Random | None = None,
    made: Collection[str] = (),
    generated: bool = False,
) -> HandOver:
    """Put a new ticket in the queue ``spec`` names, inside the caller's transaction: the queue is
    made first when it is missing, then the ticket is assigned as ``torca queue assign <q>
    --ticket <id>`` does (:func:`_assign_in`). Nothing is left when the caller's transaction is
    rolled back, so a refused ticket leaves no queue.

    ``made`` holds the ids of the queues made earlier in the same call: they stay ``created``.
    ``generated``: ``spec`` carries a name torca drew for ``new``; only then is a queue made. Any
    other name must be a queue that exists (a name, an old name or an id), else
    :class:`QueueConflict`."""
    result = _ensure_in(db, spec, now, actor, rng, generated)
    if result.queue.id in made:
        result = HandOver(result.queue, True, result.settings_kept)
    _assign_in(db, result.queue, None, (), (ticket_id,), now, actor, config)
    # The ticket opened a closed queue again; the answer shows the queue as it is now.
    return HandOver(_get(db, result.queue.id), result.created, result.settings_kept)


def queue_name_of_in(db: sqlite3.Connection, ticket: Ticket, config: TorcaConfig) -> str | None:
    """The name of the queue ``ticket`` is in, read inside a transaction the caller holds;
    ``None`` while the store has no queues."""
    try:
        return _queue_map(db, config).of(ticket).name
    except QueueNotFound:
        return None


def move_ticket_in(
    db: sqlite3.Connection,
    ticket_id: int,
    ref: str,
    *,
    now: datetime,
    actor: str,
    config: TorcaConfig,
) -> Change:
    """Move one held or ready ticket to the existing queue ``ref`` (a name, an old name or an id)
    inside a transaction the caller holds. A queue is never made here: an unknown ``ref`` raises
    :class:`QueueNotFound`."""
    queue, alias = _find(db, ref, now)
    return _assign_in(db, queue, alias, (), (ticket_id,), now, actor, config)


def assign_project_in(
    db: sqlite3.Connection,
    ref: str,
    project: str,
    *,
    now: datetime,
    actor: str,
    config: TorcaConfig,
) -> Change:
    """:func:`assign_queue` of one project inside a transaction the caller holds (``torca project
    set --queue``: the same change as ``torca queue assign <q> --project <p>``)."""
    queue, alias = _find(db, ref, now)
    if queue.is_default:
        raise QueueConflict(DEFAULT_REFUSED)
    return _assign_in(db, queue, alias, [project], (), now, actor, config)


def project_queue_in(db: sqlite3.Connection, config: TorcaConfig, project: str) -> str | None:
    """The id of the queue of ``project``'s tickets (:meth:`QueueMap.project_queue`), read inside
    a transaction the caller holds; ``None`` while the store has no queues."""
    try:
        return _queue_map(db, config).project_queue(project).id
    except QueueNotFound:
        return None


def stored_project_queue_in(db: sqlite3.Connection, project: str) -> str | None:
    """The queue id a person stored for ``project``, or ``None``."""
    row = db.execute("SELECT queue_id FROM project_queues WHERE project = ?", (project,)).fetchone()
    return None if row is None else str(row["queue_id"])


def person_queue_in(db: sqlite3.Connection, project: str) -> str | None:
    """The queue a person gave ``project``, where its new tickets go, or ``None``. A stored
    catch-all queue does not count: deleting a queue used to move its projects there."""
    row = db.execute(
        "SELECT p.queue_id FROM project_queues p JOIN queues q ON q.id = p.queue_id"
        " WHERE p.project = ? AND q.is_default = 0",
        (project,),
    ).fetchone()
    return None if row is None else str(row["queue_id"])


def unassign_project_in(
    db: sqlite3.Connection, project: str, *, now: datetime, actor: str
) -> str | None:
    """Forget the queue stored for ``project`` (its tickets go by their route again), inside a
    transaction the caller holds: one ``unassign`` event of the old queue. Returns the old queue
    id; ``None``, and nothing written, when none was stored."""
    old = stored_project_queue_in(db, project)
    if old is None:
        return None
    db.execute("DELETE FROM project_queues WHERE project = ?", (project,))
    _event(
        db, old, now, actor, "unassign", {"projects": {project: old}}, {"projects": {project: None}}
    )
    return old


# ------------------------------------------------------------------------------ close and open


def _tickets_by_queue(
    db: sqlite3.Connection, config: TorcaConfig, states: Sequence[ItemState]
) -> dict[str, int]:
    """How many tickets in ``states`` each queue (by id) has, by :meth:`QueueMap.of`."""
    lookup = _queue_map(db, config)
    marks = ", ".join("?" * len(states))
    ids = [
        r[0]
        for r in db.execute(
            f"SELECT id FROM tickets WHERE state IN ({marks})",  # noqa: S608 - only marks
            [s.value for s in states],
        )
    ]
    counts: dict[str, int] = {}
    for ticket_id in ids:
        ticket = Store.find_ticket(db, ticket_id)
        if ticket is not None:
            queue_id = lookup.of(ticket).id
            counts[queue_id] = counts.get(queue_id, 0) + 1
    return counts


def _close_in(db: sqlite3.Connection, queue: Queue, now: datetime, actor: str) -> None:
    db.execute("UPDATE queues SET closed_at = ? WHERE id = ?", (_stamp(now), queue.id))
    _touch(db, queue.id, now, actor)
    _event(db, queue.id, now, actor, "close", {"closed_at": None}, {"closed_at": _stamp(now)})


def _reopen_in(db: sqlite3.Connection, queue: Queue, now: datetime, actor: str) -> None:
    db.execute("UPDATE queues SET closed_at = NULL WHERE id = ?", (queue.id,))
    _touch(db, queue.id, now, actor)
    old = None if queue.closed_at is None else _stamp(queue.closed_at)
    _event(db, queue.id, now, actor, "reopen", {"closed_at": old}, {"closed_at": None})


def close_queue(
    store: Store,
    ref: str,
    *,
    config: TorcaConfig,
    actor: str,
    guard: Guard | None = None,
) -> Change:
    """Close any queue by hand but the catch-all queue; refused while it has a ticket that is not
    done or cancelled. Nothing is deleted. A queue that is closed already is left as it is."""
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        if queue.is_default:
            raise QueueConflict(f"queue {queue.name!r} is the catch-all queue and cannot be closed")
        if queue.closed_at is not None:
            return Change(queue, False, alias)
        if (n := _tickets_by_queue(db, config, OPEN_STATES).get(queue.id, 0)) > 0:
            raise QueueConflict(
                f"queue {queue.name!r} has {n} ticket{'s' if n != 1 else ''} that "
                "is not done or cancelled; finish or move them first"
            )
        _close_in(db, queue, now, actor)
        return Change(_get(db, queue.id), True, alias)


def reopen_queue(store: Store, ref: str, *, actor: str, guard: Guard | None = None) -> Change:
    """Open a closed queue again, with its settings as they were. An open queue is left as it is."""
    now = store.clock()
    with store.transaction() as db:
        queue, alias = _find(db, ref, now)
        if guard is not None:
            guard(queue)
        if queue.closed_at is None:
            return Change(queue, False, alias)
        _reopen_in(db, queue, now, actor)
        return Change(_get(db, queue.id), True, alias)


def reconcile_closing(
    store: Store, config: TorcaConfig, *, actor: str = RECONCILE_ACTOR
) -> tuple[list[Queue], list[Queue]]:
    """One reconcile pass over the queues, in one transaction: close the queues a hand-over made
    whose tickets are all done or cancelled, and open again a closed queue that has a ticket in any
    other state (held, ready, claimed, running, in review, blocked or retry; also one that an older
    torca closed with a blocked ticket). Returns the queues closed and
    the queues opened. A second run over the same state does nothing.

    Left open, whatever their tickets: the default queue, a queue a person made, a queue of a
    route, a queue with a project stored in it (its tickets of other trackers are not counted), and
    a deleted queue."""
    now = store.clock()
    closed: list[Queue] = []
    reopened: list[Queue] = []
    with store.transaction() as db:
        try:
            busy = _tickets_by_queue(db, config, OPEN_STATES)
        except QueueNotFound:
            return closed, reopened
        stored = {r["queue_id"] for r in db.execute("SELECT queue_id FROM project_queues")}
        for row in db.execute(
            "SELECT * FROM queues WHERE deleted_at IS NULL ORDER BY id"
        ).fetchall():
            queue = _queue(row)
            if queue.closed_at is not None:
                if queue.id in busy:
                    _reopen_in(db, queue, now, actor)
                    reopened.append(_get(db, queue.id))
            elif (
                queue.origin == HANDOVER
                and not queue.is_default
                and queue.route is None
                and queue.id not in busy
                and queue.id not in stored
            ):
                _close_in(db, queue, now, actor)
                closed.append(_get(db, queue.id))
    return closed, reopened


# ----------------------------------------------------------------------------- from config


def _route_queue_name(db: sqlite3.Connection, route: str, now: datetime, *, default: bool) -> str:
    base = rules.name_from_route(route, default=default)
    if _holder(db, base, now) is None:
        return base
    n = 2
    while True:
        suffix = f"-{n}"
        name = base[: rules.MAX_NAME - len(suffix)].rstrip("-") + suffix
        if _holder(db, name, now) is None:
            return name
        n += 1


def ensure_route_queues(
    store: Store, config: TorcaConfig, *, rng: random.Random | None = None
) -> list[Queue]:
    """The queues of the configured routes and the default queue (:func:`_ensure_routes`). It
    does not fold the projects (:func:`fold_projects`): that needs the pauses, so only the intake
    pass runs it, and a command that reads changes nothing more. Returns the queues made."""
    return _ensure_routes(store, config, rng=rng)


def _ensure_routes(
    store: Store, config: TorcaConfig, *, rng: random.Random | None = None
) -> list[Queue]:
    """One queue for every configured route that never had one, and the default queue.

    The queue of a route has the route's name (made valid if need be), priority normal, weight 1,
    no limit and ``route`` set. The queue of route ``default`` (without it, of ``[defaults]
    route``) becomes the default queue when there is none. A queue that ever had the route, even if
    a person renamed or deleted it, counts: it is not made again. Returns the queues it made.
    """
    routes = sorted(config.routes)
    default_route = "default" if "default" in config.routes else config.defaults.route
    with store.read() as db:
        known = {r[0] for r in db.execute("SELECT DISTINCT route FROM queues")}
        has_default = _default(db) is not None
    if has_default and known.issuperset(routes):
        return []
    rng = rng or random.SystemRandom()
    now = store.clock()
    made: list[Queue] = []
    with store.transaction() as db:
        known = {r[0] for r in db.execute("SELECT DISTINCT route FROM queues")}
        has_default = _default(db) is not None
        ordered = sorted(routes, key=lambda r: (r != default_route, r))
        for route in ordered:
            if route in known:
                continue
            make_default = not has_default and route == default_route
            queue_id = _new_id(db, rng)
            _insert(
                db,
                queue_id=queue_id,
                name=_route_queue_name(db, route, now, default=make_default),
                priority="normal",
                weight=1,
                max_running=None,
                route=route,
                now=now,
                actor=CONFIG_ACTOR,
            )
            if make_default:
                _make_default(db, queue_id, now, CONFIG_ACTOR)
                has_default = True
            queue = _get(db, queue_id)
            _event(db, queue_id, now, CONFIG_ACTOR, "add", {}, {**queue.settings(), "route": route})
            made.append(queue)
        if not has_default:
            queue_id = _new_id(db, rng)
            name = (
                rules.DEFAULT_NAME
                if _holder(db, rules.DEFAULT_NAME, now) is None
                else rules.generate_name(_taken(db, now), rng)
            )
            _insert(
                db,
                queue_id=queue_id,
                name=name,
                priority="normal",
                weight=1,
                max_running=None,
                route=None,
                now=now,
                actor=CONFIG_ACTOR,
            )
            _make_default(db, queue_id, now, CONFIG_ACTOR)
            queue = _get(db, queue_id)
            _event(db, queue_id, now, CONFIG_ACTOR, "add", {}, queue.settings())
            made.append(queue)
    return made


# ------------------------------------------------------------------------------ the one rule

_FOLD_STATES = (ItemState.HELD, ItemState.READY, ItemState.CLAIMED, ItemState.RUNNING)


def fold_pending(store: Store) -> bool:
    """True while the one-time step of the upgrade (:func:`fold_projects`) is still to be done."""
    with store.read() as db:
        if (
            db.execute("SELECT 1 FROM sqlite_master WHERE name = 'queue_upgrade'").fetchone()
            is None
        ):
            return False
        row = db.execute("SELECT done_at FROM queue_upgrade WHERE id = 1").fetchone()
        return row is not None and row["done_at"] is None and _default(db) is not None


def _queue_pauses(pauses: Sequence[Pause], queue_id: str, now: datetime) -> list[Pause]:
    scope = PauseScope("queue", queue_id)
    return [p for p in pauses if p.scope == scope and p.active_at(now)]


def _hold_of(queue: Queue, pauses: Sequence[Pause], now: datetime) -> tuple[object, ...]:
    """What a queue's tickets are held by: its machines, base and active pauses (reason, who,
    until)."""
    held = sorted(
        (p.reason.value, p.set_by, "" if p.until is None else p.until.isoformat())
        for p in _queue_pauses(pauses, queue.id, now)
    )
    return (queue.machines, queue.base, held)


def fold_projects(
    store: Store,
    config: TorcaConfig,
    *,
    pauses: Sequence[Pause],
    copy_pauses: Callable[[list[Pause]], None],
    rng: random.Random | None = None,
) -> list[Queue]:
    """The one-time step of the upgrade to one rule (``docs/ticket-queues.md``), run once, in one
    transaction, by the first pass that has the configuration. Returns the queues it made.

    When the fair share over projects was in use at the migration (``queue_upgrade.in_use``): one
    queue per project that has a ticket held, ready, claimed or running, named after the project
    (made valid as a route's is), with the weight and the limit in effect
    (:func:`torca.project_store.values_in_effect`), priority normal, made by a person. The
    project is stored in it; a ticket of it that a person had moved to another queue goes back
    to it, or the order would change. Then every queue but the default that holds no project and
    no such ticket is closed (never deleted). Otherwise the queues stay as they are. Either way the
    step is marked done; it never runs again.

    The new queue takes the machines and base of the queue the project's tickets were in, and
    ``copy_pauses`` gets the active pauses of that queue, moved to the new one, before the step is
    marked done (it raises: nothing is folded). ``pauses`` are the ones now in force. A ticket
    a person or its own route had put in a queue whose machines, base or pauses differ keeps that
    queue."""
    from torca import project_store

    with store.read() as db:
        if (
            db.execute("SELECT 1 FROM sqlite_master WHERE name = 'queue_upgrade'").fetchone()
            is None
        ):
            return []  # a store of an older schema version, not migrated yet
        row = db.execute("SELECT in_use, done_at FROM queue_upgrade WHERE id = 1").fetchone()
        if row is None or row["done_at"] is not None or _default(db) is None:
            return []
    rng = rng or random.SystemRandom()
    now = store.clock()
    made: list[Queue] = []
    with store.transaction() as db:
        row = db.execute("SELECT in_use, done_at FROM queue_upgrade WHERE id = 1").fetchone()
        if row is None or row["done_at"] is not None or _default(db) is None:
            return []
        if row["in_use"]:
            marks = ", ".join("?" * len(_FOLD_STATES))
            projects = [
                r[0]
                for r in db.execute(
                    f"SELECT DISTINCT project FROM tickets WHERE state IN ({marks})"  # noqa: S608
                    " ORDER BY project",
                    [s.value for s in _FOLD_STATES],
                )
            ]
            values = project_store.values_in_effect(config, project_store.stored_in(db))
            lookup = _queue_map(db, config)
            copied: list[Pause] = []
            for project in projects:
                source = lookup.project_queue(project)
                found = values.get(project)
                weight = 1 if found is None else found.weight
                limit = None if found is None else found.max_running
                queue_id = _new_id(db, rng)
                _insert(
                    db,
                    queue_id=queue_id,
                    name=_route_queue_name(db, project, now, default=False),
                    priority="normal",
                    weight=weight,
                    max_running=limit,
                    route=None,
                    now=now,
                    actor=UPGRADE_ACTOR,
                )
                if source.machines is not None:
                    db.execute(
                        "UPDATE queues SET machines = ? WHERE id = ?",
                        (json.dumps(list(source.machines)), queue_id),
                    )
                if source.base is not None:
                    db.execute("UPDATE queues SET base = ? WHERE id = ?", (source.base, queue_id))
                queue = _get(db, queue_id)
                _event(db, queue_id, now, UPGRADE_ACTOR, "add", {}, queue.settings())
                made.append(queue)
                copied += [
                    p.model_copy(
                        update={"scope": PauseScope("queue", queue_id), "changed_at": None}
                    )
                    for p in _queue_pauses(pauses, source.id, now)
                ]
                old = _assign(db, "project_queues", "project", [project], queue, now, UPGRADE_ACTOR)
                if old:
                    _event(
                        db, queue_id, now, UPGRADE_ACTOR, "assign",
                        {"projects": old}, {"projects": {project: queue_id}},
                    )  # fmt: skip
                same = {
                    q.id
                    for q in lookup.queues.values()
                    if _hold_of(q, pauses, now) == _hold_of(source, pauses, now)
                }
                _regroup_tickets(db, project, marks, queue_id, now, same)
                _keep_route_queues(db, lookup, project, marks, now, same)
            if copied:
                copy_pauses(copied)
            _close_empty(db, config, {q.id for q in made}, now)
        db.execute("UPDATE queue_upgrade SET done_at = ? WHERE id = 1", (_stamp(now),))
    return [_reread(store, q.id) for q in made]


def line_in(db: sqlite3.Connection, config: TorcaConfig, ticket: Ticket) -> list[Ticket]:
    """The line ``ticket`` is in: the ``held`` and ``ready`` tickets of its queue, whatever their
    projects, by priority, place, age and id (:data:`torca.store.TICKET_ORDER`), the order the
    planner takes them in."""
    lookup = _queue_map(db, config)
    queue_id = lookup.of(ticket).id
    return [t for t in Store.lines(db) if lookup.of(t).id == queue_id]


def line_in_store(store: Store, config: TorcaConfig, ticket: Ticket) -> list[Ticket]:
    """:func:`line_in` in a read of its own."""
    with store.read() as db:
        return line_in(db, config, ticket)


def line_places(store: Store, config: TorcaConfig) -> dict[int, tuple[str, int]]:
    """``{ticket id: (queue name, place in its queue's line from 1)}`` of every held or ready
    ticket; empty while the store has no queue."""
    with store.read() as db:
        try:
            lookup = _queue_map(db, config)
        except QueueNotFound:
            return {}
        counts: dict[str, int] = {}
        out: dict[int, tuple[str, int]] = {}
        for ticket in Store.lines(db):
            queue = lookup.of(ticket)
            counts[queue.id] = counts.get(queue.id, 0) + 1
            out[ticket.id] = (queue.name, counts[queue.id])
        return out


def budget_fold_pending(store: Store) -> bool:
    """True while the one-time copy of the projects' budget windows (:func:`fold_budgets`) is still
    to be done: after the fold of the projects has run."""
    with store.read() as db:
        if (
            db.execute("SELECT 1 FROM sqlite_master WHERE name = 'queue_upgrade'").fetchone()
            is None
        ):
            return False
        cols = {r["name"] for r in db.execute("PRAGMA table_info(queue_upgrade)")}
        if "budget_done_at" not in cols:
            return False
        row = db.execute(
            "SELECT done_at, budget_done_at FROM queue_upgrade WHERE id = 1"
        ).fetchone()
        return row is not None and row["done_at"] is not None and row["budget_done_at"] is None


def fold_budgets(store: Store, config: TorcaConfig) -> list[Queue]:
    """The one-time step of LEAN-QUEUE-CONTROLS: a project's ``[projects.<p>.budget]`` windows
    are copied to the queue its tickets are in, when that queue holds only that project: the
    default queue too, or somebody with one repository and no queues would lose the cap. A queue
    that already has a window keeps it. A cap of a project that shares its queue has no place:
    it is logged with the command that sets one. One ``set`` event of the upgrade per queue; the
    step is then marked done and never runs again. Returns the queues it changed."""
    if not budget_fold_pending(store):
        return []
    now = store.clock()
    changed: list[str] = []
    lost: list[tuple[str, str]] = []
    with store.transaction() as db:
        row = db.execute("SELECT budget_done_at FROM queue_upgrade WHERE id = 1").fetchone()
        if row is None or row["budget_done_at"] is not None or _default(db) is None:
            return []
        lookup = _queue_map(db, config)
        held: dict[str, set[str]] = {}
        for project in {*config.projects, *lookup.projects}:
            held.setdefault(lookup.project_queue(project).id, set()).add(project)
        for queue_id, projects in held.items():
            queue = lookup.queues[queue_id]
            if len(projects) != 1:
                lost.extend((p, queue.name) for p in sorted(projects) if _has_cap(config, p))
                continue
            (project,) = projects
            if project not in config.projects:
                continue
            table = config.projects[project].budget
            new: dict[str, Any] = {}
            for window in ("day", "month"):
                cap = getattr(table, window)
                if cap is None:
                    continue
                for unit, value in (("usd", cap.max_usd), ("jobs", cap.max_jobs)):
                    key = f"budget_{window}_{unit}"
                    if value is not None and getattr(queue, key) is None:
                        new[key] = value
            if not new:
                continue
            for key, value in new.items():
                db.execute(f"UPDATE queues SET {key} = ? WHERE id = ?", (value, queue_id))  # noqa: S608
            _touch(db, queue_id, now, UPGRADE_ACTOR)
            _event(db, queue_id, now, UPGRADE_ACTOR, "set", dict.fromkeys(new), new)
            changed.append(queue_id)
        db.execute("UPDATE queue_upgrade SET budget_done_at = ? WHERE id = 1", (_stamp(now),))
    for project, name in lost:
        _log.warning(
            "the budget of %s no longer applies: its queue %s holds other repositories too; set a "
            "budget on the queue (torca queue set %s --budget-day-usd N) or give %s its own queue",
            project,
            name,
            name,
            project,
        )
    return [_reread(store, q) for q in changed]


def _has_cap(config: TorcaConfig, project: str) -> bool:
    """True when the profile of ``project`` sets a budget window with a cap in it."""
    if project not in config.projects:
        return False
    table = config.projects[project].budget
    return any(
        cap is not None and (cap.max_usd is not None or cap.max_jobs is not None)
        for cap in (table.day, table.month)
    )


def _reread(store: Store, queue_id: str) -> Queue:
    with store.read() as db:
        return _get(db, queue_id)


def _regroup_tickets(
    db: sqlite3.Connection,
    project: str,
    marks: str,
    queue_id: str,
    now: datetime,
    same: set[str],
) -> None:
    """Forget the queue a person gave to a ticket of ``project`` that is not finished: the
    project's queue holds it, as the project did in the share before. A ticket in a queue not in
    ``same`` (other machines, base or pauses) keeps it."""
    moved = db.execute(
        "SELECT ticket_id, queue_id FROM ticket_queues WHERE queue_id != ? AND ticket_id IN"  # noqa: S608
        f" (SELECT id FROM tickets WHERE project = ? AND state IN ({marks}))",
        [queue_id, project, *[s.value for s in _FOLD_STATES]],
    ).fetchall()
    by_queue: dict[str, dict[str, str]] = {}
    for r in moved:
        if r["queue_id"] not in same:
            continue
        db.execute("DELETE FROM ticket_queues WHERE ticket_id = ?", (r["ticket_id"],))
        by_queue.setdefault(r["queue_id"], {})[str(r["ticket_id"])] = r["queue_id"]
    for old_queue, tickets in by_queue.items():
        _event(
            db, old_queue, now, UPGRADE_ACTOR, "assign",
            {"tickets": tickets}, {"tickets": dict.fromkeys(tickets, queue_id)},
        )  # fmt: skip


def _keep_route_queues(
    db: sqlite3.Connection,
    lookup: QueueMap,
    project: str,
    marks: str,
    now: datetime,
    same: set[str],
) -> None:
    """Store the queue of each ticket of ``project`` that is not finished and that its own route put
    in a queue not in ``same`` (other machines, base or pauses): once the project has a queue, that
    one comes before the route, and the ticket would lose what holds it. ``lookup`` is the state
    before the step."""
    kept: dict[str, dict[str, None]] = {}
    for (ticket_id,) in db.execute(
        f"SELECT id FROM tickets WHERE project = ? AND state IN ({marks}) ORDER BY id",  # noqa: S608
        [project, *[s.value for s in _FOLD_STATES]],
    ).fetchall():
        ticket = Store.find_ticket(db, ticket_id)
        if ticket is None or ticket_id in lookup.tickets:
            continue
        queue = lookup.of(ticket)
        if queue.id in same:
            continue
        _assign(db, "ticket_queues", "ticket_id", [ticket_id], queue, now, UPGRADE_ACTOR)
        kept.setdefault(queue.id, {})[str(ticket_id)] = None
    for queue_id, tickets in kept.items():
        _event(
            db, queue_id, now, UPGRADE_ACTOR, "assign",
            {"tickets": tickets}, {"tickets": dict.fromkeys(tickets, queue_id)},
        )  # fmt: skip


def _close_empty(
    db: sqlite3.Connection, config: TorcaConfig, made: set[str], now: datetime
) -> None:
    """Close the open queues, but the default one and the ones just made, that hold no project
    and no ticket that is not done or cancelled (:data:`OPEN_STATES`)."""
    busy = _tickets_by_queue(db, config, OPEN_STATES)
    stored = {r["queue_id"] for r in db.execute("SELECT queue_id FROM project_queues")}
    for row in db.execute(
        "SELECT * FROM queues WHERE deleted_at IS NULL AND closed_at IS NULL ORDER BY id"
    ).fetchall():
        queue = _queue(row)
        if (
            not queue.is_default
            and queue.id not in made
            and queue.id not in stored
            and queue.id not in busy
        ):
            _close_in(db, queue, now, UPGRADE_ACTOR)
