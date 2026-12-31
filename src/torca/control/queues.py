"""``torca queue``: make, name and change ticket queues (``docs/ticket-queues.md``).

The command line and, later, the web app call these functions. Each one reads the config, makes
the queues of the configured routes that are missing (:func:`torca.queue_store.ensure_route_queues`)
and then does one change in one store transaction.
"""

from __future__ import annotations

import contextlib
import getpass
import socket
import sqlite3
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import Any

from pydantic import Field

from torca import queue_store, repo_store
from torca import queues as rules
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control import machines as machines_control
from torca.core.work_stuck import HoldUp, hold_up
from torca.machines import MachinesError, check_selectors
from torca.model import ItemState
from torca.store import Store, StoreError

__all__ = [
    "QueueChangeView",
    "QueueError",
    "QueueEventView",
    "QueueHoldUp",
    "QueueListView",
    "QueueShowView",
    "QueueSummary",
    "QueueSummaryView",
    "QueueView",
    "actor_here",
    "add_queue",
    "assign",
    "close_queue",
    "delete_queue",
    "list_queues",
    "open_queues",
    "read_queues",
    "rename_queue",
    "reopen_queue",
    "restore_queue",
    "set_queue",
    "show_queue",
    "summarize_queues",
    "tag_queue",
]
_RUNNING = (ItemState.CLAIMED, ItemState.RUNNING)
#: A ready ticket is stuck behind these; a ``held`` one waits for an approval, not for a fix.
_STUCK_ROOTS = (ItemState.BLOCKED, ItemState.CANCELLED)
#: Most tickets ``queue show`` names as holding a queue up.
HOLD_UPS_LISTED = 10


class QueueError(Exception):
    """A queue command that cannot be done (exit 1)."""


class QueueView(ViewModel):
    id: str
    name: str
    priority: str
    weight: int
    #: The queue's weight as a percentage of the weights of the live queues of its priority, as
    #: the planner shares (:func:`torca.queue_store.share_pct`); 0 for a deleted queue.
    share_pct: float
    max_running: int | None
    route: str | None
    default: bool
    projects: list[str]
    running: int
    ready: int
    held: int
    #: Tickets in review, and blocked ones.
    in_review: int = 0
    blocked: int = 0
    #: Tickets that wait for another try.
    retry: int = 0
    #: Ready tickets that wait, directly or through others, for a ticket that is blocked or
    #: cancelled, that does not exist, or in a cycle. A ticket behind a held one is not stuck.
    stuck: int = 0
    #: ``blocked`` or ``stuck`` is above 0.
    needs_attention: bool = False
    created_at: datetime
    created_by: str
    changed_at: datetime
    changed_by: str
    deleted_at: datetime | None = None
    #: When the queue was closed; ``None`` while it is open. A closed queue has no share.
    closed_at: datetime | None = None
    #: How it was made: ``person`` (``queue add``, the web request, a route, or a queue that
    #: existed before queues were closed) or ``handover`` (a ticket named it). Only a hand-over's
    #: closes by itself.
    origin: str = "person"
    #: The machines the queue may use (``host:<name>``, ``label:<label>``); ``None`` is any.
    machines: list[str] | None = None
    #: The base branch of its tickets that name none; ``None``: the project's decides.
    base: str | None = None
    #: The most dollars and finished jobs per day and per month; ``None`` is no cap
    #: (``docs/budgets.md``), and what the present window has used.
    budget_day_usd: float | None = None
    budget_day_jobs: int | None = None
    budget_month_usd: float | None = None
    budget_month_jobs: int | None = None
    used_day_usd: float = 0.0
    used_day_jobs: int = 0
    used_month_usd: float = 0.0
    used_month_jobs: int = 0
    #: When the budget stops it from starting a ticket: the end of the window it is over.
    budget_resumes_at: datetime | None = None
    #: What the queue is about, sorted (QUEUE-TAGS). Always a list. Tags decide nothing: the
    #: planner, the forecast, budgets and closing do not read them.
    tags: list[str] = Field(default_factory=list)


class QueueHoldUp(ViewModel):
    """A ticket that holds up the ready tickets of a queue, with what helps."""

    id: int
    #: Its state, or ``waits for missing ticket N`` / ``in a cycle of waits``.
    state: str
    #: How many ready tickets of the queue wait behind it.
    waiting: int
    #: The command that helps.
    command: str


class QueueListView(ViewModel):
    queues: list[QueueView]


class QueueEventView(ViewModel):
    ts: datetime
    actor: str
    what: str
    old: dict[str, Any]
    new: dict[str, Any]


class QueueShowView(ViewModel):
    queue: QueueView
    #: Old names that still work, with the time they stop.
    aliases: dict[str, datetime]
    events: list[QueueEventView]
    #: The old name given on the command line, if one was.
    old_name: str | None = None
    #: At most :data:`HOLD_UPS_LISTED` tickets that hold the queue up, most waiting first.
    holding_up: list[QueueHoldUp] = Field(default_factory=list)


class QueueChangeView(ViewModel):
    action: str
    queue: QueueView
    #: False when the queue already was as asked: nothing was written.
    changed: bool
    #: The old name given on the command line, if one was.
    old_name: str | None = None
    detail: dict[str, Any] = Field(default_factory=dict)


def _actor() -> str:
    try:
        user = getpass.getuser()
    except (OSError, KeyError):
        user = "unknown"
    return f"cli:{user}@{socket.gethostname().split('.')[0].lower()}"


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except queue_store.QueueNotFound as error:
        raise NotFound(str(error)) from error
    except (rules.QueueRuleError, queue_store.QueueConflict, MachinesError) as error:
        raise QueueError(str(error)) from error
    except (StoreError, sqlite3.Error, OSError) as error:
        raise QueueError(str(error)) from error


def _check_projects(config: TorcaConfig, projects: Sequence[str]) -> None:
    unknown = [p for p in projects if p not in config.projects]
    if unknown:
        raise NotFound(f"no project {', '.join(repr(p) for p in unknown)} in the config")


def read_queues(
    config: TorcaConfig, store: Store
) -> tuple[list[QueueView], dict[str, dict[str, datetime]]]:
    """Every queue, deleted ones too, as :func:`list_queues` shows them, and the old names of each
    that still work with the time each one ends, by queue id. Only reads (the cloud connector);
    :class:`~torca.control.NotFound` while the store has no queue yet."""
    with _errors():
        views = [
            v
            for v in _views(store, config, queue_store.list_queues(store, deleted=True))
            if not _catch_all_hidden(v, routes=False)
        ]
        now = store.clock()
        names: dict[str, dict[str, datetime]] = {}
        with store.read() as db:
            for r in db.execute("SELECT queue_id, name, until FROM queue_aliases ORDER BY name"):
                until = datetime.fromisoformat(r["until"])
                if until > now:
                    names.setdefault(r["queue_id"], {})[r["name"]] = until
    return views, names


DEFAULT_REFUSED = queue_store.DEFAULT_REFUSED


def _unfinished(view: QueueView) -> int:
    return view.running + view.ready + view.held + view.in_review + view.blocked + view.retry


def _catch_all_hidden(view: QueueView, *, routes: bool) -> bool:
    """The queue every ticket without a queue of its own falls into (and, with ``routes``, the
    queue made from a route) is an internal detail: left out while it has no unfinished ticket."""
    return (
        view.deleted_at is None
        and (view.default or (routes and view.route is not None))
        and not _unfinished(view)
    )


def _open(config_path: str | None) -> tuple[TorcaConfig, Store]:
    config = load_config(config_path)
    with _errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        if not store.read_only:
            repo_store.ensure_imported(store, config, actor=_actor())
            queue_store.ensure_route_queues(store, config)
    return config, store


def _views(
    store: Store, config: TorcaConfig, queues: Sequence[queue_store.Queue]
) -> list[QueueView]:
    return _build(store, config, queues)[0]


def _build(
    store: Store, config: TorcaConfig, queues: Sequence[queue_store.Queue]
) -> tuple[list[QueueView], HoldUp, dict[int, str]]:
    """The views, what holds up the ready tickets and the queue id of each ready or blocked
    ticket. The tickets (without their text) and the wait reasons are read once."""
    lookup = queue_store.queue_map(store, config)
    counts: Counter[tuple[str, str]] = Counter()
    tickets = store.list_tickets(bodies=False)
    held_up = hold_up(tickets, store.wait_reasons(), _STUCK_ROOTS)
    queue_of: dict[int, str] = {}
    for ticket in tickets:
        kind = "running" if ticket.state in _RUNNING else ticket.state.value
        queue_id = lookup.of(ticket).id
        counts[(queue_id, kind)] += 1
        if ticket.state in (ItemState.READY, ItemState.BLOCKED):
            queue_of[ticket.id] = queue_id
    for ticket_id in held_up.stuck():
        counts[(queue_of[ticket_id], "stuck")] += 1
    projects: dict[str, set[str]] = {}
    for project in {*config.projects, *lookup.projects}:
        projects.setdefault(lookup.project_queue(project).id, set()).add(project)
    live = [q for q in lookup.queues.values() if q.closed_at is None]
    used = _budget_used(store, config, queues)
    views = [
        QueueView(
            id=q.id,
            name=q.name,
            priority=q.priority,
            weight=q.weight,
            share_pct=queue_store.share_pct(q, live),
            max_running=q.max_running,
            route=q.route,
            default=q.is_default,
            projects=sorted(projects.get(q.id, ())),
            running=counts[(q.id, "running")],
            ready=counts[(q.id, "ready")],
            held=counts[(q.id, "held")],
            in_review=counts[(q.id, "in_review")],
            blocked=counts[(q.id, "blocked")],
            retry=counts[(q.id, "retry")],
            stuck=counts[(q.id, "stuck")],
            needs_attention=bool(counts[(q.id, "blocked")] or counts[(q.id, "stuck")]),
            created_at=q.created_at,
            created_by=q.created_by,
            changed_at=q.changed_at,
            changed_by=q.changed_by,
            deleted_at=q.deleted_at,
            closed_at=q.closed_at,
            origin=q.origin,
            machines=None if q.machines is None else list(q.machines),
            base=q.base,
            tags=list(q.tags),
            **{key: getattr(q, key) for key in rules.BUDGET_KEYS},
            **used.get(q.id, {}),
        )
        for q in queues
    ]
    return views, held_up, queue_of


def _hold_ups(held_up: HoldUp, queue_of: Mapping[int, str], queue_id: str) -> list[QueueHoldUp]:
    """The tickets that hold up the ready tickets of one queue, most waiting first."""
    among = {i for i, q in queue_of.items() if q == queue_id}
    out: list[QueueHoldUp] = []
    roots = held_up.roots(among)
    for root in roots[:HOLD_UPS_LISTED]:
        ticket = root.ticket
        if root.kind == "verdict":  # the review is done: what waits for it is what changes
            waiter = min(
                (i for i in held_up.stuck() if ticket.id in held_up.tickets[i].after_pass),
                key=lambda i: (i not in among, i),
            )
            command = (
                f'echo \'{{"id": {waiter}, "after_pass": [NEW_REVIEW_ID]}}\''
                " | torca ticket edit --json -"
            )
        elif root.kind != "state":  # the ready ticket itself waits for something that is not there
            command = f"torca ticket edit {ticket.id} --after ..."
        elif ticket.state is ItemState.CANCELLED:
            waiter = min(
                (i for i in held_up.stuck() if ticket.id in held_up.tickets[i].after),
                key=lambda i: (i not in among, i),
                default=None,
            )
            command = (
                f"torca ticket edit {waiter} --after ..."
                if waiter is not None
                else f"torca ticket requeue {ticket.id}"
            )
        else:
            command = f"torca ticket requeue {ticket.id}"
        out.append(QueueHoldUp(id=ticket.id, state=root.what, waiting=root.behind, command=command))
    listed = {root.ticket.id for root in roots}
    for ticket_id in sorted(among):  # blocked tickets of this queue with nothing waiting behind
        if len(out) >= HOLD_UPS_LISTED:
            break
        ticket = held_up.tickets[ticket_id]
        if ticket.state is ItemState.BLOCKED and ticket_id not in listed:
            command = f"torca ticket requeue {ticket_id}"
            out.append(QueueHoldUp(id=ticket_id, state="blocked", waiting=0, command=command))
    return out


def _budget_used(
    store: Store, config: TorcaConfig, queues: Sequence[queue_store.Queue]
) -> dict[str, dict[str, Any]]:
    """What each queue with a budget window used in the windows holding now, by queue id."""
    from torca.budget import reached, resumes_at
    from torca.core.intake import budget_usages, queue_budgets

    capped = queue_budgets(store, config)
    wanted = {q.id for q in queues}
    out: dict[str, dict[str, Any]] = {}
    for used in budget_usages(config, store.list_events(), store.clock(), capped):
        queue_id = used.limit.queue
        if queue_id is None or queue_id not in wanted:
            continue
        row = out.setdefault(queue_id, {})
        row[f"used_{used.limit.window}_usd"] = round(used.usd, 6)
        row[f"used_{used.limit.window}_jobs"] = used.jobs
        if reached(used) is not None:
            end = resumes_at(used)
            row["budget_resumes_at"] = max(end, row.get("budget_resumes_at", end))
    return out


def _change(
    store: Store, config: TorcaConfig, action: str, change: queue_store.Change
) -> QueueChangeView:
    return QueueChangeView(
        action=action,
        queue=_views(store, config, [change.queue])[0],
        changed=change.changed,
        old_name=change.alias,
        detail=change.detail,
    )


def list_queues(
    config_path: str | None = None, *, all_queues: bool = False, tags: Sequence[str] = ()
) -> QueueListView:
    """Every open queue, by name; ``all_queues`` also the closed ones (marked by ``closed_at``).
    ``tags``: only queues that have all of them."""
    config, store = _open(config_path)
    with _errors():
        wanted = set(rules.check_tags(tags)) if tags else set()
        queues = [
            q
            for q in queue_store.list_queues(store)
            if (all_queues or q.closed_at is None) and wanted <= set(q.tags)
        ]
        views = _views(store, config, queues)
        if not all_queues:
            views = [v for v in views if not _catch_all_hidden(v, routes=True)]
        return QueueListView(queues=views)


class QueueSummary(ViewModel):
    """A queue as a planning agent needs it. Every field is always present; ``None`` is unknown
    or not set."""

    name: str
    priority: str
    weight: int
    #: Most tickets running at once; ``None``: no cap.
    limit: int | None
    running: int
    ready: int
    held: int
    in_review: int
    blocked: int
    stuck: int
    needs_attention: bool
    #: A pause of the queue, or of everything, is in force; ``None``: the pauses could not be
    #: read.
    paused: bool | None
    closed: bool
    #: What the queue is about (QUEUE-TAGS); decides nothing.
    tags: list[str] = Field(default_factory=list)


class QueueSummaryView(ViewModel):
    queues: list[QueueSummary]


def summarize_queues(config_path: str | None = None, tags: Sequence[str] = ()) -> QueueSummaryView:
    """Every queue, closed ones too, with whether it is paused; ``tags``: only queues that have
    all of them."""
    from torca.control import pauses
    from torca.redact import redact_model

    config, store = _open(config_path)
    with _errors():
        wanted = set(rules.check_tags(tags)) if tags else set()
        views = [
            v
            for v in _views(
                store,
                config,
                [q for q in queue_store.list_queues(store) if wanted <= set(q.tags)],
            )
            if not _catch_all_hidden(v, routes=True)
        ]
    scopes = pauses.active_scopes(config)
    return redact_model(
        QueueSummaryView(
            queues=[
                QueueSummary(
                    name=v.name,
                    priority=v.priority,
                    weight=v.weight,
                    limit=v.max_running,
                    running=v.running,
                    ready=v.ready,
                    held=v.held,
                    in_review=v.in_review,
                    blocked=v.blocked,
                    stuck=v.stuck,
                    needs_attention=v.needs_attention,
                    paused=None if scopes is None else bool({"all", f"queue:{v.id}"} & scopes),
                    closed=v.closed_at is not None,
                    tags=v.tags,
                )
                for v in views
            ]
        )
    )


def show_queue(config_path: str | None, ref: str) -> QueueShowView:
    """One queue (a deleted one too) with its old names and its events."""
    config, store = _open(config_path)
    with _errors():
        queue, alias = queue_store.find_queue(store, ref, deleted=True)
        now = store.clock()
        with store.read() as db:
            aliases = {
                r["name"]: datetime.fromisoformat(r["until"])
                for r in db.execute(
                    "SELECT name, until FROM queue_aliases WHERE queue_id = ? ORDER BY name",
                    (queue.id,),
                )
                if datetime.fromisoformat(r["until"]) > now
            }
        events = [
            QueueEventView(ts=e.ts, actor=e.actor, what=e.what, old=e.old, new=e.new)
            for e in queue_store.queue_events(store, queue.id)
        ]
        views, held_up, queue_of = _build(store, config, [queue])
        return QueueShowView(
            queue=views[0],
            aliases=aliases,
            events=events,
            old_name=alias,
            holding_up=_hold_ups(held_up, queue_of, queue.id) if views[0].needs_attention else [],
        )


def add_queue(
    config_path: str | None,
    *,
    priority: str = "normal",
    weight: int = 1,
    max_running: int | None = None,
    default: bool = False,
    projects: Sequence[str] = (),
    actor: str | None = None,
    machines: Sequence[str] | None = None,
    base: str | None = None,
    tags: Sequence[str] = (),
) -> QueueChangeView:
    """Make a standing queue with a drawn name (torca names queues; tags describe them), and store
    ``projects`` in it in the same transaction (all or nothing).
    ``machines`` binds it (refused while an old worker would not keep the binding)."""
    if default:
        raise QueueError(DEFAULT_REFUSED)
    config, store = _open(config_path)
    _check_projects(config, projects)
    if machines is not None:
        with _errors():
            machines = check_selectors(machines)
        _check_workers(config, None)
    with _errors():
        change = queue_store.add_queue(
            store,
            None,
            priority=priority,
            weight=weight,
            max_running=max_running,
            default=default,
            actor=actor or _actor(),
            projects=projects,
            config=config,
            machines=machines,
            base=base,
            tags=tags,
        )
    if machines is not None:
        machines_control.publish(config, store)
    with _errors():
        return _change(store, config, "add", change)


def tag_queue(
    config_path: str | None,
    ref: str,
    *,
    add: Sequence[str] = (),
    remove: Sequence[str] = (),
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    """Add and remove tags of any queue (a closed one stays closed). The same tags again write
    nothing. Tags never change what a queue does."""
    config, store = _open(config_path)
    with _errors():
        change = queue_store.tag_queue(
            store, ref, add=add, remove=remove, actor=actor or _actor(), guard=guard
        )
        return _change(store, config, "tag", change)


def set_queue(
    config_path: str | None,
    ref: str,
    *,
    priority: str | None = None,
    weight: int | None = None,
    max_running: int | queue_store.Keep | None = "keep",
    default: bool = False,
    machines: Sequence[str] | queue_store.Keep | None = "keep",
    base: str | queue_store.Keep | None = "keep",
    budget: Mapping[str, float | None] | None = None,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    """Change a queue's settings. ``machines``: ``None`` is any machine, a list binds the queue
    (refused while a worker of the queue's route with a fresh report runs an older torca).
    ``budget`` maps some of :data:`torca.queues.BUDGET_KEYS` to a cap, or ``None`` for no cap;
    the same value again writes nothing."""
    if default:
        raise QueueError(DEFAULT_REFUSED)
    config, store = _open(config_path)
    if machines != "keep" and machines is not None:
        with _errors():
            machines = check_selectors(machines)
            queue, _ = queue_store.find_queue(store, ref)
        if queue.machines != machines:
            _check_workers(config, None)
    with _errors():
        change = queue_store.set_queue(
            store,
            ref,
            priority=priority,
            weight=weight,
            max_running=max_running,
            default=default,
            machines=machines,
            base=base,
            budget=budget,
            actor=actor or _actor(),
            guard=guard,
        )
    if change.changed and "machines" in change.detail.get("new", {}):
        machines_control.publish(config, store)
    with _errors():
        return _change(store, config, "set", change)


def _check_workers(config: TorcaConfig, route: str | None) -> None:
    """``route`` ``None``: every route counts. A queue's tickets can come from any route (its
    projects may be on any), so every worker with a fresh report is checked."""
    machines_control.check_workers(config, route)


RENAME_REFUSED = (
    "torca names queues and does not rename them: tags describe a queue. "
    "The names from earlier renames keep working for their 30 days"
)


def rename_queue(
    config_path: str | None,
    ref: str,
    new_name: str,
    *,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    """Refused for every queue (QUEUE-WORDS); the queue is not read, so a missing one is refused
    the same way."""
    raise QueueError(RENAME_REFUSED)


def delete_queue(
    config_path: str | None,
    ref: str,
    *,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    config, store = _open(config_path)
    with _errors():
        change = queue_store.delete_queue(
            store, ref, actor=actor or _actor(), config=config, guard=guard
        )
        return _change(store, config, "rm", change)


def close_queue(
    config_path: str | None,
    ref: str,
    *,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    """Close a queue by hand (not the default queue; refused while it has a ticket that is not done
    or cancelled). Nothing is deleted; a ticket added to it opens it again."""
    config, store = _open(config_path)
    with _errors():
        change = queue_store.close_queue(
            store, ref, config=config, actor=actor or _actor(), guard=guard
        )
        return _change(store, config, "close", change)


def reopen_queue(
    config_path: str | None,
    ref: str,
    *,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    """Open a closed queue again, with the settings it had."""
    config, store = _open(config_path)
    with _errors():
        change = queue_store.reopen_queue(store, ref, actor=actor or _actor(), guard=guard)
        return _change(store, config, "reopen", change)


def restore_queue(
    config_path: str | None,
    ref: str,
    *,
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
) -> QueueChangeView:
    config, store = _open(config_path)
    with _errors():
        change = queue_store.restore_queue(store, ref, actor=actor or _actor(), guard=guard)
        return _change(store, config, "restore", change)


def assign(
    config_path: str | None,
    ref: str,
    *,
    projects: Sequence[str] = (),
    tickets: Sequence[int] = (),
    actor: str | None = None,
    guard: queue_store.Guard | None = None,
    undo: bool = False,
) -> QueueChangeView:
    """Store projects in the queue and move tickets (held or ready) to it. ``detail`` holds the
    queue each one was in before (``old_projects``, ``old_tickets``). The catch-all queue is
    refused, but for ``undo``: a ticket may have been in it before an assign."""
    if not projects and not tickets:
        raise QueueError("name at least one --project or --ticket")
    config, store = _open(config_path)
    _check_projects(config, projects)

    def check(queue: queue_store.Queue) -> None:
        if queue.is_default and not undo:
            raise queue_store.QueueConflict(DEFAULT_REFUSED)
        if guard is not None:
            guard(queue)

    with _errors():
        change = queue_store.assign_queue(
            store,
            ref,
            projects=projects,
            tickets=tickets,
            actor=actor or _actor(),
            guard=check,
            config=config,
        )
        return _change(store, config, "assign", change)


#: Shared with :mod:`torca.control.projects`.
actor_here = _actor
open_queues = _open
