"""Work stuck behind a person (WORK-STUCK): which tickets hold up the ready ones, and one notice.

**The walk.** A ``ready`` ticket waits for every prerequisite in ``after`` that is not ``done``,
and for the ticket its stored wait reason names with code ``overlap`` or ``push_to``. The walk
follows those waits through ``ready`` tickets until it reaches one that is not ``ready``. That
ticket is a
**root** when it cannot finish without a person: ``blocked``, ``cancelled`` or ``held``
(:data:`ROOT_STATES`); for the notice also ``in_review`` (:data:`NOTICE_STATES`): when nothing has
run or changed for that long, its pull request waits for someone too. Else a wait that ends at a
ticket in flight (``claimed``, ``running``, ``in_review``, ``retry``) or ``done`` is not stuck. A
``done`` prerequisite in ``after_pass`` that did not say PASS is a root too (``verdict``). A
ready ticket whose prerequisite does not exist is its own root (``missing``), and so is the lowest
ticket of a cycle of ready tickets (``cycle``): neither can start until a person changes what it
waits for. The graph is walked once, by strongly connected components, so cycles cannot hang it
and thousands of tickets cost one read each of the tickets and of the stored wait reasons
(:func:`hold_up`).

**The notice.** The reconcile step ``work_stuck`` (:func:`check`) sends one ``work_stuck`` notice
(warning) when nothing runs or waits in Prefect, a fresh host accepts work and has a free slot,
no pause of ``all`` and no outage explains the quiet, and every ready ticket (those of a paused
project left out) waits behind a root, for longer than ``[reconcile] work_stuck_after_s``. An
episode ends when a job is submitted: the dedup key of the event ``reconcile.work_stuck`` names
the newest ``job.submitted`` event, so neither a second pass nor a restart sends it again, and the
next episode gets a new one.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Literal

from torca.contracts.hostreport import HostReport
from torca.core.intake import HOST_REPORT_INTERVAL_S
from torca.core.outage import STATE_EVENT, THRESHOLD
from torca.events import EventKind, WorkStuck, append
from torca.model import ItemState, Pause, PauseReason
from torca.plan import FRESH_INTERVALS
from torca.plugins import Notification
from torca.redact import redact
from torca.store import Store, Ticket, WaitReasonRow

__all__ = [
    "EVENT",
    "LISTED",
    "NOTICE_STATES",
    "ROOT_STATES",
    "HoldUp",
    "Root",
    "check",
    "free_hosts",
    "hold_up",
    "notice_for",
    "one_line",
]

EVENT = EventKind.RECONCILE_WORK_STUCK
"""The event that records a sent notice; its dedup key names the episode."""

ROOT_STATES = frozenset({ItemState.BLOCKED, ItemState.CANCELLED, ItemState.HELD})
"""The states of a ticket that cannot finish without a person."""

NOTICE_STATES = ROOT_STATES | {ItemState.IN_REVIEW}
"""The states that count for the notice. One ticket behind a pull request nobody merges must not
silence it for all the others; a merge changes the ticket, so a busy review puts the notice off."""

LISTED = 10
"""Most roots a notice lists."""

REASON_CHARS = 160
"""Longest reason a notice shows of a root."""

RootKind = Literal["state", "missing", "cycle", "verdict"]


@dataclass(frozen=True, slots=True)
class Root:
    """A ticket that holds up ready tickets and needs a person."""

    ticket: Ticket
    kind: RootKind
    """``state``: its state is in :data:`ROOT_STATES`; ``missing``: a ready ticket that waits
    for a ticket that does not exist; ``cycle``: the lowest ready ticket of a cycle;
    ``verdict``: a ``done`` review that a ready ticket is to wait for a PASS of, and it did not
    say PASS."""
    behind: int
    """How many ready tickets wait behind it, directly or through others (itself not counted)."""
    missing: tuple[int, ...] = ()
    """``missing`` only: the prerequisites that do not exist."""

    @property
    def what(self) -> str:
        """The state, ``waits for missing ticket N``, ``in a cycle of waits`` or the verdict."""
        if self.kind == "missing":
            return "waits for missing ticket " + ", ".join(str(i) for i in self.missing)
        if self.kind == "cycle":
            return "in a cycle of waits"
        if self.kind == "verdict":
            said = self.ticket.verdict
            return f"said {said.upper()}" if said else "gave no verdict"
        return self.ticket.state.value


@dataclass(frozen=True)
class HoldUp:
    """What holds up the ready tickets, worked out once from all tickets (:func:`hold_up`)."""

    tickets: Mapping[int, Ticket]
    roots_of: Mapping[int, frozenset[int]]
    """Per ready ticket the roots it waits behind; empty when it does not wait for a person."""
    kinds: Mapping[int, RootKind] = field(default_factory=dict)
    missing: Mapping[int, tuple[int, ...]] = field(default_factory=dict)
    counting: Mapping[int, int] = field(default_factory=dict)
    """A review named in ``after_pass`` that another review counts for (the newest that repeats
    it), by id."""

    @property
    def ready(self) -> list[int]:
        """The ready tickets, by id."""
        return sorted(self.roots_of)

    def stuck(self, among: Collection[int] | None = None) -> list[int]:
        """The ready tickets (of ``among``, default all) that wait behind a root."""
        return [i for i in self.ready if self.roots_of[i] and (among is None or i in among)]

    def roots(self, among: Collection[int] | None = None) -> list[Root]:
        """The roots of the ready tickets of ``among`` (default all), most waiting first."""
        behind: dict[int, int] = {}
        for ticket_id in self.stuck(among):
            for root in self.roots_of[ticket_id]:
                behind.setdefault(root, 0)
                if root != ticket_id:
                    behind[root] += 1
        found = [
            Root(
                ticket=self.tickets[r],
                kind=self.kinds.get(r, "state"),
                behind=n,
                missing=self.missing.get(r, ()),
            )
            for r, n in behind.items()
        ]
        return sorted(found, key=lambda root: (-root.behind, root.ticket.id))

    def root_of(self, ticket_id: int) -> Root | None:
        """The root that holds up ``ticket_id`` the most (most tickets behind, then lowest id)."""
        mine = self.roots_of.get(ticket_id) or frozenset()
        return next((r for r in self.roots() if r.ticket.id in mine), None)


def _overlap(reason: WaitReasonRow | None) -> int | None:
    """The ticket an ``overlap`` or ``push_to`` reason names."""
    if reason is None or reason.code not in ("overlap", "push_to"):
        return None
    value = reason.args.get("ticket")
    text = str(value) if isinstance(value, int | str) else ""
    return int(text) if text.isdigit() else None


def _components(nodes: Sequence[int], succ: Mapping[int, Sequence[int]]) -> list[list[int]]:
    """Strongly connected components (Tarjan, without recursion), each after the ones it
    reaches."""
    index: dict[int, int] = {}
    low: dict[int, int] = {}
    on_stack: set[int] = set()
    stack: list[int] = []
    found: list[list[int]] = []
    for start in nodes:
        if start in index:
            continue
        index[start] = low[start] = len(index)
        stack.append(start)
        on_stack.add(start)
        work = [(start, iter(succ[start]))]
        while work:
            node, rest = work[-1]
            for nxt in rest:
                if nxt not in index:
                    index[nxt] = low[nxt] = len(index)
                    stack.append(nxt)
                    on_stack.add(nxt)
                    work.append((nxt, iter(succ[nxt])))
                    break
                if nxt in on_stack:
                    low[node] = min(low[node], index[nxt])
            else:
                work.pop()
                if work:
                    parent = work[-1][0]
                    low[parent] = min(low[parent], low[node])
                if low[node] == index[node]:
                    component: list[int] = []
                    while True:
                        member = stack.pop()
                        on_stack.discard(member)
                        component.append(member)
                        if member == node:
                            break
                    found.append(component)
    return found


def counting_reviews(by_id: Mapping[int, Ticket]) -> dict[int, int]:
    """Per review that another review repeats, the review that counts for it: the newest, that is
    the highest id, that is not ``cancelled`` of it and the reviews that repeat it, directly or
    through others (as ``Store.counting_reviews`` decides it, in memory)."""
    children: dict[int, list[int]] = {}
    for t in by_id.values():
        if t.repeats is not None:
            children.setdefault(t.repeats, []).append(t.id)
    found: dict[int, int] = {}
    for review in children:
        chain, todo = {review}, [review]
        while todo:
            for nxt in children.get(todo.pop(), ()):
                if nxt not in chain:  # a cycle cannot arise; never loop if one did
                    chain.add(nxt)
                    todo.append(nxt)
        alive = [i for i in chain if i in by_id and by_id[i].state is not ItemState.CANCELLED]
        found[review] = max(alive, default=review)
    return found


def hold_up(
    tickets: Iterable[Ticket],
    reasons: Mapping[int, WaitReasonRow],
    root_states: Collection[ItemState] = ROOT_STATES,
) -> HoldUp:
    """Work out the roots of every ready ticket from all tickets and the stored wait reasons; a
    ticket in one of ``root_states`` is a root."""
    by_id = {t.id: t for t in tickets}
    counting = counting_reviews(by_id)
    ready = sorted(i for i, t in by_id.items() if t.state is ItemState.READY)
    succ: dict[int, list[int]] = {}
    ends: dict[int, set[int]] = {}
    missing: dict[int, tuple[int, ...]] = {}
    kinds: dict[int, RootKind] = {}
    for ticket_id in ready:
        waits = [*by_id[ticket_id].after]
        # The review that counts for one in after_pass is waited for too, for its verdict.
        waits += [c for r in by_id[ticket_id].after_pass if (c := counting.get(r, r)) != r]
        overlap = _overlap(reasons.get(ticket_id))
        if overlap is not None and overlap in by_id:  # an overlap names a ticket that exists
            waits.append(overlap)
        nexts: list[int] = []
        own: set[int] = set()
        gone: list[int] = []
        for dep in dict.fromkeys(waits):
            other = by_id.get(dep)
            if other is None:
                gone.append(dep)
            elif other.state is ItemState.READY:
                nexts.append(dep)
            elif other.state in root_states:
                own.add(dep)
            elif (
                other.state is ItemState.DONE
                and other.verdict != "pass"
                and any(counting.get(r, r) == dep for r in by_id[ticket_id].after_pass)
            ):
                own.add(dep)  # done, but not what the ticket waits for: a person must act
                kinds.setdefault(dep, "verdict")
        if gone:
            own.add(ticket_id)
            missing[ticket_id] = tuple(gone)
            kinds[ticket_id] = "missing"
        succ[ticket_id] = nexts
        ends[ticket_id] = own
    roots_of: dict[int, frozenset[int]] = {}
    for component in _components(ready, succ):
        members = set(component)
        found: set[int] = set()
        for member in component:
            found |= ends[member]
            for nxt in succ[member]:
                if nxt not in members:
                    found |= roots_of[nxt]
        if len(component) > 1 or component[0] in succ[component[0]]:
            lowest = min(component)
            kinds.setdefault(lowest, "cycle")
            found.add(lowest)
        frozen = frozenset(found)
        for member in component:
            roots_of[member] = frozen
    return HoldUp(tickets=by_id, roots_of=roots_of, kinds=kinds, missing=missing, counting=counting)


# ------------------------------------------------------------------------------------ notice


def one_line(text: str, limit: int = REASON_CHARS) -> str:
    """``text`` redacted, on one line, cut to ``limit`` characters."""
    flat = " ".join(redact(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1].rstrip() + "…"


def notice_for(
    roots: Sequence[Root], waiting: int, reasons: Mapping[int, str], key: str
) -> Notification:
    """The ``work_stuck`` notice: how many wait and the first :data:`LISTED` roots."""
    lines = []
    for root in roots[:LISTED]:
        t = root.ticket
        line = (
            f"- ticket {t.id} ({t.project}) {one_line(t.title, 80)}: {root.what},"
            f" {root.behind} waiting behind it"
        )
        why = reasons.get(t.id)
        if why:
            line += f"; last reason: {one_line(why)}"
        lines.append(line)
    more = len(roots) - LISTED
    if more > 0:
        lines.append(f"- and {more} more")
    total = f"{len(roots)} ticket{'s' if len(roots) != 1 else ''}"
    body = (
        f"No job runs and a host is free, but every ready ticket ({waiting}) waits, directly or "
        f"through others, for a ticket that needs a person. {total} hold them up:\n\n"
        + "\n".join(lines)
        + "\n\nRequeue a blocked or cancelled ticket (`torca ticket requeue <id>`) or cancel a "
        "blocked one (`torca ticket cancel <id>`), approve a held one, review and merge the pull "
        "request of one in review, or change what waits for it. "
        '`torca status` lists them too; see docs/operations.md, "Nothing starts at all".'
    )
    return Notification(
        kind="work_stuck",
        severity="warning",
        title=f"work stuck: {waiting} ready tickets wait for a person",
        body_md=body,
        dedup_key=key,
        facts={
            "waiting": str(waiting),
            "roots": str(len(roots)),
            "top": ", ".join(str(r.ticket.id) for r in roots[:LISTED]),
        },
    )


def free_hosts(reports: Iterable[HostReport], pauses: Sequence[Pause], now: datetime) -> list[str]:
    """Fresh hosts that accept work, are not paused and have a free slot."""
    max_age = timedelta(seconds=FRESH_INTERVALS * HOST_REPORT_INTERVAL_S)
    paused = {p.scope.value for p in pauses if p.scope.kind == "host"}
    return sorted(
        r.host
        for r in reports
        if r.accepting
        and not r.draining
        and timedelta(0) <= now - r.ts <= max_age
        and r.slots.used < r.slots.limit
        and r.host not in paused
    )


_OUTAGE_REASONS = (PauseReason.TRACKER_DOWN, PauseReason.FORGE_DOWN)


def _outage(store: Store) -> bool:
    """True while a source the outage counter watches is down (:mod:`torca.core.outage`)."""
    with store.read() as db:
        rows = db.execute(
            "SELECT MAX(id) AS id FROM events WHERE type = ?"
            " GROUP BY json_extract(data_json, '$.source')",
            (STATE_EVENT,),
        ).fetchall()
        ids = [int(r["id"]) for r in rows]
        if not ids:
            return False
        marks = ", ".join("?" * len(ids))
        found = db.execute(
            "SELECT 1 FROM events WHERE id IN"  # noqa: S608 - only placeholders go in
            f" ({marks}) AND CAST(json_extract(data_json, '$.failures') AS INTEGER) >= ? LIMIT 1",
            (*ids, THRESHOLD),
        ).fetchone()
    return found is not None


_JOB_EVENTS = (EventKind.JOB_SUBMITTED.value, EventKind.JOB_FINISHED.value)
_IN_FLIGHT = (ItemState.CLAIMED, ItemState.RUNNING)


def check(
    store: Store,
    *,
    pauses: Sequence[Pause],
    reports: Iterable[HostReport],
    runs_unfinished: int,
    now: datetime,
    after: timedelta,
) -> Notification | None:
    """The ``work_stuck`` notice that is due now, recorded as sent; ``None`` if none is.

    ``runs_unfinished`` counts the job runs Prefect holds that are queued or running.
    """
    if runs_unfinished:
        return None
    active = [p for p in pauses if p.active_at(now)]
    if any(p.scope.kind == "all" or p.reason in _OUTAGE_REASONS for p in active):
        return None
    tickets = store.list_tickets()
    if any(t.state in _IN_FLIGHT for t in tickets):
        return None
    paused = {p.scope.value for p in active if p.scope.kind == "repo"}
    among = {t.id for t in tickets if t.state is ItemState.READY and t.project not in paused}
    if not among or not free_hosts(reports, active, now) or _outage(store):
        return None
    held = hold_up(tickets, store.wait_reasons(), NOTICE_STATES)
    stuck = held.stuck(among)
    if len(stuck) != len(among):
        return None
    roots = held.roots(among)
    last = store.last_event(_JOB_EVENTS)
    since = max(
        [
            *(held.tickets[i].updated_at for i in among),
            *(r.ticket.updated_at for r in roots),
            *([last.ts] if last is not None else []),
        ]
    )
    if now - since < after:
        return None
    submitted = store.last_event([EventKind.JOB_SUBMITTED.value])
    key = f"work_stuck:{submitted.id if submitted is not None else 0}"
    listed = roots[:LISTED]
    data = WorkStuck(
        waiting=len(stuck), roots=[r.ticket.id for r in listed], since=since.isoformat()
    )
    if not append(store, EVENT, data, dedup_key=key):
        return None
    reasons = store.last_reasons([r.ticket.id for r in listed])
    return notice_for(roots, len(stuck), reasons, key)
