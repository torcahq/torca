"""What a new ticket would wait for, and because of which file (STORY-WAITS).

The check reads the store and the pauses and writes nothing: no forge call, no event. The overlap
is the rule of the intake pass (:func:`torca.landing.first_overlap`), not a second one.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

from pydantic import Field

from torca import queue_store, storyfile
from torca.bases import shown_base
from torca.config.resolve import _repo_slug
from torca.control import ViewModel
from torca.core.intake import branch_holders, inflight_items, rival_of
from torca.landing import (
    BranchHolder,
    InflightItem,
    Rival,
    branch_name,
    first_branch_holder,
    first_overlap,
)
from torca.model import ItemState, Pause
from torca.prefect_io import PrefectError

if TYPE_CHECKING:
    from torca.control.storyimport import ImportPlan, PlannedTicket, _Known

__all__ = ["TicketWaits", "Wait", "check", "read_pauses"]

#: Why a ticket would wait: a prerequisite, a ticket of the same files, a hint, or a pause.
WaitKind = Literal["after", "overlap", "ready_overlap", "push_to", "paused"]

PAUSES_TIMEOUT_S = 3.0
"""The budget of the read of the pauses: a check does not wait for a Bridge that is down."""

PausesReader = Callable[[], Sequence[Pause]]


class Wait(ViewModel):
    """One thing a new ticket would wait for. Every field is always present; ``null`` is unknown
    or not meant (``ticket`` is a stored ticket's id, ``ref`` a ticket of the same file)."""

    kind: WaitKind
    ticket: int | None = None
    ref: str | None = None
    path: str | None = None
    text: str


class TicketWaits(ViewModel):
    would_wait_for: list[Wait] = Field(default_factory=list)
    #: Things the check cannot tell: no ``touches``, pauses that could not be read.
    wait_notes: list[str] = Field(default_factory=list)


def read_pauses(plan: ImportPlan) -> list[Pause]:
    """The pauses the Bridge keeps (read only)."""
    from torca.control import pauses

    return list(pauses.connect(plan.config, PAUSES_TIMEOUT_S).read_pauses().pauses)


@dataclass(frozen=True)
class _Mine:
    """What a planned ticket brings to the comparison."""

    ticket: PlannedTicket
    repo: str
    base: str
    paths: tuple[str, ...]
    priority: int
    queue_id: str | None
    push_to: str | None = None


def _queue_of(plan: ImportPlan, ticket: PlannedTicket) -> queue_store.Queue | None:
    with plan.store.read() as db:
        try:
            if ticket.queue is not None:
                return queue_store.find_queue_in(db, ticket.queue.name, plan.store.clock())[0]
            queues = queue_store.queue_map_in(db, plan.config)
            return queues.project_queue(ticket.project)
        except queue_store.QueueNotFound:
            return None


def _mine(plan: ImportPlan, ticket: PlannedTicket) -> _Mine | None:
    from torca.control.storyimport import _priority

    proj = plan.config.projects.get(ticket.project)
    if proj is None:
        return None
    queue = _queue_of(plan, ticket)
    story = ticket.story
    base = story.base or (ticket.queue.base if ticket.queue is not None else None)
    base = base or (queue.base if queue is not None else None) or shown_base(proj)
    return _Mine(
        ticket,
        _repo_slug(story.repo or proj.repo),
        base,
        tuple(story.touches),
        _priority(plan.config, ticket.project, story.priority, story.tracker_priority),
        None if queue is None else queue.id,
        None if not story.push_to else branch_name(story.push_to),
    )


def _states(plan: ImportPlan, ids: set[int]) -> dict[int, tuple[ItemState, str | None]]:
    """Per existing ticket of ``ids`` its state and verdict."""
    if not ids:
        return {}
    with plan.store.read() as db:
        rows = db.execute(
            "SELECT id, state, verdict FROM tickets WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(ids)),),
        )
        return {r["id"]: (ItemState(r["state"]), r["verdict"]) for r in rows}


def _unmet(state: ItemState, verdict: str | None, must_pass: bool) -> str | None:
    """Why a prerequisite is not met, or ``None``: it must be ``done``, and with ``after_pass``
    say PASS."""
    if state is not ItemState.DONE:
        return f"({state.value}) to {'pass' if must_pass else 'be done'}"
    if must_pass and verdict != "pass":
        return f"to pass; it said {verdict.upper()}" if verdict else "to pass; it gave no verdict"
    return None


def _after(
    plan: ImportPlan,
    ticket: PlannedTicket,
    by_ref: dict[str, PlannedTicket],
    states: dict[int, tuple[ItemState, str | None]],
    known: dict[str, _Known],
) -> list[Wait]:
    """The prerequisites that are not met yet: not done, or in ``after_pass`` without a PASS."""
    waits: list[Wait] = []
    passing = list(ticket.story.after_pass)
    for wanted in dict.fromkeys([*ticket.story.after, *passing]):
        must_pass = wanted in passing
        if isinstance(wanted, int):
            found = states.get(wanted)
            why = None if found is None else _unmet(*found, must_pass)
            if why is not None:
                waits.append(
                    Wait(kind="after", ticket=wanted, text=f"waits for ticket {wanted} {why}")
                )
        elif wanted.startswith(storyfile.EXTERNAL):
            other = known.get(wanted.removeprefix(storyfile.EXTERNAL))
            why = None if other is None else _unmet(other.state, other.verdict, must_pass)
            if other is not None and why is not None:
                waits.append(
                    Wait(kind="after", ticket=other.id, text=f"waits for ticket {other.id} {why}")
                )
        else:
            prior = by_ref.get(wanted)
            if prior is None:
                continue
            if prior.existing is None:
                tid, why = None, f"to {'pass' if must_pass else 'be done'}"
            else:
                tid = prior.existing.id
                why = _unmet(prior.existing.state, prior.existing.verdict, must_pass)
            if why is not None:
                kind = "pass" if must_pass else "be done"
                text = f'waits for "{wanted}" of this file to {kind}'
                if prior.existing is not None and prior.existing.state is ItemState.DONE:
                    text += why.removeprefix("to pass")
                waits.append(Wait(kind="after", ticket=tid, ref=wanted, text=text))
    return waits


def _paused(mine: _Mine, pauses: Sequence[Pause], now: datetime) -> list[Wait]:
    rank = {"all": 0, "repo": 1, "queue": 2}
    covering = [
        p
        for p in pauses
        if p.active_at(now)
        and p.scope.kind in rank
        and (
            p.scope.kind == "all"
            or (p.scope.kind == "repo" and p.scope.value == mine.ticket.project)
            or (p.scope.kind == "queue" and mine.queue_id and p.scope.value == mine.queue_id)
        )
    ]
    if not covering:
        return []
    p = min(covering, key=lambda q: (rank[q.scope.kind], str(q.scope)))
    until = "resumed" if p.until is None else p.until.isoformat()
    return [Wait(kind="paused", text=f"paused: {p.scope} until {until}")]


def _stored(plan: ImportPlan, rivals_of: set[str]) -> list[tuple[ItemState, int, InflightItem]]:
    """Held and ready tickets of the repositories in ``rivals_of`` with their priority."""
    try:
        queues = queue_store.queue_map(plan.store, plan.config)
    except queue_store.QueueNotFound:
        queues = None
    out = []
    for t in plan.store.list_tickets([ItemState.HELD, ItemState.READY], bodies=False):
        if not t.touches:
            continue
        item = rival_of(t, plan.config, queues)
        if item is not None and item.repo in rivals_of:
            out.append((t.state, t.priority, item))
    return out


def check(plan: ImportPlan, pauses: PausesReader | None = None) -> dict[str, TicketWaits]:
    """What each ticket of ``plan`` would wait for, by its ref. Reads only."""
    config = plan.config
    now = datetime.now(UTC)
    by_ref = {t.ref: t for t in plan.tickets}
    mines = {t.ref: m for t in plan.new if (m := _mine(plan, t)) is not None}
    holding = {m.repo for m in mines.values() if m.paths and _holds(plan, m)}
    holders = branch_holders(plan.store, config) if any(m.push_to for m in mines.values()) else []
    inflight = [i for i in inflight_items(plan.store, config) if i.repo in holding]
    stored = _stored(plan, holding) if holding else []
    ids = {
        a for t in plan.tickets for a in (*t.story.after, *t.story.after_pass) if isinstance(a, int)
    }
    states = _states(plan, ids)
    names = {
        a.removeprefix(storyfile.EXTERNAL)
        for t in plan.tickets
        for a in (*t.story.after, *t.story.after_pass)
        if isinstance(a, str) and a.startswith(storyfile.EXTERNAL)
    }
    from torca.control.storyimport import _known_refs

    with plan.store.read() as db:
        known = _known_refs(db, names)
    paused: list[Pause] | None = None
    unread = False
    try:
        paused = list(pauses() if pauses is not None else read_pauses(plan))
    except (PrefectError, OSError, ValueError, LookupError):
        unread = True
    order = {t.ref: n for n, t in enumerate(plan.tickets)}
    result: dict[str, TicketWaits] = {}
    for ticket in plan.tickets:
        mine = mines.get(ticket.ref)
        if mine is None:
            result[ticket.ref] = TicketWaits()
            continue
        notes: list[str] = []
        waits = _after(plan, ticket, by_ref, states, known)
        waits += _push_to(mine, mines, order, holders)
        if not mine.paths:
            notes.append(
                "no touches: torca cannot tell which tickets this one overlaps, so it will not "
                "wait for any of them"
            )
        elif _holds(plan, mine):
            waits += _overlaps(plan, mine, mines, order, inflight, stored)
        if unread:
            notes.append("pauses could not be read: this check does not say whether one applies")
        elif paused:
            waits += _paused(mine, paused, now)
        result[ticket.ref] = TicketWaits(would_wait_for=waits, wait_notes=notes)
    return result


def _push_to(
    mine: _Mine, mines: dict[str, _Mine], order: dict[str, int], holders: list[BranchHolder]
) -> list[Wait]:
    """The ticket that works on the branch this one pushes onto: one in flight, or a ticket of
    the file that goes first (higher priority, or equal and earlier)."""
    branch = mine.push_to
    if branch is None:
        return []
    mates = [
        BranchHolder(r.ticket.ref, r.repo, r.push_to)
        for r in mines.values()
        if r.push_to
        and r.ticket.ref != mine.ticket.ref
        and (r.priority, -order[r.ticket.ref]) > (mine.priority, -order[mine.ticket.ref])
    ]
    found = first_branch_holder(mine.repo, branch, [*holders, *mates])
    if found is None:
        return []
    if any(m.ticket_id == found for m in mates):
        text = f'would wait for "{found}" of this file, which pushes onto {branch}'
        return [Wait(kind="push_to", ref=found, text=text)]
    text = f"would wait for ticket {found}, which pushes onto {branch}"
    return [Wait(kind="push_to", ticket=int(found), text=text)]


def _holds(plan: ImportPlan, mine: _Mine) -> bool:
    proj = plan.config.projects.get(mine.ticket.project)
    return proj is None or proj.landing.hold_on_overlap


def _overlaps(
    plan: ImportPlan,
    mine: _Mine,
    mines: dict[str, _Mine],
    order: dict[str, int],
    inflight: list[InflightItem],
    stored: list[tuple[ItemState, int, InflightItem]],
) -> list[Wait]:
    landing = plan.config.projects[mine.ticket.project].landing
    rivals = [Rival(i.ticket_id, i.repo, i.paths, i.base) for i in inflight]
    # Tickets of the file go first when their priority is higher, or equal and they come first.
    file_rivals = {
        r.ticket.ref: Rival(r.ticket.ref, r.repo, r.paths, r.base)
        for r in mines.values()
        if r.ticket.ref != mine.ticket.ref
        and (r.priority, -order[r.ticket.ref]) > (mine.priority, -order[mine.ticket.ref])
    }
    found = first_overlap(
        mine.paths, landing.shared, mine.repo, mine.base, [*rivals, *file_rivals.values()]
    )
    waits: list[Wait] = []
    if found is not None:
        ident, path = found
        if ident in file_rivals:
            text = f'would wait for "{ident}" of this file: both change {path}'
            waits.append(Wait(kind="overlap", ref=ident, path=path, text=text))
        else:
            text = f"would wait for ticket {ident}: both change {path}"
            waits.append(Wait(kind="overlap", ticket=int(ident), path=path, text=text))
    first = [
        (state, Rival(i.ticket_id, i.repo, i.paths, i.base))
        for state, priority, i in stored
        if priority >= mine.priority
    ]
    hint = first_overlap(mine.paths, landing.shared, mine.repo, mine.base, [r for _, r in first])
    if hint is not None:
        ident, path = hint
        state = next(s for s, r in first if r.ticket_id == ident)
        text = (
            f"hint: ticket {ident} ({state.value}) has the same priority or higher and changes "
            f"{path} too; it may start first"
        )
        waits.append(Wait(kind="ready_overlap", ticket=int(ident), path=path, text=text))
    return waits
