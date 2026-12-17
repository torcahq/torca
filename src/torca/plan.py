"""The dispatcher's pure decision: which ready items start, and why the others wait (SPEC §8.4).

``plan()`` does no I/O. Release 1 covers priority order, per-route capacity, pauses, the quota
reserve and the per-pass claim cap; candidate chains, tiers, fair share and budgets come later.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from torca.config.schema import LandingConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.landing import InflightItem, paths_overlap
from torca.model import Pause, WorkItem
from torca.store import QuotaWindowRow

FRESH_INTERVALS = 3
"""A host report is fresh while its ``ts`` is at most this many report intervals old."""


@dataclass(frozen=True, slots=True)
class Candidate:
    """A ready item with its resolved job spec (route, runner, project)."""

    item: WorkItem
    spec: JobSpec


@dataclass(frozen=True, slots=True)
class PlanInputs:
    """Everything ``plan()`` reads."""

    candidates: Sequence[Candidate]
    unmatched: Sequence[WorkItem]
    """Ready items that no project matches."""
    pauses: Sequence[Pause]
    unstarted_by_route: dict[str, int]
    """Scheduled or Pending runs per route."""
    host_reports: Sequence[HostReport]
    now: datetime
    lookahead: int
    max_claims_per_pass: int
    report_interval_s: float
    quota_reserve: float | None = None
    """``[quota] reserve``; ``None`` turns the check off."""
    quota_windows: Sequence[QuotaWindowRow] = ()
    """Last-seen usage windows per runner account (the account is the runner name)."""
    inflight: Sequence[InflightItem] = ()
    """Tickets whose results are not merged yet; a candidate overlapping one of its repo waits."""
    landing: Mapping[str, LandingConfig] = field(default_factory=dict)
    """``[projects.<p>.landing]`` per project; a project not listed uses the defaults."""


@dataclass(frozen=True, slots=True)
class Plan:
    """Items to claim and submit (in order) and one reason for every other item."""

    selected: list[Candidate] = field(default_factory=list)
    waiting: dict[ItemRef, str] = field(default_factory=dict)


def _order(c: Candidate) -> tuple[int, datetime, str, str]:
    item = c.item
    return (-item.priority, item.created_at, item.ref.id, item.ref.tracker)


def _fresh_hosts(inputs: PlanInputs) -> list[HostReport]:
    max_age = timedelta(seconds=FRESH_INTERVALS * inputs.report_interval_s)
    return [
        r
        for r in inputs.host_reports
        if r.accepting and not r.draining and timedelta(0) <= inputs.now - r.ts <= max_age
    ]


def _paused_reason(c: Candidate, pauses: Sequence[Pause], now: datetime) -> str | None:
    """The reason for the first active pause covering the item: ``all``, project, then runner."""
    rank = {"all": 0, "project": 1, "runner": 2}
    covering = [
        p
        for p in pauses
        if p.active_at(now)
        and (
            p.scope.kind == "all"
            or (p.scope.kind == "project" and p.scope.value == c.spec.project)
            or (p.scope.kind == "runner" and p.scope.value == c.spec.runner.name)
        )
    ]
    if not covering:
        return None
    p = min(covering, key=lambda q: (rank[q.scope.kind], str(q.scope)))
    until = "resumed" if p.until is None else p.until.isoformat()
    return f"paused: {p.scope} until {until}"


def _percent(fraction: float) -> str:
    return f"{round(fraction * 100, 1):g}%"


def _reserve_reason(c: Candidate, inputs: PlanInputs) -> str | None:
    """The reason when a window of the item's runner account is used up to the reserve.

    Only windows whose reset is still ahead count; of several, the one that lifts last is named.
    """
    reserve = inputs.quota_reserve
    if reserve is None:
        return None
    account = c.spec.runner.name
    over = [
        (w.resets_at, w.window, w)
        for w in inputs.quota_windows
        if w.account == account
        and w.utilization >= reserve
        and w.resets_at is not None
        and w.resets_at > inputs.now
    ]
    if not over:
        return None
    until, _, w = max(over, key=lambda o: (o[0], o[1]))
    return (
        f"quota reserve: {account} {w.window} {_percent(w.utilization)} >= "
        f"{_percent(reserve)} until {until.isoformat()}"
    )


def _repo(c: Candidate) -> str:
    return c.spec.repo.slug or c.spec.repo.url


def _overlap_reason(c: Candidate, inputs: PlanInputs, selected: Sequence[Candidate]) -> str | None:
    """The reason when the candidate's ``touches`` overlap a ticket of the same repository that
    is in flight, or a candidate already selected in this pass. No ``touches``, no hold."""
    touches = c.item.touches
    landing = inputs.landing.get(c.spec.project) or LandingConfig()
    if not touches or not landing.hold_on_overlap:
        return None
    repo, own = _repo(c), c.item.ref.id
    others = [(i.ticket_id, i.paths) for i in inputs.inflight if i.repo == repo]
    others += [(s.item.ref.id, tuple(s.item.touches)) for s in selected if _repo(s) == repo]
    for ticket_id, paths in others:
        if ticket_id == own:
            continue
        hit = paths_overlap(touches, paths, landing.shared)
        if hit:
            return f"overlaps ticket {ticket_id}: {hit[0]}"
    return None


def plan(inputs: PlanInputs) -> Plan:
    """Decide which candidates start now and why each other item waits."""
    waiting: dict[ItemRef, str] = {w.ref: "no project matches" for w in inputs.unmatched}
    selected: list[Candidate] = []
    hosts = _fresh_hosts(inputs)

    # Free slots per route: fresh accepting hosts that list the route and have an authenticated
    # runner; the look-ahead is added once per route, then unstarted runs are subtracted.
    free: dict[str, int] = {}
    for c in inputs.candidates:
        route = c.spec.route
        if route in free:
            continue
        slots = sum(
            max(0, h.slots.limit - h.slots.used)
            for h in hosts
            if route in h.routes and any(r.authenticated for r in h.runners.values())
        )
        free[route] = max(0, slots + inputs.lookahead - inputs.unstarted_by_route.get(route, 0))

    for c in sorted(inputs.candidates, key=_order):
        ref, route, runner = c.item.ref, c.spec.route, c.spec.runner.name
        reason = _paused_reason(c, inputs.pauses, inputs.now) or _reserve_reason(c, inputs)
        if reason is None:
            on_route = [h for h in hosts if route in h.routes]
            if not on_route:
                reason = f"no host online for route {route}"
            elif not any(
                h.runners.get(runner) and h.runners[runner].authenticated for h in on_route
            ):
                reason = f"runner {runner} logged out on every host for route {route}"
            elif free[route] <= 0:
                reason = "look-ahead full"
            elif len(selected) >= inputs.max_claims_per_pass:
                reason = "max claims per pass"
            else:
                reason = _overlap_reason(c, inputs, selected)
        if reason is None:
            free[route] -= 1
            selected.append(c)
        else:
            waiting[ref] = reason
    return Plan(selected=selected, waiting=waiting)
