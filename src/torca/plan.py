"""The dispatcher's pure decision: which ready items start, and why the others wait (SPEC §8.4).

``plan()`` does no I/O. It covers priority order, per-route capacity, pauses, the quota reserve,
the per-pass claim cap, the per-account running cap and the weighted fair share between projects
(step 4); candidate chains, tiers and budgets come later.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from torca.config.schema import LandingConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.landing import InflightItem, paths_overlap
from torca.model import Pause, WorkItem
from torca.pauses import covers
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
    """Last-seen usage windows per quota account (``<provider>/<label>``)."""
    inflight: Sequence[InflightItem] = ()
    """Tickets whose results are not merged yet; a candidate overlapping one of its repo waits."""
    landing: Mapping[str, LandingConfig] = field(default_factory=dict)
    """``[projects.<p>.landing]`` per project; a project not listed uses the defaults."""
    running_by_project: Mapping[str, int] = field(default_factory=dict)
    """Unfinished job runs per project (queued or running)."""
    weights: Mapping[str, int] = field(default_factory=dict)
    """``[projects.<p>] weight``; a project not listed weighs 1. Empty keeps the plain priority
    order (no weighted fair share)."""
    max_running: Mapping[str, int | None] = field(default_factory=dict)
    """``[projects.<p>] max_running``; a project not listed has no cap."""
    max_running_total: int | None = None
    """``[intake] max_running_total``; ``None`` means no cap."""
    urgent_priority: int | None = None
    """A candidate with ``priority >= urgent_priority`` goes before the fair share; ``None``
    turns this off."""
    accounts: Mapping[str, str] = field(default_factory=dict)
    """Runner name → its account key (``<provider>/<label>``)."""
    running_by_runner: Mapping[str, int] = field(default_factory=dict)
    """Unfinished job runs per runner name (``torca-runner:<r>`` tag)."""
    max_concurrent: Mapping[str, int] = field(default_factory=dict)
    """Account key → its running cap (``[runners.<r>] max_concurrent``); not listed, no cap."""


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
    """The reason for the first active pause covering the item: ``all``, project, runner, then
    account. Host pauses are left to the hosts."""
    rank = {"all": 0, "project": 1, "runner": 2, "account": 3}
    covering = [
        p
        for p in pauses
        if p.active_at(now) and p.scope.kind in rank and covers(p, c.spec, host="")
    ]
    if not covering:
        return None
    p = min(covering, key=lambda q: (rank[q.scope.kind], str(q.scope)))
    until = "resumed" if p.until is None else p.until.isoformat()
    return f"paused: {p.scope} until {until}"


def _percent(fraction: float) -> str:
    return f"{round(fraction * 100, 1):g}%"


def _account(c: Candidate, inputs: PlanInputs) -> str:
    """The candidate's account key; for a spec without one, the configured key, else the runner
    name (the account before keys existed)."""
    runner = c.spec.runner
    return runner.account_key or inputs.accounts.get(runner.name) or runner.name


def _reserve_reason(c: Candidate, inputs: PlanInputs) -> str | None:
    """The reason when a window of the item's account is used up to the reserve.

    Only windows whose reset is still ahead count; of several, the one that lifts last is named.
    """
    reserve = inputs.quota_reserve
    if reserve is None:
        return None
    account = _account(c, inputs)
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


def _is_urgent(c: Candidate, inputs: PlanInputs) -> bool:
    # Higher priority goes first (see ``_order``), so urgent means at or above the threshold.
    return inputs.urgent_priority is not None and c.item.priority >= inputs.urgent_priority


class _Picker:
    """Hands out candidates in fair-share order, counting only those the caller accepts."""

    def __init__(self, inputs: PlanInputs) -> None:
        self.inputs = inputs
        ordered = sorted(inputs.candidates, key=_order)
        self.rank = {id(c): i for i, c in enumerate(ordered)}
        self.urgent = deque(c for c in ordered if _is_urgent(c, inputs))
        self.queues: dict[str, deque[Candidate]] = {}
        for c in ordered:
            if not _is_urgent(c, inputs):
                key = c.spec.project if inputs.weights else ""
                self.queues.setdefault(key, deque()).append(c)
        self.taken: dict[str, int] = dict(inputs.running_by_project)

    def _load(self, project: str) -> float:
        return self.taken.get(project, 0) / self.inputs.weights.get(project, 1)

    def _next(self) -> tuple[Candidate, bool] | None:
        if self.urgent:
            return self.urgent.popleft(), True
        if not self.queues:
            return None
        key = min(self.queues, key=lambda p: (self._load(p), self.rank[id(self.queues[p][0])]))
        queue = self.queues[key]
        c = queue.popleft()
        if not queue:
            del self.queues[key]
        return c, False

    def take(self, c: Candidate) -> None:
        self.taken[c.spec.project] = self.taken.get(c.spec.project, 0) + 1

    def iterate(self, accept: Callable[[Candidate], bool]) -> Iterator[Candidate]:
        while (picked := self._next()) is not None:
            c, _ = picked
            yield c
            if accept(c):
                self.take(c)


def _cap_reason(c: Candidate, inputs: PlanInputs, taken: Mapping[str, int]) -> str | None:
    """The reason when the candidate's project, or the whole pool, is at its running cap."""
    project = c.spec.project
    cap = inputs.max_running.get(project)
    if cap is not None and taken.get(project, 0) >= cap:
        return f"fair share: project {project} at max_running {cap}"
    total = inputs.max_running_total
    if total is not None and sum(taken.values()) >= total:
        return f"pool at max_running_total {total}"
    return None


def _account_cap_reason(
    c: Candidate, inputs: PlanInputs, selected: Sequence[Candidate]
) -> str | None:
    """The reason when the candidate's account already has ``max_concurrent`` unfinished runs,
    counting every runner name on the account and the candidates selected in this pass."""
    account = _account(c, inputs)
    cap = inputs.max_concurrent.get(account)
    if cap is None:
        return None
    running = sum(
        n
        for name, n in inputs.running_by_runner.items()
        if (inputs.accounts.get(name) or name) == account
    )
    running += sum(1 for s in selected if _account(s, inputs) == account)
    if running >= cap:
        return f"account {account} at max_concurrent {cap}"
    return None


def _behind_reason(
    c: Candidate,
    inputs: PlanInputs,
    selected: Sequence[Candidate],
    rank: Mapping[int, int],
    *,
    same_route: bool,
) -> str | None:
    """``fair share: project <q> is behind`` when the candidate ran out of room only because a
    candidate of project ``q`` that comes later in priority order was taken first (on the same
    route when the room is the route's look-ahead)."""
    if not inputs.weights or _is_urgent(c, inputs):
        return None
    for s in selected:
        if (
            s.spec.project != c.spec.project
            and (not same_route or s.spec.route == c.spec.route)
            and not _is_urgent(s, inputs)
            and rank[id(s)] > rank[id(c)]
        ):
            return f"fair share: project {s.spec.project} is behind"
    return None


def plan(inputs: PlanInputs) -> Plan:
    """Decide which candidates start now and why each other item waits.

    Candidates are considered in fair-share order (urgent ones first, then the project that is
    furthest behind its weight). For each, pause, quota reserve and capacity are checked first,
    then the running caps of the project, the pool and the account, then the overlap with tickets
    in flight.
    """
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

    picker = _Picker(inputs)
    chosen: set[int] = set()
    for c in picker.iterate(lambda c: id(c) in chosen):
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
                reason = (
                    _behind_reason(c, inputs, selected, picker.rank, same_route=True)
                    or "look-ahead full"
                )
            elif len(selected) >= inputs.max_claims_per_pass:
                reason = (
                    _behind_reason(c, inputs, selected, picker.rank, same_route=False)
                    or "max claims per pass"
                )
            else:
                reason = (
                    _cap_reason(c, inputs, picker.taken)
                    or _account_cap_reason(c, inputs, selected)
                    or _overlap_reason(c, inputs, selected)
                )
        if reason is None:
            free[route] -= 1
            selected.append(c)
            chosen.add(id(c))
        else:
            waiting[ref] = reason
    return Plan(selected=selected, waiting=waiting)
