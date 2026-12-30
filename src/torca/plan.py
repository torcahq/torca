"""The dispatcher's pure decision: which ready items start, and why the others wait (SPEC §8.4).

``plan()`` does no I/O. It covers priority order, host capacity shared by routes, pauses, the quota
reserve, the per-pass claim cap, the per-account running cap, the weighted fair share between
projects (step 4) and the tier fallback at hand-out (R29): of a candidate's steps, the first that
can start now is taken. A job that is already running is never moved to another step.

Ticket queues (``docs/ticket-queues.md``): urgent tickets of every queue go first, by queue priority
and then the line order. With :attr:`PlanInputs.queue_shares` the rest goes by queue priority
(strict), then the queue furthest behind its weight among the queues of that priority, then the
project furthest behind its weight inside that queue. Without it, the fair share runs over all
projects as before queues existed; a queue's pause and limit hold either way.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any

from torca.config.schema import LandingConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.landing import InflightItem, paths_overlap
from torca.machines import matches
from torca.model import Pause, WorkItem, queue_key
from torca.pauses import covers
from torca.store import QuotaWindowRow

QUEUE_PRIORITIES: tuple[str, ...] = ("high", "normal", "low")
"""The priorities of ticket queues, the first one goes first."""

FRESH_INTERVALS = 3
"""A host report is fresh while its ``ts`` is at most this many report intervals old."""


@dataclass(frozen=True, slots=True)
class Candidate:
    """A ready item with its resolved job spec (route, runner, project).

    ``steps`` are the specs of every tier step in order (``resolve_steps``), the same job with
    another runner each; empty means just ``spec``. A candidate that :func:`plan` selects has
    ``spec`` set to the chosen step and ``step`` to its index.
    """

    item: WorkItem
    spec: JobSpec
    steps: Sequence[JobSpec] = ()
    tiers: Sequence[str | None] = ()
    """The tier of each step (``None`` when no tier chose the runner); may be empty."""
    downgrade: Sequence[bool] = ()
    """Whether each step comes from a lower tier (``allow_downgrade``); may be empty."""
    first_step: int = 0
    """The first step this run may use (``retry_on_next`` after a counted failure)."""
    step: int = 0
    """The index of ``spec`` in ``steps``."""
    skipped: str = ""
    """Set on selection: why each step before the chosen one was skipped."""
    queue: str = ""
    """The id of the ticket's queue (``docs/ticket-queues.md``); empty when queues are unknown."""

    def __post_init__(self) -> None:
        if not self.steps:
            object.__setattr__(self, "steps", (self.spec,))

    @property
    def tier(self) -> str | None:
        """The tier of the chosen step."""
        return self.tiers[self.step] if self.step < len(self.tiers) else None

    @property
    def downgraded(self) -> bool:
        """Whether the chosen step comes from a lower tier."""
        return self.step < len(self.downgrade) and self.downgrade[self.step]


@dataclass(frozen=True, slots=True)
class PlanQueue:
    """What the planner reads of a ticket queue."""

    id: str
    name: str
    priority: str = "normal"
    weight: int = 1
    max_running: int | None = None
    """Counts the queue's running and submitted jobs; ``None`` means no limit."""
    machines: tuple[str, ...] | None = None
    """The machines the queue may use (:mod:`torca.machines`); ``None`` is any."""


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
    unstarted_by_queue: Mapping[tuple[str, str], int] = field(default_factory=dict)
    """Scheduled or Pending runs per ``(route, runner)`` (the ``<route>@<runner>`` queue)."""
    queues: Mapping[str, PlanQueue] = field(default_factory=dict)
    """Ticket queues by id; a candidate's ``queue`` not listed is a queue with the defaults."""
    running_by_queue: Mapping[str, int] = field(default_factory=dict)
    """Unfinished job runs per queue id (queued or running)."""
    running_by_queue_project: Mapping[tuple[str, str], int] = field(default_factory=dict)
    """Unfinished job runs per ``(queue id, project)``."""
    queue_shares: bool = False
    """Choose by queue priority, queue share, then project share inside the queue. False keeps
    the fair share over all projects (the rule before queues; see ``docs/ticket-queues.md``)."""
    host_labels: Mapping[str, Sequence[str]] = field(default_factory=dict)
    """The labels of each host (QUEUES-MACHINES)."""
    unstarted_bound: Mapping[tuple[str, str, str], int] = field(default_factory=dict)
    """Of ``unstarted_by_queue``, the runs of a bound queue per ``(route, runner, queue id)``:
    they hold a slot only on the hosts that match."""


REASON_CODES: tuple[str, ...] = (
    "full",
    "no_machine",
    "machines",
    "paused",
    "cap",
    "budget",
    "quota",
    "overlap",
    "max_claims",
    "no_project",
    "other",
    "after",
)
"""The codes of :class:`Reason` (``docs/queues.md``); ``after`` is set by the intake pass for a
ticket that waits for a prerequisite, which the planner never sees."""


@dataclass(frozen=True, slots=True)
class Reason:
    """Why an item waits: a code with its arguments, and the text people read.

    The code and arguments are set where the text is made, never read back from the text. The
    arguments are plain JSON values.
    """

    code: str
    args: Mapping[str, Any] = field(default_factory=dict)
    text: str = ""


def _other(text: str) -> Reason:
    return Reason("other", {}, text)


@dataclass(frozen=True, slots=True)
class Plan:
    """Items to claim and submit (in order) and one reason for every other item."""

    selected: list[Candidate] = field(default_factory=list)
    waiting: dict[ItemRef, str] = field(default_factory=dict)
    reasons: dict[ItemRef, Reason] = field(default_factory=dict)
    """The code and arguments of each reason in ``waiting``, with the same text."""
    queue_of: dict[ItemRef, str] = field(default_factory=dict)
    """The name of each candidate's ticket queue (when it has one)."""


def _order(c: Candidate) -> tuple[object, ...]:
    """The line order of :func:`torca.model.queue_key` (as the store and ``ticket list``)."""
    item = c.item
    return (*queue_key(item.priority, item.place, item.created_at, item.ref.id), item.ref.tracker)


def _fresh_hosts(inputs: PlanInputs) -> list[HostReport]:
    max_age = timedelta(seconds=FRESH_INTERVALS * inputs.report_interval_s)
    return [
        r
        for r in inputs.host_reports
        if r.accepting and not r.draining and timedelta(0) <= inputs.now - r.ts <= max_age
    ]


def _queue(inputs: PlanInputs, queue_id: str) -> PlanQueue:
    """The queue ``queue_id``; one with the defaults (named by its id) when it is not listed."""
    return inputs.queues.get(queue_id) or PlanQueue(id=queue_id, name=queue_id)


def _queue_rank(inputs: PlanInputs, queue_id: str) -> int:
    priority = _queue(inputs, queue_id).priority
    return QUEUE_PRIORITIES.index(priority) if priority in QUEUE_PRIORITIES else 1


def _paused_reason(
    c: Candidate, pauses: Sequence[Pause], now: datetime, inputs: PlanInputs | None = None
) -> Reason | None:
    """The reason for the first active pause covering the item: ``all``, project, queue, runner,
    then account. Host pauses are left to the hosts. A queue pause holds the tickets of that
    queue (by id, so a renamed queue stays paused) and names the queue by its present name."""
    rank = {"all": 0, "project": 1, "queue": 2, "runner": 3, "account": 4}
    covering = [
        p
        for p in pauses
        if p.active_at(now)
        and p.scope.kind in rank
        and (
            (p.scope.kind == "queue" and bool(c.queue) and p.scope.value == c.queue)
            or (p.scope.kind != "queue" and covers(p, c.spec, host=""))
        )
    ]
    if not covering:
        return None
    p = min(covering, key=lambda q: (rank[q.scope.kind], str(q.scope)))
    until = "resumed" if p.until is None else p.until.isoformat()
    args: dict[str, Any] = {
        "scope": p.scope.kind,
        "value": p.scope.value,
        "until": None if p.until is None else p.until.isoformat(),
    }
    if p.scope.kind == "queue":
        name = _queue(inputs, c.queue).name if inputs is not None else c.queue
        return Reason("paused", {**args, "queue": name}, f"paused: queue {name} until {until}")
    return Reason("paused", args, f"paused: {p.scope} until {until}")


def _percent(fraction: float) -> str:
    return f"{round(fraction * 100, 1):g}%"


def _account(c: Candidate, inputs: PlanInputs) -> str:
    """The candidate's account key; for a spec without one, the configured key, else the runner
    name (the account before keys existed)."""
    runner = c.spec.runner
    return runner.account_key or inputs.accounts.get(runner.name) or runner.name


def _reserve_reason(c: Candidate, inputs: PlanInputs) -> Reason | None:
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
    args = {
        "account": account,
        "window": w.window,
        "utilization": w.utilization,
        "reserve": reserve,
        "until": until.isoformat(),
    }
    return Reason(
        "quota",
        args,
        f"quota reserve: {account} {w.window} {_percent(w.utilization)} >= "
        f"{_percent(reserve)} until {until.isoformat()}",
    )


def _repo(c: Candidate) -> str:
    return c.spec.repo.slug or c.spec.repo.url


def _overlap_reason(
    c: Candidate, inputs: PlanInputs, selected: Sequence[Candidate]
) -> Reason | None:
    """The reason when the candidate's ``touches`` overlap a ticket of the same repository that
    is in flight, or a candidate already selected in this pass. No ``touches``, no hold."""
    touches = c.item.touches
    landing = inputs.landing.get(c.spec.project) or LandingConfig()
    if not touches or not landing.hold_on_overlap:
        return None
    repo, own, base = _repo(c), c.item.ref.id, c.spec.repo.base_branch
    # Two tickets of one repository hold each other only on the same base branch.
    others = [
        (i.ticket_id, i.paths)
        for i in inputs.inflight
        if i.repo == repo and (i.base is None or i.base == base)
    ]
    others += [
        (s.item.ref.id, tuple(s.item.touches))
        for s in selected
        if _repo(s) == repo and s.spec.repo.base_branch == base
    ]
    for ticket_id, paths in others:
        if ticket_id == own:
            continue
        hit = paths_overlap(touches, paths, landing.shared)
        if hit:
            return Reason(
                "overlap",
                {"ticket": ticket_id, "path": hit[0]},
                f"overlaps ticket {ticket_id}: {hit[0]}",
            )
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
        # Urgent tickets of every queue: by queue priority, then the line order.
        urgent = [c for c in ordered if _is_urgent(c, inputs)]
        urgent.sort(key=lambda c: _queue_rank(inputs, c.queue))  # stable: keeps the line order
        self.urgent = deque(urgent)
        self.queues: dict[str, deque[Candidate]] = {}
        # With queue shares: priority → queue id → project → its line in that queue.
        self.lines: dict[int, dict[str, dict[str, deque[Candidate]]]] = {}
        for c in ordered:
            if _is_urgent(c, inputs):
                continue
            if inputs.queue_shares:
                by_queue = self.lines.setdefault(_queue_rank(inputs, c.queue), {})
                by_queue.setdefault(c.queue, {}).setdefault(c.spec.project, deque()).append(c)
            else:
                key = c.spec.project if inputs.weights else ""
                self.queues.setdefault(key, deque()).append(c)
        self.taken: dict[str, int] = dict(inputs.running_by_project)
        self.taken_queue: dict[str, int] = dict(inputs.running_by_queue)
        self.taken_in_queue: dict[tuple[str, str], int] = dict(inputs.running_by_queue_project)

    def _load(self, project: str) -> float:
        return self.taken.get(project, 0) / self.inputs.weights.get(project, 1)

    def _next_by_queue(self) -> Candidate | None:
        """Strict queue priority; inside one priority the queue furthest behind its weight, then
        inside that queue the project furthest behind its weight. Ties as in :meth:`_next`."""
        if not self.lines:
            return None
        level = min(self.lines)
        by_queue = self.lines[level]
        weights = self.inputs.weights

        def head(lines: Mapping[str, deque[Candidate]]) -> int:
            return min(self.rank[id(line[0])] for line in lines.values())

        def queue_key(q: str) -> tuple[float, int, int]:
            weight = max(1, _queue(self.inputs, q).weight)
            return (self.taken_queue.get(q, 0) / weight, -weight, head(by_queue[q]))

        q = min(by_queue, key=queue_key)
        lines = by_queue[q]
        p = min(
            lines,
            key=lambda p: (
                self.taken_in_queue.get((q, p), 0) / weights.get(p, 1),
                -weights.get(p, 1),
                self.rank[id(lines[p][0])],
            ),
        )
        line = lines[p]
        c = line.popleft()
        if not line:
            del lines[p]
            if not lines:
                del by_queue[q]
                if not by_queue:
                    del self.lines[level]
        return c

    def _next(self) -> tuple[Candidate, bool] | None:
        if self.urgent:
            return self.urgent.popleft(), True
        if self.inputs.queue_shares:
            c = self._next_by_queue()
            return None if c is None else (c, False)
        if not self.queues:
            return None
        # Between projects that are equally far behind, the heavier one goes first: by age alone, a
        # lighter project with older tickets would win every tie, and few slots are mostly ties.
        key = min(
            self.queues,
            key=lambda p: (
                self._load(p),
                -self.inputs.weights.get(p, 1),
                self.rank[id(self.queues[p][0])],
            ),
        )
        queue = self.queues[key]
        c = queue.popleft()
        if not queue:
            del self.queues[key]
        return c, False

    def take(self, c: Candidate) -> None:
        self.taken[c.spec.project] = self.taken.get(c.spec.project, 0) + 1
        self.taken_queue[c.queue] = self.taken_queue.get(c.queue, 0) + 1
        key = (c.queue, c.spec.project)
        self.taken_in_queue[key] = self.taken_in_queue.get(key, 0) + 1

    def iterate(self, accept: Callable[[Candidate], bool]) -> Iterator[Candidate]:
        while (picked := self._next()) is not None:
            c, _ = picked
            yield c
            if accept(c):
                self.take(c)


def _cap_reason(
    c: Candidate,
    inputs: PlanInputs,
    taken: Mapping[str, int],
    taken_queue: Mapping[str, int] | None = None,
) -> Reason | None:
    """The reason when the candidate's project, its queue, or the whole pool is at its running
    cap. A project's cap counts its jobs in every queue; a queue's its running and submitted
    jobs."""
    project = c.spec.project
    cap = inputs.max_running.get(project)
    if cap is not None and taken.get(project, 0) >= cap:
        return Reason(
            "cap",
            {"scope": "project", "name": project, "limit": cap},
            f"fair share: project {project} at max_running {cap}",
        )
    if c.queue and taken_queue is not None:
        queue = _queue(inputs, c.queue)
        limit = queue.max_running
        if limit is not None and taken_queue.get(c.queue, 0) >= limit:
            return Reason(
                "cap",
                {"scope": "queue", "name": queue.name, "limit": limit},
                f"queue {queue.name} is at its limit of {limit}",
            )
    total = inputs.max_running_total
    if total is not None and sum(taken.values()) >= total:
        return Reason(
            "cap",
            {"scope": "pool", "name": None, "limit": total},
            f"pool at max_running_total {total}",
        )
    return None


def _account_cap_reason(
    c: Candidate, inputs: PlanInputs, selected: Sequence[Candidate]
) -> Reason | None:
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
        return Reason(
            "cap",
            {"scope": "account", "name": account, "limit": cap},
            f"account {account} at max_concurrent {cap}",
        )
    return None


_Node = tuple[str, int]
"""A slot holder: ``("host", i)`` for fresh host ``i``, ``("ahead", k)`` for the look-ahead of
the ``k``-th group of routes that share hosts."""


class _Slots:
    """The free slots of the fresh hosts, counted once per pass and shared by every route.

    Each fresh host has ``limit - used`` slots; each group of routes that share a host (directly
    or through other routes) has ``lookahead`` more, so the look-ahead is shared by those routes.
    A run of ``(route, runner)`` may use a host that lists the route and has the runner logged in,
    and its group's look-ahead. Runs already submitted but not started, and the runs selected in
    this pass, hold a slot each. A new run fits when all of them together can still be placed:
    an earlier run may move to another of its hosts, as this is only a count (augmenting paths of
    a bipartite matching; there are few hosts). Nothing is assigned to a host for real.
    """

    def __init__(self, inputs: PlanInputs, hosts: Sequence[HostReport]) -> None:
        self.hosts = hosts
        # Routes that share a fresh host are one group (union-find over route names).
        parent: dict[str, str] = {}

        def find(r: str) -> str:
            parent.setdefault(r, r)
            while parent[r] != r:
                parent[r] = parent[parent[r]]
                r = parent[r]
            return r

        for h in hosts:
            for r in h.routes[1:]:
                parent[find(r)] = find(h.routes[0])
        routes = {s.route for c in inputs.candidates for s in c.steps}
        routes |= set(inputs.unstarted_by_route) | {r for r, _ in inputs.unstarted_by_queue}
        routes |= {r for h in hosts for r in h.routes}
        roots = sorted({find(r) for r in routes})
        self.group = {r: roots.index(find(r)) for r in routes}
        self.lookahead = inputs.lookahead
        self.cap: dict[_Node, int] = {("ahead", k): inputs.lookahead for k in range(len(roots))}
        for i, h in enumerate(hosts):
            self.cap["host", i] = max(0, h.slots.limit - h.slots.used)
        self.used: dict[_Node, int] = dict.fromkeys(self.cap, 0)
        # Runs placed per kind of run (the slot holders it may use) and per slot holder.
        self.held: dict[tuple[_Node, ...], dict[_Node, int]] = {}
        self.inputs = inputs
        self.bound_ahead: dict[str, int] = {}
        """Each bound queue has a look-ahead of its own, so it neither uses up nor is kept from
        the look-ahead of the other queues."""

        # Runs not started yet. ``unstarted_by_queue`` and ``unstarted_by_route`` count the same
        # runs; only those of a route without a runner tag are left over in the per-route count,
        # and they may use any host of the route with a logged-in runner. The runs of a bound
        # queue (``unstarted_bound``, part of ``unstarted_by_queue``) go first: they may use
        # fewer hosts.
        bound: dict[tuple[str, str], int] = {}
        for (route, runner, queue), n in sorted(inputs.unstarted_bound.items()):
            bound[route, runner] = bound.get((route, runner), 0) + n
            self._place_all(self._kind(route, runner, queue), n)
        queued: dict[str, int] = {}
        for (route, runner), n in sorted(inputs.unstarted_by_queue.items()):
            queued[route] = queued.get(route, 0) + n
            self._place_all(self._kind(route, runner), n - bound.get((route, runner), 0))
        for route, n in sorted(inputs.unstarted_by_route.items()):
            self._place_all(self._kind(route, None), n - queued.get(route, 0))

    def _kind(self, route: str, runner: str | None, queue: str = "") -> tuple[_Node, ...]:
        """The slot holders a run of ``route`` on ``runner`` may use (any logged-in runner when
        ``runner`` is ``None``), from ticket queue ``queue``: only the matching hosts and the
        queue's own look-ahead when it is bound."""
        machines = _machines_of(self.inputs, queue)
        labels = self.inputs.host_labels
        nodes: list[_Node] = [
            ("host", i)
            for i, h in enumerate(self.hosts)
            if route in h.routes
            and any(s.authenticated for name, s in h.runners.items() if runner in (None, name))
            and matches(machines, h.host, labels.get(h.host, ()))
        ]
        if machines is not None:
            k = self.bound_ahead.setdefault(queue, len(self.bound_ahead))
            node: _Node = ("bound", k)
            self.cap.setdefault(node, self.lookahead)
            self.used.setdefault(node, 0)
            nodes.append(node)
            return tuple(nodes)
        if route not in self.group:  # Not expected: every route is known up front.
            self.group[route] = len(self.group) + len(self.hosts)
            self.cap["ahead", self.group[route]] = self.lookahead
            self.used["ahead", self.group[route]] = 0
        nodes.append(("ahead", self.group[route]))
        return tuple(nodes)

    def _path(self, kind: tuple[_Node, ...]) -> list[tuple[tuple[_Node, ...], _Node]] | None:
        """An augmenting path for one more run of ``kind``: the moves ``(kind, to)`` from the new
        run to a slot holder with a free slot, or ``None`` when all runs cannot be placed."""
        prev: dict[_Node, tuple[tuple[_Node, ...], _Node | None]] = {}
        frontier: list[tuple[tuple[_Node, ...], _Node | None]] = [(kind, None)]
        seen_kinds = {kind}
        while frontier:
            next_frontier: list[tuple[tuple[_Node, ...], _Node | None]] = []
            for k, came_from in frontier:
                for node in k:
                    if node in prev:
                        continue
                    prev[node] = (k, came_from)
                    if self.used[node] < self.cap[node]:
                        moves: list[tuple[tuple[_Node, ...], _Node]] = []
                        at: _Node | None = node
                        while at is not None:
                            mover, at_prev = prev[at]
                            moves.append((mover, at))
                            at = at_prev
                        return moves
                    for other, held in self.held.items():
                        if held.get(node, 0) > 0 and other not in seen_kinds:
                            seen_kinds.add(other)
                            next_frontier.append((other, node))
            frontier = next_frontier
        return None

    def _place(self, kind: tuple[_Node, ...]) -> bool:
        moves = self._path(kind)
        if moves is None:
            return False
        # moves run from the free slot holder back to the new run: each mover leaves the holder
        # the previous mover needs (``came_from``) and takes ``to``.
        for i, (mover, to) in enumerate(moves):
            held = self.held.setdefault(mover, {})
            held[to] = held.get(to, 0) + 1
            if i + 1 < len(moves):
                left = moves[i + 1][1]
                held[left] -= 1
        self.used[moves[0][1]] += 1
        return True

    def _place_all(self, kind: tuple[_Node, ...], n: int) -> None:
        for _ in range(n):
            if not self._place(kind):
                return  # More runs than slots: the rest wait for the slots in use.

    def fits(self, route: str, runner: str | None, queue: str = "") -> bool:
        """Whether one more run of ``route`` on ``runner`` (any logged-in runner when ``None``)
        from ticket queue ``queue`` can be placed with all runs that hold a slot."""
        return self._path(self._kind(route, runner, queue)) is not None

    def add(self, route: str, runner: str, queue: str = "") -> None:
        """Count a run selected in this pass (it must fit)."""
        if not self._place(self._kind(route, runner, queue)):
            raise RuntimeError(f"no slot for a selected run of {route}@{runner}")

    def shares_hosts(self, a: str, b: str) -> bool:
        """Whether routes ``a`` and ``b`` share hosts, so also slots and look-ahead."""
        return a == b or (a in self.group and self.group.get(a) == self.group.get(b))


def _behind_reason(
    c: Candidate,
    inputs: PlanInputs,
    selected: Sequence[Candidate],
    rank: Mapping[int, int],
    *,
    shares: Callable[[str, str], bool] | None = None,
) -> Reason | None:
    """``fair share: project <q> is behind`` when the candidate ran out of room only because a
    candidate of project ``q`` that comes later in priority order was taken first (on a route
    that shares hosts with the candidate's when ``shares`` is given, i.e. when the room is the
    free slots and look-ahead of those hosts).

    With queue shares, ``behind queue <q>`` when a candidate of another queue took the room: one
    of a higher priority, or of the same priority that comes later in order (the queue share).
    """
    if _is_urgent(c, inputs) or not (inputs.weights or inputs.queue_shares):
        return None
    for s in selected:
        if _is_urgent(s, inputs) or (shares is not None and not shares(s.spec.route, c.spec.route)):
            continue
        if inputs.queue_shares and s.queue != c.queue:
            own, other = _queue_rank(inputs, c.queue), _queue_rank(inputs, s.queue)
            if other < own or (other == own and rank[id(s)] > rank[id(c)]):
                name = _queue(inputs, s.queue).name
                return Reason(
                    "full", {"position": "behind_queue", "queue": name}, f"behind queue {name}"
                )
            continue
        if s.spec.project != c.spec.project and rank[id(s)] > rank[id(c)]:
            return Reason(
                "full",
                {"position": "behind_project", "project": s.spec.project},
                f"fair share: project {s.spec.project} is behind",
            )
    return None


def _position(
    c: Candidate, selected: Sequence[Candidate], shares: Callable[[str, str], bool]
) -> dict[str, Any]:
    """Where a candidate that found no room stands when no fair share put it back: first in
    line (nothing selected in this pass took the room of its hosts), behind its own project's
    tickets, or behind other tickets that come first by priority."""
    ahead = [s for s in selected if shares(s.spec.route, c.spec.route)]
    if any(s.spec.project == c.spec.project for s in ahead):
        return {"position": "behind_own_project", "project": c.spec.project}
    if ahead:
        return {"position": "behind_others"}
    return {"position": "first"}


def _step_reason(
    c: Candidate,
    inputs: PlanInputs,
    hosts: Sequence[HostReport],
    slots: _Slots,
    selected: Sequence[Candidate],
    rank: Mapping[int, int],
) -> Reason | None:
    """Why the step in ``c.spec`` cannot start now: pause, quota reserve, no logged-in host for
    its runner, no free capacity on such hosts, or the account's running cap."""
    route, runner = c.spec.route, c.spec.runner.name
    reason = _paused_reason(c, inputs.pauses, inputs.now, inputs) or _reserve_reason(c, inputs)
    if reason is not None:
        return reason
    machines = _machines_of(inputs, c.queue)
    labels = inputs.host_labels
    on_route = [
        h for h in hosts if route in h.routes and matches(machines, h.host, labels.get(h.host, ()))
    ]
    if not on_route and machines is not None:
        return _machines_reason(c, inputs, machines)
    if not on_route:
        return Reason(
            "no_machine",
            {"route": route, "runner": None},
            f"no host online for route {route}",
        )
    if not any(h.runners.get(runner) and h.runners[runner].authenticated for h in on_route):
        return Reason(
            "no_machine",
            {"route": route, "runner": runner},
            f"runner {runner} logged out on every host for route {route}",
        )
    if not slots.fits(route, runner, c.queue):
        position = _position(c, selected, slots.shares_hosts)
        if slots.fits(route, None, c.queue):
            return Reason(
                "full",
                {**position, "route": route, "runner": runner},
                f"no free machine for runner {runner} on route {route}",
            )
        behind = _behind_reason(c, inputs, selected, rank, shares=slots.shares_hosts)
        return behind or Reason("full", {**position, "route": route}, "look-ahead full")
    return _account_cap_reason(c, inputs, selected)


def _machines_of(inputs: PlanInputs, queue: str) -> tuple[str, ...] | None:
    """The machines of ticket queue ``queue``; ``None`` (any) when it is not bound or unknown."""
    found = inputs.queues.get(queue) if queue else None
    return None if found is None else found.machines


def _host_state(h: HostReport, inputs: PlanInputs) -> str:
    max_age = timedelta(seconds=FRESH_INTERVALS * inputs.report_interval_s)
    if not timedelta(0) <= inputs.now - h.ts <= max_age:
        return "offline"
    if h.draining:
        return "draining"
    if not h.accepting:
        return "paused"
    return "ok"


def _machines_reason(c: Candidate, inputs: PlanInputs, machines: Sequence[str]) -> Reason:
    """Why no machine that the ticket's queue may use takes work: each matching host is
    offline, paused, draining or not on the route, or no host matches."""
    name = _queue(inputs, c.queue).name
    route = c.spec.route
    labels = inputs.host_labels
    states: dict[str, str] = {}
    for h in sorted(inputs.host_reports, key=lambda r: r.host):
        if matches(machines, h.host, labels.get(h.host, ())):
            state = _host_state(h, inputs)
            states[h.host] = state if state != "ok" or route in h.routes else "other_route"
    for selector in machines:  # a named host without any report is offline too
        kind, _, value = selector.partition(":")
        if kind == "host" and value not in states:
            states[value] = "offline"
    args: dict[str, Any] = {"queue": name, "machines": list(machines), "route": route}
    if not states:
        args["hosts"] = {}
        text = f"queue {name}: no machine matches {','.join(machines)}"
    else:
        args["hosts"] = states
        words = {"other_route": f"not on route {route}"}
        detail = ", ".join(f"{h} {words.get(s, s)}" for h, s in states.items())
        text = f"queue {name}: no machine of {','.join(machines)} takes work ({detail})"
    return Reason("machines", args, text)


def _named(skipped: Sequence[tuple[Candidate, Reason]]) -> str:
    """``<runner>: <reason>`` of each skipped step, joined by ``; ``."""
    return "; ".join(f"{s.spec.runner.name}: {why.text}" for s, why in skipped)


def _steps_reason(skipped: Sequence[tuple[Candidate, Reason]]) -> Reason:
    """Why a ticket waits: a lone step's reason as is, else the reason of each step.

    With several steps, the code and arguments are the first step's, and ``steps`` holds the
    runner, code and arguments of each step in order."""
    if len(skipped) == 1:
        return skipped[0][1]
    first = skipped[0][1]
    steps = [
        {"runner": s.spec.runner.name, "code": why.code, "args": dict(why.args)}
        for s, why in skipped
    ]
    return Reason(first.code, {**first.args, "steps": steps}, _named(skipped))


def plan(inputs: PlanInputs) -> Plan:
    """Decide which candidates start now and why each other item waits.

    Candidates are considered in fair-share order (urgent ones first, then the project that is
    furthest behind its weight; with queue shares, by queue priority, queue share and project
    share inside the queue, see the module docstring). For each, its steps are tried in order
    from ``first_step``: pause, quota reserve, a logged-in host and free capacity for the step's
    runner, and the account's running cap. The first step that passes is taken (steps of a lower
    tier come last, so only after every own step failed); then the running caps of the project,
    its queue and the pool, and the overlap with tickets in flight, are checked once for the
    ticket. A ticket whose steps all fail
    waits with the reason of each step.
    """
    reasons: dict[ItemRef, Reason] = {
        w.ref: Reason("no_project", {}, "no project matches") for w in inputs.unmatched
    }
    selected: list[Candidate] = []
    hosts = _fresh_hosts(inputs)

    slots = _Slots(inputs, hosts)

    picker = _Picker(inputs)
    chosen: set[int] = set()
    for c in picker.iterate(lambda c: id(c) in chosen):
        ref = c.item.ref
        skipped: list[tuple[Candidate, Reason]] = []
        pick: Candidate | None = None
        for i in range(min(c.first_step, len(c.steps) - 1), len(c.steps)):
            step = replace(c, spec=c.steps[i], step=i)
            picker.rank[id(step)] = picker.rank[id(c)]
            why = _step_reason(step, inputs, hosts, slots, selected, picker.rank)
            if why is None:
                pick = step
                break
            skipped.append((step, why))
        reason: Reason | None
        if pick is None:
            reason = _steps_reason(skipped)
        elif len(selected) >= inputs.max_claims_per_pass:
            limit = {"limit": inputs.max_claims_per_pass}
            behind = _behind_reason(c, inputs, selected, picker.rank)
            reason = (
                Reason("max_claims", {**behind.args, **limit}, behind.text)
                if behind is not None
                else Reason("max_claims", limit, "max claims per pass")
            )
        else:
            reason = _cap_reason(c, inputs, picker.taken, picker.taken_queue) or _overlap_reason(
                c, inputs, selected
            )
        if pick is None or reason is not None:
            reasons[ref] = reason or _other("not started")
            continue
        if skipped:
            pick = replace(pick, skipped=_named(skipped))
            picker.rank[id(pick)] = picker.rank[id(c)]
        slots.add(pick.spec.route, pick.spec.runner.name, pick.queue)
        selected.append(pick)
        chosen.add(id(c))
    queue_of = {c.item.ref: _queue(inputs, c.queue).name for c in inputs.candidates if c.queue}
    waiting = {ref: r.text for ref, r in reasons.items()}
    return Plan(selected=selected, waiting=waiting, reasons=reasons, queue_of=queue_of)
