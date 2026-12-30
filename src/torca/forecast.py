"""The forecast: what starts next, and on which machine (``docs/queues.md``). No I/O.

The forecast runs :func:`torca.plan.plan` itself forward on a copy of the state the intake pass
ended with, so the picture cannot disagree with the rule that really starts tickets:

1. every running job gets an expected end: its start plus the usual time of its project (the
   median of its last finished runs; with fewer than :data:`MIN_HISTORY`, the pool's median); a
   job already past its usual time ends :data:`OVERDUE` from now;
2. the copy's clock moves to the next expected end (or the end of a pause or a quota window), and
   that job's slot is freed;
3. workers pull: each submitted run, oldest first, goes to the least busy host of its route that
   has a free slot and the run's runner logged in;
4. :func:`plan` runs on the copy (again at the same clock while it starts something, as the next
   passes would), and the runs it submits are pulled the same way.

Every ready ticket whose run is pulled gets a :class:`Placed`: its position in order of start
over all projects, the host (a guess: workers pull their runs), the wave (1 when its slot is free
now or is freed by a job running now, 2 when it is freed by a job of wave 1, and so on) and the
time from now. The forecast stops when no ready ticket is left, :data:`MAX_PLACED` tickets are
placed, or :data:`HORIZON` is covered. Without :data:`MIN_HISTORY` finished runs in the pool there
are no times: the order goes by a nominal run time and ``eta_s`` is ``None``.
"""

from __future__ import annotations

import heapq
import statistics
from collections.abc import Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta

from torca.contracts.hostreport import HostReport, SlotInfo
from torca.contracts.parts import ItemRef
from torca.landing import InflightItem
from torca.machines import matches
from torca.plan import FRESH_INTERVALS, Candidate, PlanInputs, plan

__all__ = [
    "HISTORY",
    "HORIZON",
    "MAX_PLACED",
    "MIN_HISTORY",
    "NOMINAL",
    "OVERDUE",
    "Forecast",
    "ForecastInputs",
    "Job",
    "Placed",
    "forecast",
    "usual_time",
]

HORIZON = timedelta(hours=4)
"""How far ahead the forecast looks."""
MAX_PLACED = 200
"""Most tickets the forecast places."""
HISTORY = 20
"""Finished runs per project (and of the pool) whose median is the usual time."""
MIN_HISTORY = 3
"""Fewer finished runs than this give no usual time."""
OVERDUE = timedelta(minutes=1)
"""When a job already past its usual time is expected to end, from now."""
NOMINAL = timedelta(hours=1)
"""The run time that orders the forecast when the pool has too little history for times."""


@dataclass(frozen=True, slots=True)
class Job:
    """An unfinished job run: running (``started_at`` set, ``host`` when known) or submitted and
    not started yet. ``runner`` is ``None`` for a run without a runner tag."""

    project: str
    route: str
    runner: str | None = None
    queue: str = ""
    host: str | None = None
    started_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ForecastInputs:
    """The state the intake pass ended with.

    ``plan`` are the planner's inputs as after the pass: the candidates that did not start, and
    the runs submitted in the pass counted in ``unstarted_by_*`` and ``running_by_*``. ``running``
    and ``unstarted`` are the same runs one by one (``unstarted`` oldest first, the pass's own
    submits last). ``durations`` holds the run times in seconds of each project's last finished
    runs, ``pool_durations`` those of the pool.
    """

    plan: PlanInputs
    running: Sequence[Job] = ()
    unstarted: Sequence[Job] = ()
    durations: Mapping[str, Sequence[float]] = field(default_factory=dict)
    pool_durations: Sequence[float] = ()
    horizon: timedelta = HORIZON
    max_placed: int = MAX_PLACED


@dataclass(frozen=True, slots=True)
class Placed:
    """A ready ticket the forecast gave a slot."""

    ref: ItemRef
    project: str
    position: int
    host: str | None
    wave: int
    eta_s: float | None
    """Seconds from the pass to the expected start; ``None`` without enough history."""


@dataclass(frozen=True, slots=True)
class Forecast:
    """What starts next. ``cut`` says the list stopped at ``max_placed`` with tickets left."""

    at: datetime
    horizon_s: float
    lookahead: int
    placed: list[Placed]
    cut: bool
    timed: bool


def usual_time(
    project: str, durations: Mapping[str, Sequence[float]], pool: Sequence[float]
) -> timedelta | None:
    """The median of the project's last :data:`HISTORY` run times; with fewer than
    :data:`MIN_HISTORY` the pool's; ``None`` when the pool has too few as well."""
    own = list(durations.get(project, ()))[-HISTORY:]
    if len(own) >= MIN_HISTORY:
        return timedelta(seconds=statistics.median(own))
    pooled = list(pool)[-HISTORY:]
    if len(pooled) >= MIN_HISTORY:
        return timedelta(seconds=statistics.median(pooled))
    return None


@dataclass
class _Host:
    report: HostReport
    used: int
    free: list[int]
    """A heap of the waves of the jobs that left each free slot (0: free now or a job of now)."""


@dataclass
class _Run:
    job: Job
    end: datetime
    wave: int
    host: _Host | None


@dataclass
class _Pending:
    job: Job
    candidate: Candidate | None = None


def _add[K](counts: MutableMapping[K, int], key: K, n: int) -> None:
    value = counts.get(key, 0) + n
    if value > 0:
        counts[key] = value
    else:
        counts.pop(key, None)


class _Copy:
    """The state the forecast moves forward."""

    def __init__(self, inputs: ForecastInputs) -> None:
        base = inputs.plan
        self.base = base
        self.now = base.now
        self.clock = base.now
        self.timed = len(list(inputs.pool_durations)[-HISTORY:]) >= MIN_HISTORY
        self.durations = inputs.durations
        self.pool = inputs.pool_durations
        self.usual_cache: dict[str, timedelta] = {}
        self.max_age = timedelta(seconds=FRESH_INTERVALS * base.report_interval_s)
        self.hosts: dict[str, _Host] = {}
        for r in base.host_reports:
            free = max(0, r.slots.limit - r.slots.used)
            self.hosts[r.host] = _Host(r, r.slots.limit - free, [0] * free)
        self.running: list[tuple[datetime, int, _Run]] = []
        self.seq = 0
        for job in inputs.running:
            usual = self.usual(job.project)
            start = job.started_at or self.now
            end = start + usual
            if end <= self.now:
                end = self.now + OVERDUE
            self._push(_Run(job, end, 0, self.hosts.get(job.host or "")))
        self.pending: list[_Pending] = [_Pending(j) for j in inputs.unstarted]
        self.candidates: list[Candidate] = list(base.candidates)
        self.by_project: dict[str, int] = dict(base.running_by_project)
        self.by_runner: dict[str, int] = dict(base.running_by_runner)
        self.by_queue: dict[str, int] = dict(base.running_by_queue)
        self.by_queue_project: dict[tuple[str, str], int] = dict(base.running_by_queue_project)
        self.inflight: list[InflightItem] = list(base.inflight)
        self.placed: list[Placed] = []
        # Other moments the planner's answer can change: a pause or a quota window ends.
        moments = [p.until for p in base.pauses if p.until is not None]
        moments += [w.resets_at for w in base.quota_windows if w.resets_at is not None]
        self.moments = sorted(m for m in moments if m > self.now)

    def usual(self, project: str) -> timedelta:
        found = self.usual_cache.get(project)
        if found is None:
            found = usual_time(project, self.durations, self.pool) if self.timed else None
            found = found or NOMINAL
            self.usual_cache[project] = found
        return found

    def _push(self, run: _Run) -> None:
        heapq.heappush(self.running, (run.end, self.seq, run))
        self.seq += 1

    def next_moment(self) -> datetime | None:
        ends = [self.running[0][0]] if self.running else []
        ends += [m for m in self.moments if m > self.clock][:1]
        return min(ends) if ends else None

    def finish_until(self, at: datetime) -> None:
        """Move the clock to ``at`` and free the slot of every job that ends by then."""
        self.clock = at
        while self.running and self.running[0][0] <= at:
            _, _, run = heapq.heappop(self.running)
            job = run.job
            _add(self.by_project, job.project, -1)
            if job.runner:
                _add(self.by_runner, job.runner, -1)
            if job.queue:
                _add(self.by_queue, job.queue, -1)
                _add(self.by_queue_project, (job.queue, job.project), -1)
            host = run.host
            if host is not None and host.used > 0:
                host.used -= 1
                heapq.heappush(host.free, run.wave)

    def _host_for(self, job: Job) -> _Host | None:
        """The least busy usable host of the run's route with a free slot."""
        best: _Host | None = None
        best_key: tuple[float, int, str] | None = None
        for name, h in self.hosts.items():
            r = h.report
            if not h.free or not r.accepting or r.draining or job.route not in r.routes:
                continue
            if not timedelta(0) <= self.now - r.ts <= self.max_age:
                continue
            if not any(s.authenticated for n, s in r.runners.items() if job.runner in (None, n)):
                continue
            bound = self.base.queues.get(job.queue) if job.queue else None
            if bound is not None and not matches(
                bound.machines, name, self.base.host_labels.get(name, ())
            ):
                continue
            key = (h.used / max(1, r.slots.limit), h.used, name)
            if best_key is None or key < best_key:
                best, best_key = h, key
        return best

    def pull(self) -> None:
        """Workers pull: each submitted run, oldest first, to a host with a free slot."""
        left: list[_Pending] = []
        for p in self.pending:
            host = self._host_for(p.job)
            if host is None:
                left.append(p)
                continue
            wave = heapq.heappop(host.free) + 1
            host.used += 1
            job = replace(p.job, host=host.report.host, started_at=self.clock)
            self._push(_Run(job, self.clock + self.usual(job.project), wave, host))
            if p.candidate is not None:
                eta = (self.clock - self.now).total_seconds() if self.timed else None
                self.placed.append(
                    Placed(
                        ref=p.candidate.item.ref,
                        project=job.project,
                        position=len(self.placed) + 1,
                        host=host.report.host,
                        wave=wave,
                        eta_s=eta,
                    )
                )
        self.pending = left

    def _inputs(self) -> PlanInputs:
        by_route: dict[str, int] = {}
        by_queue: dict[tuple[str, str], int] = {}
        bound: dict[tuple[str, str, str], int] = {}
        for p in self.pending:
            by_route[p.job.route] = by_route.get(p.job.route, 0) + 1
            if p.job.runner:
                key = (p.job.route, p.job.runner)
                by_queue[key] = by_queue.get(key, 0) + 1
                q = self.base.queues.get(p.job.queue) if p.job.queue else None
                if q is not None and q.machines is not None:
                    bkey = (p.job.route, p.job.runner, p.job.queue)
                    bound[bkey] = bound.get(bkey, 0) + 1
        reports = [
            h.report.model_copy(
                update={
                    # A fresh report stays fresh in the copy; a stale one stays stale.
                    "ts": h.report.ts + (self.clock - self.now),
                    "slots": SlotInfo(
                        limit=h.report.slots.limit,
                        used=h.report.slots.limit - len(h.free),
                        max=h.report.slots.max,
                    ),
                }
            )
            for h in self.hosts.values()
        ]
        return replace(
            self.base,
            candidates=self.candidates,
            unmatched=(),
            now=self.clock,
            host_reports=reports,
            unstarted_by_route=by_route,
            unstarted_by_queue=by_queue,
            unstarted_bound=bound,
            running_by_project=self.by_project,
            running_by_runner=self.by_runner,
            running_by_queue=self.by_queue,
            running_by_queue_project=self.by_queue_project,
            inflight=self.inflight,
        )

    def submit(self) -> bool:
        """Run the planner on the copy; its selected tickets become submitted runs."""
        decided = plan(self._inputs())
        if not decided.selected:
            return False
        started = {c.item.ref for c in decided.selected}
        self.candidates = [c for c in self.candidates if c.item.ref not in started]
        for c in decided.selected:
            spec = c.spec
            job = Job(
                project=spec.project, route=spec.route, runner=spec.runner.name, queue=c.queue
            )
            self.pending.append(_Pending(job, c))
            _add(self.by_project, spec.project, 1)
            _add(self.by_runner, spec.runner.name, 1)
            if c.queue:
                _add(self.by_queue, c.queue, 1)
                _add(self.by_queue_project, (c.queue, spec.project), 1)
            if c.item.touches:
                repo = spec.repo.slug or spec.repo.url
                self.inflight.append(
                    InflightItem(
                        ticket_id=c.item.ref.id,
                        repo=repo,
                        paths=tuple(c.item.touches),
                        base=spec.repo.base_branch,
                    )
                )
        return True

    def waiting(self) -> bool:
        """Whether a ready ticket is still without a slot."""
        return bool(self.candidates) or any(p.candidate is not None for p in self.pending)


def forecast(inputs: ForecastInputs) -> Forecast:
    """Run the planner forward on a copy of the state; see the module docstring."""
    copy = _Copy(inputs)
    end = copy.now + inputs.horizon
    limit = inputs.max_placed
    copy.pull()
    while copy.waiting() and len(copy.placed) < limit:
        # The passes at this moment: plan and pull until nothing more starts.
        while len(copy.placed) < limit and copy.candidates and copy.submit():
            copy.pull()
        if not copy.waiting() or len(copy.placed) >= limit:
            break
        at = copy.next_moment()
        if at is None or at > end:
            break
        copy.finish_until(at)
        copy.pull()
    placed = copy.placed[:limit]
    cut = len(copy.placed) >= limit and (len(copy.placed) > limit or copy.waiting())
    return Forecast(
        at=copy.now,
        horizon_s=inputs.horizon.total_seconds(),
        lookahead=inputs.plan.lookahead,
        placed=placed,
        cut=cut,
        timed=copy.timed,
    )
