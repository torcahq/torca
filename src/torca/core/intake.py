"""One intake pass: claim ready tickets and submit their job runs.

A pass reads the ready tickets, resolves each into a ``JobSpec`` (run number = the ticket's
``runs`` + 1), reads pauses, host reports, unstarted runs per route and unfinished runs per
project (for the fair share), and lets :func:`plan` choose. Before it claims anything, it
refreshes the base branch of every chosen project whose publisher has ``type = "repos"`` in torca
repos (once per project, ``IntakeDeps.refresh``): when the fetch fails and the entry has no base
branch, that project's tickets wait with the reason ``code store: …``; when the entry still has an
older base, a warning is logged and its jobs start from it. For every chosen ticket it then:

1. claims it with a fresh claim id and reads the claim back (``confirm_claim``); a loser logs
   ``lost claim`` and skips the ticket;
2. calls the fault point ``intake.after_claim`` (chaos tests);
3. submits the job run with the job key as idempotency key, so a repeated submit returns the
   existing run;
4. appends the events ``item.claimed`` and ``job.submitted`` (with the ``runner`` it runs on).

Crash safety: a crash between claim and submit leaves a claimed ticket with no run, which the
reconciler resubmits with the same key after ``claim_grace_s``. A submit refused for good (for
example a missing deployment) releases the ticket to ``ready`` without counting the run (T3). When
Prefect cannot be reached the claim is kept and the pass stops: the reconciler or the next pass
repairs it. :class:`~torca.plugins.TrackerUnavailable` from ``list_ready`` skips the whole pass.

Budgets: before planning, the ``[budget]`` caps and the budget
windows of every queue are counted from the store's ``job.finished`` events. A reached cap
becomes an ordinary pause of its scope (``all`` or ``queue:<id>``, reason ``budget``) that ends
with the window, so :func:`plan` holds the tickets back and the pause expires by itself. Each
pause is recorded as a ``budget.paused`` event with the usage it was set at: a person who resumes
the scope early is respected until the usage grows. One ``budget_reached`` notice is sent per
scope and window.

``dry_run`` reads the same inputs, writes nothing and returns the plan with a reason per waiting
ticket.
"""

from __future__ import annotations

import dataclasses
import logging
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from torca import faults, machine_store, paths, queue_store, repo_store
from torca import queues as rules
from torca.bases import UNKNOWN_BASE, shown_base, ticket_base
from torca.budget import BudgetLimit, BudgetUsage, Window, reached, usage
from torca.config.resolve import (
    _repo_slug,
    account_key,
    project_for,
    resolve_job,
)
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.contracts.pauses import PausesEnvelope
from torca.control import machines as machines_control
from torca.core import repo_access
from torca.core.code_refresh import RefreshResult
from torca.core.report import changed_files
from torca.forecast import HISTORY, Forecast, ForecastInputs, Job, forecast
from torca.landing import BranchHolder, InflightItem, branch_name
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.notify import notify
from torca.pauses import add_pause
from torca.plan import Candidate, Plan, PlanInputs, PlanQueue, Reason, plan
from torca.plugins import (
    Notification,
    Notifier,
    TrackerAdapter,
    TrackerError,
    TrackerUnavailable,
    WorkItem,
)
from torca.prefect_io import (
    HOST_TAG_PREFIX,
    PrefectError,
    PrefectUnavailable,
    RunInfo,
    StateType,
)
from torca.store import Event, ForecastPass, ForecastRow, Store, StoreError, Ticket, Unmet
from torca.tracker_priority import follow_map
from torca.trackers.tickets import TicketsTracker, tracker_name

__all__ = [
    "AFTER_CLAIM",
    "BUDGET_SET_BY",
    "EVENT_BUDGET_PAUSED",
    "EVENT_CLAIMED",
    "EVENT_RELEASED",
    "EVENT_SUBMITTED",
    "HOST_REPORT_INTERVAL_S",
    "READY_LIMIT",
    "IntakeDeps",
    "PrefectPort",
    "QueueBudgets",
    "budget_limits",
    "budget_usages",
    "default_deps",
    "intake_pass",
    "queue_budgets",
]

_log = logging.getLogger(__name__)

AFTER_CLAIM = "intake.after_claim"
"""Fault point between a confirmed claim and the submit."""

EVENT_CLAIMED = "item.claimed"
EVENT_SUBMITTED = "job.submitted"
EVENT_RELEASED = "item.released"
EVENT_BUDGET_PAUSED = "budget.paused"
"""A reached budget paused its scope; ``data`` holds the usage the pause was set at."""

BUDGET_SET_BY = "budget"
"""``Pause.set_by`` of the pauses a reached budget adds."""

HOST_REPORT_INTERVAL_S = 30.0
"""How often a Watchkeeper publishes its host report; freshness is three of these."""

READY_LIMIT = 500
"""Most ready tickets read per pass."""

_UNSTARTED = (StateType.SCHEDULED, StateType.PENDING)
_STARTED = (StateType.RUNNING, StateType.PAUSED, StateType.CANCELLING)
"""Unfinished runs that are not counted as unstarted; with ``_UNSTARTED`` they make a project's
running jobs for the fair share."""
_ROUTE_TAG = "torca-route:"
_PROJECT_TAG = "torca-project:"
_RUNNER_TAG = "torca-runner:"
_TICKET_TAG = "torca-ticket:"
_QUEUE_TAG = "torca-queue:"


class PrefectPort(Protocol):
    """What intake uses of :mod:`torca.prefect_io` (the module itself, or its double)."""

    def submit_job(
        self,
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo: ...

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
    ) -> list[RunInfo]: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def update_pauses(self, fn: Callable[[PausesEnvelope], PausesEnvelope]) -> PausesEnvelope: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class IntakeDeps:
    """Everything one pass talks to."""

    config: TorcaConfig
    tracker: TrackerAdapter
    prefect: PrefectPort
    store: Store
    clock: Callable[[], datetime] = field(default=_utc_now)
    installation: str | None = None
    """The installation id in job keys; default ``[bridge].installation``, else the stored id."""
    refresh: Callable[[str], RefreshResult] | None = None
    """Refreshes a ``repos`` project's base branch in torca repos before its jobs are submitted;
    None when no project uses a ``repos`` publisher."""
    notifiers: Mapping[str, Notifier] | None = None
    """Replaces the channels built from ``[notify]`` for the ``budget_reached`` notice (tests)."""

    def installation_id(self) -> str:
        if self.installation:
            return self.installation
        if self.config.bridge.installation:
            return self.config.bridge.installation
        return paths.installation_id(paths.data_dir(self.config.bridge.data_dir))


def _publisher_of(config: TorcaConfig, name: str) -> object:
    from torca.core.reconcile import bridge_publisher  # reconcile imports this module

    return bridge_publisher(config, name)


def _imported(store: Store, config: TorcaConfig) -> list[str]:
    """Copy the profiles of the file to the store at the first Bridge start. The
    pass that copies them returns what to say about the entries left in the file; a later one
    says nothing (``torca doctor`` shows it at any time)."""
    try:
        if not repo_store.ensure_imported(store, config):
            return []
    except (sqlite3.Error, StoreError) as error:
        _log.warning("could not import the repositories of the configuration: %s", error)
        return []
    return repo_store.file_warnings(config)


def default_deps(config: TorcaConfig) -> IntakeDeps:
    """The Bridge's real dependencies: its store, torca tickets and :mod:`torca.prefect_io`, and
    a base refresher for torca repos when a project uses a ``repos`` publisher."""
    from torca import prefect_io
    from torca.core.code_refresh import default_refresher

    store = Store.in_data_dir(config.bridge.data_dir)
    for line in _imported(store, config):
        _log.warning("%s", line)
    try:
        # Each route of the config has its ticket queue (docs/ticket-queues.md); idempotent.
        queue_store.ensure_route_queues(store, config)
    except (sqlite3.Error, StoreError, queue_store.QueueConflict) as error:
        _log.warning("could not make the queues of the configured routes: %s", error)
    tracker = TicketsTracker(name=tracker_name(config), store=store, torca_config=config)
    uses_repos = any(
        (pub := config.publishers.get(proj.publisher)) is not None and pub.type == "repos"
        for proj in config.projects.values()
    )
    refresh = default_refresher(config).refresh if uses_repos else None
    return IntakeDeps(
        config=config, tracker=tracker, prefect=prefect_io, store=store, refresh=refresh
    )


# ---------------------------------------------------------------------------------- reading


def _unstarted_by_route(runs: Sequence[RunInfo]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for run in runs:
        for tag in run.tags:
            if tag.startswith(_ROUTE_TAG):
                route = tag.removeprefix(_ROUTE_TAG)
                counts[route] = counts.get(route, 0) + 1
    return counts


def _running_by_project(runs: Sequence[RunInfo]) -> dict[str, int]:
    """Unfinished job runs per project, from the ``torca-project:<p>`` tag (``job_tags``)."""
    counts: dict[str, int] = {}
    for run in runs:
        for tag in run.tags:
            if tag.startswith(_PROJECT_TAG):
                project = tag.removeprefix(_PROJECT_TAG)
                counts[project] = counts.get(project, 0) + 1
    return counts


def _running_by_runner(runs: Sequence[RunInfo]) -> dict[str, int]:
    """Unfinished job runs per runner name, from the ``torca-runner:<r>`` tag (``job_tags``)."""
    counts: dict[str, int] = {}
    for run in runs:
        for tag in run.tags:
            if tag.startswith(_RUNNER_TAG):
                runner = tag.removeprefix(_RUNNER_TAG)
                counts[runner] = counts.get(runner, 0) + 1
    return counts


def _unstarted_by_queue(runs: Sequence[RunInfo]) -> dict[tuple[str, str], int]:
    """Scheduled or Pending runs per ``(route, runner)``, from the route and runner tags."""
    counts: dict[tuple[str, str], int] = {}
    for run in runs:
        route = next((t.removeprefix(_ROUTE_TAG) for t in run.tags if t.startswith(_ROUTE_TAG)), "")
        runner = next(
            (t.removeprefix(_RUNNER_TAG) for t in run.tags if t.startswith(_RUNNER_TAG)), ""
        )
        if route and runner:
            counts[route, runner] = counts.get((route, runner), 0) + 1
    return counts


@dataclass(frozen=True, slots=True)
class _Queues:
    """The ticket queues of one pass (``docs/ticket-queues.md``)."""

    queues: dict[str, PlanQueue]
    running: dict[str, int]
    run_queue: dict[str, str]
    """The queue id each unfinished run counts for, by run id (see :func:`_with_queues`)."""


def _queue_of(
    deps: IntakeDeps, lookup: queue_store.QueueMap, project: str, ref: ItemRef, route: str
) -> str:
    """The queue id of a ticket: see :meth:`torca.queue_store.QueueMap.of`. A ticket of another
    tracker goes by its project, then its route."""
    ticket_id = _ticket_id(deps, ref)
    ticket = deps.store.get_ticket(ticket_id) if ticket_id is not None else None
    return lookup.of_item(ticket, project, route).id


def _with_queues(
    deps: IntakeDeps, candidates: list[Candidate], runs: Sequence[RunInfo]
) -> tuple[list[Candidate], _Queues | None]:
    """Give each candidate its queue and count the unfinished runs per queue: by the present queue
    of the run's ticket, else (a run without a ticket tag) by its ``torca-queue:<id>`` tag. The tag
    is the queue the run was made in; a project that was moved to another queue since (the upgrade
    to one rule) counts for its present one. ``None`` when the store has no queues yet. A store
    that cannot be read ends the pass: planning without the queues would start tickets of a paused
    or full one."""
    try:
        lookup = queue_store.queue_map(deps.store, deps.config)
    except queue_store.QueueNotFound as error:
        _log.debug("no ticket queues, planning without them: %s", error)
        return candidates, None
    queues = {
        q.id: PlanQueue(
            id=q.id,
            name=q.name,
            priority=q.priority,
            weight=q.weight,
            max_running=q.max_running,
            machines=q.machines,
        )
        for q in lookup.queues.values()
    }
    with_queue = [
        dataclasses.replace(
            c, queue=_queue_of(deps, lookup, c.spec.project, c.item.ref, c.spec.route)
        )
        for c in candidates
    ]
    running: dict[str, int] = {}
    run_queue: dict[str, str] = {}
    for run in runs:
        project = next(
            (t.removeprefix(_PROJECT_TAG) for t in run.tags if t.startswith(_PROJECT_TAG)), ""
        )
        queue = next((t.removeprefix(_QUEUE_TAG) for t in run.tags if t.startswith(_QUEUE_TAG)), "")
        ticket = next(
            (t.removeprefix(_TICKET_TAG) for t in run.tags if t.startswith(_TICKET_TAG)), ""
        )
        tracker, _, ident = ticket.partition("/")
        if ident:
            route = next(
                (t.removeprefix(_ROUTE_TAG) for t in run.tags if t.startswith(_ROUTE_TAG)), ""
            )
            queue = _queue_of(deps, lookup, project, ItemRef(tracker=tracker, id=ident), route)
        elif queue not in lookup.queues:  # no tag, or a queue deleted since
            continue
        running[queue] = running.get(queue, 0) + 1
        run_queue[run.id] = queue
    return with_queue, _Queues(queues, running, run_queue)


def _candidates(
    items: Sequence[WorkItem],
    cfg: TorcaConfig,
    installation: str,
    deps: IntakeDeps | None = None,
) -> tuple[list[Candidate], list[WorkItem], dict[ItemRef, str]]:
    """Resolve every item: candidates, items no project matches, and resolve failures."""
    candidates: list[Candidate] = []
    unmatched: list[WorkItem] = []
    failed: dict[ItemRef, str] = {}
    for item in items:
        project = project_for(item, cfg)
        if project is None:
            unmatched.append(item)
            continue
        try:
            spec = resolve_job(item, project, cfg, item.runs + 1, installation)
        except ValueError as exc:  # ResolveError, or a value a contract refuses
            failed[item.ref] = f"cannot resolve: {exc}"
            continue
        candidates.append(Candidate(item, spec))
    return candidates, unmatched, failed


_INFLIGHT = (ItemState.CLAIMED, ItemState.RUNNING, ItemState.IN_REVIEW, ItemState.RETRY)


def inflight_items(store: Store, cfg: TorcaConfig) -> list[InflightItem]:
    """Tickets whose results are not merged yet, each with its repository and with ``touches``
    plus the files its latest run changed (``docs/landing.md``)."""
    tickets = store.list_tickets(_INFLIGHT, bodies=False)
    queues = _queues_of(store, cfg, tickets)
    items = (rival_of(t, cfg, queues, changed=changed_files(store, t.id)) for t in tickets)
    return [i for i in items if i is not None]


_HOLDS_BRANCH = (ItemState.CLAIMED, ItemState.RUNNING, ItemState.RETRY)


def branch_holders(store: Store, cfg: TorcaConfig) -> list[BranchHolder]:
    """The branches tickets are working on: each ``claimed``, ``running`` or ``retry`` ticket
    holds its ``push_to`` (a report or review pushes nothing and holds none) and the branch of
    its own run, in its repository. ``in_review``,
    ``blocked``, ``done``, ``cancelled``, ``held`` and ``ready`` tickets hold none."""
    out: list[BranchHolder] = []
    for t in store.list_tickets(_HOLDS_BRANCH, bodies=False):
        proj = cfg.projects.get(t.project)
        repo = t.repo or (proj.repo if proj is not None else None)
        if not repo:
            continue
        onto = t.push_to if t.delivers == "change" else None
        for name in dict.fromkeys(b for b in (onto, t.branch) if b):
            out.append(BranchHolder(str(t.id), _repo_slug(repo), branch_name(name)))
    return out


def _queues_of(
    store: Store, cfg: TorcaConfig, tickets: Sequence[Ticket]
) -> queue_store.QueueMap | None:
    try:
        return queue_store.queue_map(store, cfg) if tickets else None
    except queue_store.QueueNotFound:
        return None


def rival_of(
    t: Ticket,
    cfg: TorcaConfig,
    queues: queue_store.QueueMap | None,
    changed: Sequence[str] = (),
) -> InflightItem | None:
    """What another ticket's repository, paths (``touches`` and ``changed`` files) and base
    branch say for the overlap rule; ``None`` without a repository or without paths."""
    proj = cfg.projects.get(t.project)
    repo = t.repo or (proj.repo if proj is not None else None)
    if not repo:
        return None
    paths = tuple(dict.fromkeys([*t.touches, *changed]))
    if not paths:
        return None
    base = None
    if proj is not None:
        queue = None if queues is None else queues.of(t)
        base = ticket_base(
            t,
            None if queue is None else queue.name,
            None if queue is None else queue.base,
            shown_base(proj),
        ).name
        base = None if base == UNKNOWN_BASE else base
    return InflightItem(ticket_id=str(t.id), repo=_repo_slug(repo), paths=paths, base=base)


# ---------------------------------------------------------------------------------- writing


def _ticket_id(deps: IntakeDeps, ref: ItemRef) -> int | None:
    if isinstance(deps.tracker, TicketsTracker) and ref.id.isdigit():
        return int(ref.id)
    return None


def _release(deps: IntakeDeps, c: Candidate, claim_id: str, why: str) -> None:
    """T3: give the ticket back to ``ready`` without counting the run."""
    ref = c.item.ref
    try:
        deps.tracker.release(ref, claim_id, to="ready", reason_md=why, counted="none")
    except (TrackerError, TrackerUnavailable) as exc:
        _log.warning("release of %s failed, the reconciler will repair it: %s", ref, exc)
        return
    deps.store.append_event(
        EVENT_RELEASED,
        dedup_key=f"intake.release:{c.spec.job_key}",
        job_key=c.spec.job_key,
        ticket_id=_ticket_id(deps, ref),
        data={"claim_id": claim_id, "run": c.spec.run, "to": "ready", "reason": why},
    )


def _start(deps: IntakeDeps, c: Candidate) -> tuple[bool, str | None, bool]:
    """Claim, confirm and submit one candidate.

    Returns ``(submitted, reason it waits, stop the pass)``.
    """
    item, spec = c.item, c.spec
    ref = item.ref
    claim_id = uuid.uuid4().hex
    try:
        result = deps.tracker.claim(item, claim_id, spec.run)
        won = result.ok and deps.tracker.confirm_claim(ref, claim_id)
    except TrackerUnavailable as exc:
        _log.warning("tracker unavailable while claiming %s, pass stopped: %s", ref, exc)
        return False, "tracker unavailable", True
    except TrackerError as exc:
        _log.warning("claim of %s failed: %s", ref, exc)
        return False, f"claim failed: {exc}", False
    if not won:
        detail = result.reason or "another claim won"
        _log.info("lost claim on %s (run %d): %s", ref, spec.run, detail)
        return False, f"lost claim: {detail}", False

    faults.hit(AFTER_CLAIM)

    try:
        # A worker that cannot read the bindings leaves a marked run alone.
        bound = machines_control.marker(deps.prefect, deps.store, c.queue)
        run = deps.prefect.submit_job(spec, queue=c.queue or None, machines=bound)
    except PrefectUnavailable as exc:
        # Keep the claim: the reconciler resubmits it with the same key after claim_grace_s.
        _log.warning("Prefect unavailable, %s stays claimed, pass stopped: %s", ref, exc)
        return False, "claimed, submit pending: Prefect unavailable", True
    except PrefectError as exc:
        why = f"submit failed: {exc}"
        _log.error("submit of %s refused, released to ready: %s", spec.job_key, exc)
        _release(deps, c, claim_id, why)
        return False, why, False

    ticket_id = _ticket_id(deps, ref)
    deps.store.append_event(
        EVENT_CLAIMED,
        dedup_key=f"intake.claim:{spec.job_key}",
        job_key=spec.job_key,
        ticket_id=ticket_id,
        data={"claim_id": claim_id, "run": spec.run, "project": spec.project},
    )
    data: dict[str, object] = {
        "flow_run_id": run.id,
        "route": spec.route,
        "runner": spec.runner.name,
    }
    if c.queue:
        data["queue"] = c.queue
    deps.store.append_event(
        EVENT_SUBMITTED,
        dedup_key=f"intake.submit:{spec.job_key}",
        job_key=spec.job_key,
        ticket_id=ticket_id,
        data=data,
    )
    _log.info(
        "submitted %s to route %s, runner %s (flow run %s)",
        spec.job_key,
        spec.route,
        spec.runner.name,
        run.id,
    )
    return True, None, False


def _refresh_bases(deps: IntakeDeps, selected: Sequence[Candidate]) -> dict[str, str]:
    """Refresh the base branch of every ``repos`` project among ``selected``, once each.

    Returns the projects whose jobs must wait, mapped to the reason. A failed fetch whose entry
    still has the base branch is only logged: the jobs start from the base the entry has.
    """
    if deps.refresh is None:
        return {}
    blocked: dict[str, str] = {}
    done: set[str] = set()
    for c in selected:
        project = c.spec.project
        if c.spec.publish.type != "repos" or project in done:
            continue
        done.add(project)
        try:
            result = deps.refresh(project)
        except Exception as exc:  # a refresh failure never stops the pass
            result = RefreshResult(ok=False, commit=None, reason=f"refresh failed: {exc}")
        if result.ok:
            continue
        if result.stale:
            _log.warning(
                "torca repos: %s; jobs of %s start from the base the entry has",
                result.reason,
                project,
            )
            continue
        _log.warning("torca repos: %s; jobs of %s wait", result.reason, project)
        blocked[project] = f"code store: {result.reason}"
    return blocked


# ---------------------------------------------------------------------------------- budgets

_WINDOWS: tuple[Window, ...] = ("day", "month")


@dataclass(frozen=True, slots=True)
class QueueBudgets:
    """The queues that have a budget window, and the queue each ticket is in now (to tell whose
    finished job a queue's budget counts). Read from the store with :func:`queue_budgets`."""

    queues: tuple[queue_store.Queue, ...] = ()
    ticket_queue: Mapping[int, str] = field(default_factory=dict)


def queue_budgets(store: Store, cfg: TorcaConfig) -> QueueBudgets:
    """The open queues with a budget and, only when there are some, the queue of every ticket (by
    :meth:`torca.queue_store.QueueMap.of`). A store with no queue yet has none."""
    try:
        lookup = queue_store.queue_map(store, cfg)
    except queue_store.QueueNotFound:
        return QueueBudgets()
    queues = tuple(
        q
        for q in lookup.queues.values()
        if any(getattr(q, key) is not None for key in rules.BUDGET_KEYS)
    )
    if not queues:
        return QueueBudgets()
    return QueueBudgets(queues, {t.id: lookup.of(t).id for t in store.list_tickets(bodies=False)})


def budget_limits(cfg: TorcaConfig, queues: QueueBudgets | None = None) -> list[BudgetLimit]:
    """Every cap: ``[budget]`` (scope ``all``), then each queue's, day before month. A project's
    ``[projects.<p>.budget]`` is not one (``torca config validate`` warns)."""
    limits: list[BudgetLimit] = []
    for window in _WINDOWS:
        cap = getattr(cfg.budget, window)
        if cap is not None and (cap.max_jobs is not None or cap.max_usd is not None):
            limits.append(BudgetLimit("all", window, cap.max_jobs, cap.max_usd))
    for queue in sorted(() if queues is None else queues.queues, key=lambda q: q.name):
        for window in _WINDOWS:
            jobs = getattr(queue, f"budget_{window}_jobs")
            usd = getattr(queue, f"budget_{window}_usd")
            if jobs is not None or usd is not None:
                limits.append(BudgetLimit(f"queue:{queue.id}", window, jobs, usd, queue.name))
    return limits


def budget_usages(
    cfg: TorcaConfig,
    events: Sequence[Event],
    now: datetime,
    queues: QueueBudgets | None = None,
) -> list[BudgetUsage]:
    """The usage of every cap in the window holding ``now``. A queue counts the finished jobs of
    the tickets that are in it now."""
    tz, assumed = cfg.budget.window_tz, cfg.budget.assumed_cost_usd
    of = {} if queues is None else queues.ticket_queue

    def counter(limit: BudgetLimit) -> Callable[[Event], bool] | None:
        queue_id = limit.queue
        if queue_id is None:
            return None
        return lambda e: e.ticket_id is not None and of.get(e.ticket_id) == queue_id

    return [
        usage(events, limit, now, tz, assumed, counter(limit))
        for limit in budget_limits(cfg, queues)
    ]


def _window_key(used: BudgetUsage) -> str:
    """``budget:<scope>:<window>:<window start>``: one per scope and window."""
    limit = used.limit
    return f"budget:{limit.scope}:{limit.window}:{used.window_start.isoformat()}"


def _paused_at(events: Iterable[Event]) -> dict[str, int]:
    """The jobs counted when each scope and window was last paused (``budget.paused``)."""
    seen: dict[str, int] = {}
    for event in events:
        if event.type == EVENT_BUDGET_PAUSED:
            key, jobs = event.data.get("window_key"), event.data.get("jobs")
            if isinstance(key, str) and isinstance(jobs, int):
                seen[key] = max(seen.get(key, 0), jobs)
    return seen


class _Once:
    """Dedup that sends a key once, whatever the cooldown."""

    def __init__(self, store: Store) -> None:
        self._store = store

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        del cooldown
        return self._store.should_notify(dedup_key, timedelta.max, now)

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self._store.mark_notified(dedup_key, now)


def _budget_pause(used: BudgetUsage, reason: str, now: datetime) -> Pause:
    return Pause(
        scope=PauseScope.parse(used.limit.scope),
        reason=PauseReason.BUDGET,
        since=now,
        until=used.window_end.astimezone(UTC),
        set_by=BUDGET_SET_BY,
        auto_resume=True,
        note=f"{reason}; set at {used.jobs} jobs, {used.usd:.2f} usd",
    )


def _covers_window(existing: Pause, pause: Pause) -> bool:
    return existing.until is not None and pause.until is not None and existing.until >= pause.until


def _record(deps: IntakeDeps, used: BudgetUsage, pause: Pause, reason: str) -> None:
    """Store the usage the pause holds at and send the one notice of its scope and window."""
    key = _window_key(used)
    deps.store.append_event(
        EVENT_BUDGET_PAUSED,
        dedup_key=f"intake.{key}:{used.jobs}",
        data={
            "window_key": key,
            "scope": str(pause.scope),
            "window": used.limit.window,
            "jobs": used.jobs,
            "usd": round(used.usd, 6),
            "until": pause.until.isoformat() if pause.until else None,
            "reason": reason,
        },
    )
    until = pause.until.isoformat() if pause.until else "resumed"
    n = Notification(
        kind="budget_reached",
        severity="warning",
        title=f"{pause.scope} paused: {reason}",
        body_md=(
            f"{reason}. No new job of `{pause.scope}` starts until {until}, when the window ends. "
            f"Run `torca resume {pause.scope}` to start jobs before that."
        ),
        dedup_key=key,
        facts={
            "scope": str(pause.scope),
            "window": used.limit.window,
            "jobs": str(used.jobs),
            "usd": f"{used.usd:.2f}",
            "until": until,
        },
    )
    try:
        notify(n, deps.config.notify, _Once(deps.store), deps.clock(), notifiers=deps.notifiers)
    except Exception as exc:  # a notice never stops the pass
        _log.warning("budget_reached notice for %s failed: %s", pause.scope, exc)


def _enforce_budgets(deps: IntakeDeps, now: datetime, dry_run: bool) -> list[Pause]:
    """Pause every scope whose budget is reached; return the pauses a dry run would add.

    A scope is left alone while any pause of it holds. A scope already paused in this window and
    resumed by a person is not paused again until its usage grows past the recorded one.
    """
    queues = queue_budgets(deps.store, deps.config)
    if not budget_limits(deps.config, queues):
        return []
    events = deps.store.list_events()
    paused_at = _paused_at(events)
    held = list(deps.prefect.read_pauses().pauses)
    todo: list[tuple[BudgetUsage, Pause, str]] = []
    new: list[Pause] = []
    for used in budget_usages(deps.config, events, now, queues):
        reason = reached(used)
        if reason is None:
            continue
        pause = _budget_pause(used, reason, now)
        existing = next((p for p in held if p.scope == pause.scope), None)
        if existing is not None and existing.active_at(now):
            if existing.set_by != BUDGET_SET_BY:
                continue  # someone else's pause holds the scope
            if _covers_window(existing, pause):
                # Ours: record the usage it holds at (a job that was running may have finished).
                todo.append((used, existing, reason))
                continue
            # Ours, but a shorter window (the day) than this one (the month): extend it.
        resumed_at = paused_at.get(_window_key(used))
        if resumed_at is not None and used.jobs <= resumed_at:
            continue  # resumed by a person in this window, and no job finished since
        held = add_pause([p for p in held if p.scope != pause.scope], pause)
        todo.append((used, pause, reason))
        new.append(pause)
    if dry_run:
        return new
    if new:

        def _add(env: PausesEnvelope) -> PausesEnvelope:
            pauses = list(env.pauses)
            for pause in new:
                current = next((p for p in pauses if p.scope == pause.scope), None)
                if current is not None and current.active_at(now):
                    if current.set_by == BUDGET_SET_BY:
                        pauses = add_pause(pauses, pause)  # the later window end wins
                    continue
                pauses = add_pause([p for p in pauses if p.scope != pause.scope], pause)
            return env.model_copy(update={"pauses": pauses})

        held = deps.prefect.update_pauses(_add).pauses
    for used, pause, reason in todo:
        current = next((p for p in held if p.scope == pause.scope), None)
        if current is None or current.set_by != BUDGET_SET_BY:
            continue  # someone else's pause won the race; it holds the scope anyway
        if pause in new:
            _log.info("%s paused until %s: %s", pause.scope, pause.until, reason)
        _record(deps, used, pause, reason)
    return []


def _other(text: str) -> Reason:
    """A reason the planner did not give: a failed resolve, refresh, claim or submit."""
    return Reason("other", {}, text)


def _budget_reasons(reasons: dict[ItemRef, Reason], pauses: Iterable[Pause]) -> None:
    """Prefix the wait reason of a ticket held by a budget pause with the budget's reason; its
    code becomes ``budget``, with the budget's text in ``budget``."""
    texts: dict[tuple[object, object], str] = {
        (p.scope.kind, p.scope.value): p.note.split(";")[0]
        for p in pauses
        if p.reason is PauseReason.BUDGET
    }
    for ref, why in reasons.items():
        if why.code != "paused":
            continue
        text = texts.get((why.args.get("scope"), why.args.get("value")))
        if text is not None:
            reasons[ref] = Reason("budget", {**why.args, "budget": text}, f"{text}; {why.text}")


def _tag(run: RunInfo, prefix: str) -> str:
    return next((t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)), "")


def _machine_inputs(
    deps: IntakeDeps, queues: _Queues | None, unstarted_runs: Sequence[RunInfo]
) -> dict[str, Any]:
    """The host labels and the unstarted runs of bound queues; nothing while
    no queue is bound, so the planner works exactly as before."""
    if queues is None or not any(q.machines is not None for q in queues.queues.values()):
        return {}
    labels = {h: list(v.labels) for h, v in machine_store.host_labels(deps.store).items()}
    bound: dict[tuple[str, str, str], int] = {}
    for run in unstarted_runs:
        queue = _tag(run, _QUEUE_TAG)
        found = queues.queues.get(queue)
        route, runner = _tag(run, _ROUTE_TAG), _tag(run, _RUNNER_TAG)
        if found is not None and found.machines is not None and route and runner:
            bound[route, runner, queue] = bound.get((route, runner, queue), 0) + 1
    return {"host_labels": labels, "unstarted_bound": bound}


def _publish_machines(deps: IntakeDeps) -> bool:
    """Publish the bindings and labels for the workers again (a write that failed at the change
    is made up for here). False when that fails (logged): the tickets of bound queues then wait
    this pass, since a worker could take their runs before it knows the binding."""
    prefect = deps.prefect
    if not hasattr(prefect, "read_variable") or not hasattr(prefect, "write_variable"):
        return True
    try:
        return machines_control.publish_to(prefect, deps.store)  # type: ignore[arg-type]
    except Exception as exc:
        _log.warning("could not publish which machines the queues may use: %s", exc)
        return False


def _unpublished_reason(queue: PlanQueue) -> Reason:
    """Why a ticket of the bound ``queue`` waits in a pass that could not publish the bindings."""
    machines = list(queue.machines or ())
    return Reason(
        "machines",
        {"queue": queue.name, "machines": machines, "published": False},
        f"queue {queue.name}: which machines it may use could not be published to the workers;"
        " tried again next pass",
    )


def _job(run: RunInfo, *, started: bool, queue: str | None = None) -> Job:
    return Job(
        project=_tag(run, _PROJECT_TAG),
        route=_tag(run, _ROUTE_TAG),
        runner=_tag(run, _RUNNER_TAG) or None,
        queue=_tag(run, _QUEUE_TAG) if queue is None else queue,
        host=(_tag(run, HOST_TAG_PREFIX) or None) if started else None,
        started_at=run.start_time if started else None,
    )


def _after_pass(inputs: PlanInputs, submitted: Sequence[Candidate]) -> PlanInputs:
    """The planner's inputs as the pass left them: its submits are unfinished runs now."""
    gone = {c.item.ref for c in submitted}
    by_project = dict(inputs.running_by_project)
    by_runner = dict(inputs.running_by_runner)
    by_queue = dict(inputs.running_by_queue)
    for c in submitted:
        project, runner = c.spec.project, c.spec.runner.name
        by_project[project] = by_project.get(project, 0) + 1
        by_runner[runner] = by_runner.get(runner, 0) + 1
        if c.queue:
            by_queue[c.queue] = by_queue.get(c.queue, 0) + 1
    return dataclasses.replace(
        inputs,
        candidates=[c for c in inputs.candidates if c.item.ref not in gone],
        running_by_project=by_project,
        running_by_runner=by_runner,
        running_by_queue=by_queue,
    )


def _forecast(
    deps: IntakeDeps,
    inputs: PlanInputs,
    submitted: Sequence[Candidate],
    unstarted_runs: Sequence[RunInfo],
    started_runs: Sequence[RunInfo],
    run_queue: Mapping[str, str],
) -> Forecast | None:
    """What starts next and where (``docs/queues.md``), worked out after the pass's submits.
    ``None`` when it fails: the error is logged and the stored forecast is marked old."""
    if not isinstance(deps.tracker, TicketsTracker):
        return None
    try:
        durations, pool = deps.store.finished_run_times(HISTORY)
        unstarted = sorted(
            unstarted_runs, key=lambda r: (r.expected_start_time is None, r.expected_start_time)
        )
        own = [
            Job(c.spec.project, c.spec.route, c.spec.runner.name, queue=c.queue) for c in submitted
        ]
        return forecast(
            ForecastInputs(
                plan=_after_pass(inputs, submitted),
                running=[_job(r, started=True, queue=run_queue.get(r.id)) for r in started_runs],
                unstarted=[
                    *(_job(r, started=False, queue=run_queue.get(r.id)) for r in unstarted),
                    *own,
                ],
                durations=durations,
                pool_durations=pool,
            )
        )
    except Exception:
        _log.exception("could not work out what starts next; the stored forecast is old")
        return None


def _forecast_rows(
    deps: IntakeDeps, ahead: Forecast | None, at: datetime
) -> tuple[ForecastPass, list[ForecastRow]] | None:
    """``ahead`` as the store keeps it; ``None`` without one, or when this fails (logged)."""
    if ahead is None:
        return None
    try:
        rows = [
            ForecastRow(number, p.position, p.host, p.wave, p.eta_s)
            for p in ahead.placed
            if (number := _ticket_id(deps, p.ref)) is not None
        ]
        facts = ForecastPass(
            at=at,
            horizon_s=ahead.horizon_s,
            lookahead=ahead.lookahead,
            placed=len(ahead.placed),
            cut=ahead.cut,
        )
    except Exception:
        _log.exception("could not store what starts next; the stored forecast is old")
        return None
    return facts, rows


def _prerequisite_reason(unmet: Sequence[Unmet]) -> tuple[str, Mapping[str, Any], str]:
    """``(code, args, text)`` of a ready ticket that waits for prerequisites: ``after`` while one
    that only has to be ``done`` is not; else ``after_pass``, which says what each review said."""
    if not unmet or any(not u.must_pass for u in unmet):
        numbers = ", ".join(str(u.prerequisite) for u in unmet)
        return "after", {"tickets": [u.prerequisite for u in unmet]}, f"waits for ticket {numbers}"
    parts = []
    for u in unmet:
        if u.counts is None:
            text = f"waits for ticket {u.prerequisite} to pass"
        else:  # the newest review that repeats it counts
            text = f"waits for ticket {u.counts} to pass (it repeats {u.prerequisite})"
        if u.state == "done":
            text += f"; it said {u.verdict.upper()}" if u.verdict else "; it gave no verdict"
        parts.append(text)
    return (
        "after_pass",
        {"tickets": [u.prerequisite if u.counts is None else u.counts for u in unmet]},
        "; ".join(parts),
    )


def _store_reasons(
    deps: IntakeDeps,
    reasons: Mapping[ItemRef, Reason],
    started: Iterable[Candidate],
    at: datetime,
    ahead: Forecast | None = None,
) -> None:
    """Keep why each ready torca ticket waits (``docs/queues.md``), with code ``after`` for the
    ones that wait for a prerequisite, and the forecast of the pass (``ahead``; ``None`` marks
    the stored one old). A failure is logged and never fails the pass."""
    if not isinstance(deps.tracker, TicketsTracker):
        return
    try:
        gone = {c.item.ref for c in started}
        rows: dict[int, tuple[str, Mapping[str, Any], str]] = {}
        for ticket_id, unmet in deps.store.unmet_prerequisites().items():
            rows[ticket_id] = _prerequisite_reason(unmet)
        for ref, why in reasons.items():
            number = _ticket_id(deps, ref)
            if number is not None and ref not in gone:
                rows[number] = (why.code, why.args, why.text)
        stored = _forecast_rows(deps, ahead, at)
        deps.store.replace_wait_reasons(rows, at, forecast=stored, forecast_old=stored is None)
    except Exception as exc:
        _log.warning("could not store why the ready tickets wait: %s", exc)


# ------------------------------------------------------------------------------------- pass


def _follow_trackers(deps: IntakeDeps) -> None:
    """Tickets that follow their tracker's priority take what the configuration gives now
    (:func:`torca.tracker_priority.follow_map`); a store that cannot be written skips it."""
    try:
        follow_map(deps.store, deps.config)
    except (StoreError, sqlite3.Error) as exc:
        _log.warning("tracker priorities not applied this pass: %s", exc)


def _fold_projects(deps: IntakeDeps, pauses: Sequence[Pause]) -> Sequence[Pause] | None:
    """The one-time step of the upgrade to one rule (``queue_store.fold_projects``), run here
    because the pauses are read here: the pauses of a queue go to the queues made out of it before
    any ticket is planned. Returns the pauses to plan with (read again after a fold); ``None``,
    with an error logged, when it raised: this pass starts nothing and the next one tries again."""

    def copy(new: list[Pause]) -> None:
        def add(env: PausesEnvelope) -> PausesEnvelope:
            held = list(env.pauses)
            for pause in new:
                held = add_pause(held, pause)
            return env.model_copy(update={"pauses": held})

        deps.prefect.update_pauses(add)

    try:
        if queue_store.fold_pending(deps.store):
            queue_store.fold_projects(deps.store, deps.config, pauses=pauses, copy_pauses=copy)
            pauses = list(deps.prefect.read_pauses().pauses)
        queue_store.fold_budgets(deps.store, deps.config)  # after the queues it copies to exist
        return pauses
    except Exception as exc:
        _log.error("the upgrade to one rule failed, no ticket is started in this pass: %s", exc)
        return None


def intake_pass(deps: IntakeDeps, dry_run: bool = False) -> Plan:
    """Run one intake pass and return what it did (or, with ``dry_run``, would do).

    ``Plan.selected`` holds the tickets that were submitted (dry run: that would be), and
    ``Plan.waiting`` a reason for every other ready ticket, including the ones that lost their
    claim or whose submit failed. A pass skipped because the tracker is unavailable returns an
    empty plan.
    """
    cfg = deps.config
    if not dry_run:
        _follow_trackers(deps)
    try:
        items = deps.tracker.list_ready(READY_LIMIT)
    except TrackerUnavailable as exc:
        _log.warning("tracker %s unavailable, intake pass skipped: %s", deps.tracker.name, exc)
        return Plan()

    if not dry_run:
        # Repositories a ticket registered or without a base branch: ask the publisher once.
        items = repo_access.check_ready(cfg, deps.store, deps.tracker, items, _publisher_of)
        with deps.store.read() as db:
            repo_store.apply(cfg, db)  # the default branch read just now
    candidates, unmatched, failed = _candidates(items, cfg, deps.installation_id(), deps)
    now = deps.clock()
    would_pause = _enforce_budgets(deps, now, dry_run)
    read = list(deps.prefect.read_pauses().pauses)
    pauses = [*read, *would_pause]
    if not dry_run:
        folded = _fold_projects(deps, read)
        if folded is None:
            return Plan()
        pauses = [*folded, *would_pause]
    reports = list(deps.prefect.read_host_reports().values())
    unstarted_runs = deps.prefect.find_runs(["torca"], _UNSTARTED)
    unstarted = _unstarted_by_route(unstarted_runs)
    started_runs = deps.prefect.find_runs(["torca"], _STARTED)
    running = _running_by_project([*unstarted_runs, *started_runs])
    candidates, queues = _with_queues(deps, candidates, [*unstarted_runs, *started_runs])
    accounts = {name: account_key(cfg, name) for name in cfg.runners}
    caps: dict[str, int] = {}
    for name, runner_cfg in cfg.runners.items():
        if runner_cfg.max_concurrent is not None:
            key = accounts[name]
            caps[key] = min(caps.get(key, runner_cfg.max_concurrent), runner_cfg.max_concurrent)
    inputs = PlanInputs(
        candidates=candidates,
        unmatched=unmatched,
        pauses=pauses,
        unstarted_by_route=unstarted,
        unstarted_by_queue=_unstarted_by_queue(unstarted_runs),
        host_reports=reports,
        now=now,
        lookahead=cfg.intake.lookahead,
        max_claims_per_pass=cfg.intake.max_claims_per_pass,
        report_interval_s=HOST_REPORT_INTERVAL_S,
        quota_reserve=cfg.quota.reserve,
        quota_windows=deps.store.list_quota_windows() if cfg.quota.reserve is not None else (),
        inflight=inflight_items(deps.store, cfg) if any(c.item.touches for c in candidates) else (),
        branch_holders=(
            branch_holders(deps.store, cfg)
            if any(c.spec.publish.push_to for c in candidates)
            else ()
        ),
        landing={name: proj.landing for name, proj in cfg.projects.items()},
        running_by_project=running,
        max_running_total=cfg.intake.max_running_total,
        urgent_priority=cfg.intake.urgent_priority,
        accounts=accounts,
        running_by_runner=_running_by_runner([*unstarted_runs, *started_runs]) if caps else {},
        max_concurrent=caps,
        queues=queues.queues if queues else {},
        running_by_queue=queues.running if queues else {},
        **_machine_inputs(deps, queues, unstarted_runs),
    )
    published = dry_run or _publish_machines(deps)
    decided = plan(inputs)
    reasons = {ref: _other(why) for ref, why in failed.items()} | decided.reasons
    _budget_reasons(reasons, pauses)
    if dry_run:
        return _plan(list(decided.selected), reasons, decided.queue_of)

    blocked = _refresh_bases(deps, decided.selected)
    submitted: list[Candidate] = []
    stop_reason: str | None = None
    for c in decided.selected:
        if c.spec.project in blocked:
            reasons[c.item.ref] = _other(blocked[c.spec.project])
            continue
        if stop_reason is not None:
            reasons[c.item.ref] = _other(f"not tried: {stop_reason}")
            continue
        queue = inputs.queues.get(c.queue) if c.queue else None
        if not published and queue is not None and queue.machines is not None:
            reasons[c.item.ref] = _unpublished_reason(queue)
            continue
        ok, reason, stop = _start(deps, c)
        if ok:
            submitted.append(c)
            continue
        reasons[c.item.ref] = _other(reason or "not started")
        if stop:
            stop_reason = reason
    ahead = _forecast(
        deps, inputs, submitted, unstarted_runs, started_runs, queues.run_queue if queues else {}
    )
    _store_reasons(deps, reasons, submitted, now, ahead)
    return _plan(submitted, reasons, decided.queue_of)


def _plan(
    selected: list[Candidate], reasons: dict[ItemRef, Reason], queue_of: dict[ItemRef, str]
) -> Plan:
    waiting = {ref: why.text for ref, why in reasons.items()}
    return Plan(selected=selected, waiting=waiting, reasons=reasons, queue_of=queue_of)
