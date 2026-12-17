"""One intake pass: claim ready tickets and submit their job runs (SPEC §3.3, §8.3, §8.4).

A pass reads the ready tickets, resolves each into a ``JobSpec`` (run number = the ticket's
``runs`` + 1), reads pauses, host reports, unstarted runs per route and unfinished runs per
project (for the fair share), and lets :func:`plan` choose. Before it claims anything, it
refreshes the base branch of every chosen project whose publisher has ``type = "repos"`` in torca
repos (once per project, ``IntakeDeps.refresh``): when the fetch fails and the entry has no base
branch, that project's tickets wait with the reason ``code store: …``; when the entry still has an
older base, a warning is logged and its jobs start from it. For every chosen ticket it then:

1. claims it with a fresh claim id and reads the claim back (``confirm_claim``); a loser logs
   ``lost claim`` and skips the ticket (SPEC §3.6);
2. calls the fault point ``intake.after_claim`` (chaos tests);
3. submits the job run with the job key as idempotency key, so a repeated submit returns the
   existing run;
4. appends the events ``item.claimed`` and ``job.submitted``.

Crash safety: a crash between claim and submit leaves a claimed ticket with no run, which the
reconciler resubmits with the same key after ``claim_grace_s``. A submit refused for good (for
example a missing deployment) releases the ticket to ``ready`` without counting the run (T3). When
Prefect cannot be reached the claim is kept and the pass stops: the reconciler or the next pass
repairs it. :class:`~torca.plugins.TrackerUnavailable` from ``list_ready`` skips the whole pass.

``dry_run`` reads the same inputs, writes nothing and returns the plan with a reason per waiting
ticket.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Protocol

from torca import paths
from torca.config.resolve import _repo_slug, account_key, project_for, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.contracts.pauses import PausesEnvelope
from torca.core.code_refresh import RefreshResult
from torca.core.report import changed_files
from torca.landing import InflightItem
from torca.model import ItemState
from torca.plan import Candidate, Plan, PlanInputs, plan
from torca.plugins import TrackerAdapter, TrackerError, TrackerUnavailable, WorkItem
from torca.prefect_io import PrefectError, PrefectUnavailable, RunInfo, StateType
from torca.store import Store
from torca.testing import faults
from torca.trackers.tickets import TicketsTracker, tracker_name

__all__ = [
    "AFTER_CLAIM",
    "EVENT_CLAIMED",
    "EVENT_RELEASED",
    "EVENT_SUBMITTED",
    "HOST_REPORT_INTERVAL_S",
    "READY_LIMIT",
    "IntakeDeps",
    "PrefectPort",
    "default_deps",
    "intake_pass",
]

_log = logging.getLogger(__name__)

AFTER_CLAIM = "intake.after_claim"
"""Fault point between a confirmed claim and the submit (SPEC §12.2 C1)."""

EVENT_CLAIMED = "item.claimed"
EVENT_SUBMITTED = "job.submitted"
EVENT_RELEASED = "item.released"

HOST_REPORT_INTERVAL_S = 30.0
"""How often a Watchkeeper publishes its host report (SPEC §4.4); freshness is three of these."""

READY_LIMIT = 500
"""Most ready tickets read per pass."""

_UNSTARTED = (StateType.SCHEDULED, StateType.PENDING)
_STARTED = (StateType.RUNNING, StateType.PAUSED, StateType.CANCELLING)
"""Unfinished runs that are not counted as unstarted; with ``_UNSTARTED`` they make a project's
running jobs for the fair share."""
_ROUTE_TAG = "torca-route:"
_PROJECT_TAG = "torca-project:"
_RUNNER_TAG = "torca-runner:"


class PrefectPort(Protocol):
    """What intake uses of :mod:`torca.prefect_io` (the module itself, or its double)."""

    def submit_job(self, spec: JobSpec, scheduled_time: datetime | None = None) -> RunInfo: ...

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
    ) -> list[RunInfo]: ...

    def read_pauses(self) -> PausesEnvelope: ...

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
    """Refreshes a ``repos`` project's base branch in torca repos before its jobs are submitted
    (SPEC R16, §8.2a); None when no project uses a ``repos`` publisher."""

    def installation_id(self) -> str:
        if self.installation:
            return self.installation
        if self.config.bridge.installation:
            return self.config.bridge.installation
        return paths.installation_id(paths.data_dir(self.config.bridge.data_dir))


def default_deps(config: TorcaConfig) -> IntakeDeps:
    """The Bridge's real dependencies: its store, torca tickets and :mod:`torca.prefect_io`, and
    a base refresher for torca repos when a project uses a ``repos`` publisher."""
    from torca import prefect_io
    from torca.core.code_refresh import default_refresher

    store = Store.in_data_dir(config.bridge.data_dir)
    tracker = TicketsTracker(name=tracker_name(config), store=store)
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


def _candidates(
    items: Sequence[WorkItem], cfg: TorcaConfig, installation: str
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


def _inflight(store: Store, cfg: TorcaConfig) -> list[InflightItem]:
    """Tickets whose results are not merged yet, each with its repository and with ``touches``
    plus the files its latest run changed (``docs/landing.md``)."""
    items: list[InflightItem] = []
    for t in store.list_tickets(_INFLIGHT):
        proj = cfg.projects.get(t.project)
        repo = t.repo or (proj.repo if proj is not None else None)
        if not repo:
            continue
        paths = tuple(dict.fromkeys([*t.touches, *changed_files(store, t.id)]))
        if paths:
            items.append(InflightItem(ticket_id=str(t.id), repo=_repo_slug(repo), paths=paths))
    return items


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
        run = deps.prefect.submit_job(spec)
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
    deps.store.append_event(
        EVENT_SUBMITTED,
        dedup_key=f"intake.submit:{spec.job_key}",
        job_key=spec.job_key,
        ticket_id=ticket_id,
        data={"flow_run_id": run.id, "route": spec.route, "runner": spec.runner.name},
    )
    _log.info("submitted %s to route %s (flow run %s)", spec.job_key, spec.route, run.id)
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


# ------------------------------------------------------------------------------------- pass


def intake_pass(deps: IntakeDeps, dry_run: bool = False) -> Plan:
    """Run one intake pass and return what it did (or, with ``dry_run``, would do).

    ``Plan.selected`` holds the tickets that were submitted (dry run: that would be), and
    ``Plan.waiting`` a reason for every other ready ticket, including the ones that lost their
    claim or whose submit failed. A pass skipped because the tracker is unavailable returns an
    empty plan.
    """
    cfg = deps.config
    try:
        items = deps.tracker.list_ready(READY_LIMIT)
    except TrackerUnavailable as exc:
        _log.warning("tracker %s unavailable, intake pass skipped: %s", deps.tracker.name, exc)
        return Plan()

    candidates, unmatched, failed = _candidates(items, cfg, deps.installation_id())
    pauses = deps.prefect.read_pauses().pauses
    reports = list(deps.prefect.read_host_reports().values())
    unstarted_runs = deps.prefect.find_runs(["torca"], _UNSTARTED)
    unstarted = _unstarted_by_route(unstarted_runs)
    started_runs = deps.prefect.find_runs(["torca"], _STARTED)
    running = _running_by_project([*unstarted_runs, *started_runs])
    accounts = {name: account_key(cfg, name) for name in cfg.runners}
    caps: dict[str, int] = {}
    for name, runner_cfg in cfg.runners.items():
        if runner_cfg.max_concurrent is not None:
            key = accounts[name]
            caps[key] = min(caps.get(key, runner_cfg.max_concurrent), runner_cfg.max_concurrent)
    decided = plan(
        PlanInputs(
            candidates=candidates,
            unmatched=unmatched,
            pauses=pauses,
            unstarted_by_route=unstarted,
            host_reports=reports,
            now=deps.clock(),
            lookahead=cfg.intake.lookahead,
            max_claims_per_pass=cfg.intake.max_claims_per_pass,
            report_interval_s=HOST_REPORT_INTERVAL_S,
            quota_reserve=cfg.quota.reserve,
            quota_windows=deps.store.list_quota_windows() if cfg.quota.reserve is not None else (),
            inflight=_inflight(deps.store, cfg) if any(c.item.touches for c in candidates) else (),
            landing={name: proj.landing for name, proj in cfg.projects.items()},
            running_by_project=running,
            weights={name: proj.weight for name, proj in cfg.projects.items()},
            max_running={name: proj.max_running for name, proj in cfg.projects.items()},
            max_running_total=cfg.intake.max_running_total,
            urgent_priority=cfg.intake.urgent_priority,
            accounts=accounts,
            running_by_runner=_running_by_runner([*unstarted_runs, *started_runs]) if caps else {},
            max_concurrent=caps,
        )
    )
    waiting = {**failed, **decided.waiting}
    if dry_run:
        return Plan(selected=list(decided.selected), waiting=waiting)

    blocked = _refresh_bases(deps, decided.selected)
    submitted: list[Candidate] = []
    stop_reason: str | None = None
    for c in decided.selected:
        if c.spec.project in blocked:
            waiting[c.item.ref] = blocked[c.spec.project]
            continue
        if stop_reason is not None:
            waiting[c.item.ref] = f"not tried: {stop_reason}"
            continue
        ok, reason, stop = _start(deps, c)
        if ok:
            submitted.append(c)
            continue
        waiting[c.item.ref] = reason or "not started"
        if stop:
            stop_reason = reason
    return Plan(selected=submitted, waiting=waiting)
