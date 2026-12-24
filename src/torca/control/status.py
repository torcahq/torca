"""``torca status``: pauses, queues, every unfinished job and every host (SPEC §7, §11.6)."""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from typing import Protocol

from pydantic import SerializerFunctionWrapHandler, model_serializer

from torca.budget import reached, resumes_at
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, HostSettings
from torca.contracts.pauses import PausesEnvelope
from torca.control import ViewModel, pauses
from torca.control.pauses import PauseView, pause_view
from torca.core.intake import HOST_REPORT_INTERVAL_S, budget_usages
from torca.core.work_stuck import hold_up
from torca.hoststate import host_state
from torca.model import Pause
from torca.paths import data_dir
from torca.plan import FRESH_INTERVALS
from torca.prefect_io import RunInfo, StateType
from torca.redact import redact, redact_model
from torca.store import DB_NAME, Store, StoreError

__all__ = [
    "RUNS_PER_STATE",
    "BudgetView",
    "BudgetsView",
    "HeldUpView",
    "HostView",
    "JobView",
    "RouteView",
    "RunnerView",
    "StatusPort",
    "StatusView",
    "budgets",
    "status",
]

_log = logging.getLogger(__name__)

RUNS_PER_STATE = 200
"""Most runs read per state: the largest page a Prefect server returns."""

_UNFINISHED = (
    StateType.RUNNING,
    StateType.CANCELLING,
    StateType.PENDING,
    StateType.PAUSED,
    StateType.SCHEDULED,
)
_UNSTARTED = (StateType.SCHEDULED, StateType.PENDING)


class StatusPort(Protocol):
    """What ``status`` reads from :mod:`torca.prefect_io` (the module, or its double)."""

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
    ) -> list[RunInfo]: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


class RouteView(ViewModel):
    """Scheduled and Pending job runs of one route."""

    route: str
    unstarted: int


class JobView(ViewModel):
    """One job run that is not finished. ``age_s`` is the time in its current state."""

    run_id: str
    job_key: str
    ticket: str | None
    project: str | None
    route: str | None
    runner: str | None
    state: str
    host: str | None
    phase: str | None
    age_s: int | None
    started_at: datetime | None = None
    """When the run started; ``None`` while it has not (never the scheduled time)."""


class RunnerView(ViewModel):
    name: str
    available: bool
    authenticated: bool
    auth_failed_at: datetime | None


class HostView(ViewModel):
    """The last report of one host. ``stale`` means intake no longer counts its slots.

    ``state`` and ``reason`` say whether the host takes new jobs and if not why
    (:mod:`torca.hoststate`); a stale report gives ``stale`` whatever it says, as the host takes
    no job until it reports again. ``slots_limit`` is the effective number of slots, ``slots_max``
    the configured ``limit``. ``cpu_pct``, ``mem_pct``, ``busy``, ``busy_reason`` and
    ``slots_max`` are ``None`` for an older worker that does not report them (LOAD-SHOW)."""

    host: str
    accepting: bool
    draining: bool
    state: str
    reason: str
    slots_used: int
    slots_limit: int
    slots_max: int | None
    cpu_pct: float | None
    mem_pct: float | None
    busy: bool | None
    busy_reason: str | None
    scratch_free_gb: float | None
    memory_free_gb: float | None
    report_age_s: int
    stale: bool
    runners: list[RunnerView]
    settings: HostSettings | None = None
    """Effective settings and where they come from; ``None`` for an older worker."""


HELD_UP_SHOWN = 5
"""Most roots ``status`` lists under "Held up by"."""


class HeldUpView(ViewModel):
    """A ticket that ready tickets wait behind and that needs a person (WORK-STUCK)."""

    ticket: int
    project: str
    title: str
    state: str
    what: str
    """``blocked``, ``cancelled``, ``held``, ``waits for missing ticket N`` or ``in a cycle of
    waits``."""
    behind: int
    """How many ready tickets wait behind it, directly or through others."""


class StatusView(ViewModel):
    pauses: list[PauseView]
    routes: list[RouteView]
    jobs: list[JobView]
    hosts: list[HostView]
    truncated: bool
    """True when a state had more runs than one read returns, so ``jobs`` is incomplete."""
    merger: list[str] | None = None
    """One line per merger lane; left out (also of the JSON) when no project has the merger on
    and the store has no lane."""
    held_up: list[HeldUpView] | None = None
    """The first roots that ready tickets wait behind, most waiting first; left out (also of
    the JSON) when no ready ticket waits for one."""
    held_up_total: int | None = None
    """How many such roots there are; left out with ``held_up``."""

    @model_serializer(mode="wrap")
    def _without_empty_merger(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        data: dict[str, object] = handler(self)
        if self.merger is None:
            data.pop("merger", None)
        if not self.held_up:
            data.pop("held_up", None)
            data.pop("held_up_total", None)
        return data


class BudgetView(ViewModel):
    """One configured budget in the window holding now. ``resumes_at`` is set when it is reached."""

    scope: str
    window: str
    jobs: int
    max_jobs: int | None
    usd: float
    max_usd: float | None
    window_start: datetime
    window_end: datetime
    reached: bool
    resumes_at: datetime | None


class BudgetsView(ViewModel):
    """``status --budgets``: every configured budget, ``[budget]`` first."""

    budgets: list[BudgetView]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _tag(run: RunInfo, name: str) -> str | None:
    prefix = f"torca-{name}:"
    return next((t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)), None)


def _age(since: datetime | None, now: datetime) -> int | None:
    return None if since is None else max(0, int((now - since).total_seconds()))


def _job_view(run: RunInfo, reports: list[HostReport], now: datetime) -> JobView:
    """``reports`` are newest first; the job flow's host tag wins over what a report lists."""
    job_key = _tag(run, "key") or ""
    host = _tag(run, "host")
    phase = None
    for report in reports:
        if host is not None and report.host != host:
            continue
        running = next((r for r in report.running if r.job_key == job_key), None)
        if running is not None:
            host, phase = report.host, running.phase.value
            break
    state = run.state
    since = (state.timestamp if state else None) or run.expected_start_time
    return JobView(
        run_id=run.id,
        job_key=job_key,
        ticket=_tag(run, "ticket"),
        project=_tag(run, "project"),
        route=_tag(run, "route"),
        runner=_tag(run, "runner"),
        state=state.type.value.lower() if state else "unknown",
        host=host,
        phase=phase,
        age_s=_age(since, now),
        started_at=run.start_time,
    )


def _ago(seconds: int) -> str:
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 86400}d{seconds % 86400 // 3600}h"


def _host_view(report: HostReport, held: Sequence[Pause], now: datetime) -> HostView:
    age = now - report.ts
    age_s = max(0, int(age.total_seconds()))
    stale = age.total_seconds() > FRESH_INTERVALS * HOST_REPORT_INTERVAL_S
    # A stale report says nothing about now: intake no longer counts the host, so whatever the
    # last report said, the host takes no job.
    verdict = host_state(report, held, now=now)
    state, reason = (
        ("stale", f"stale: no report for {_ago(age_s)}")
        if stale
        else (verdict.state, verdict.reason)
    )
    return HostView(
        host=report.host,
        accepting=report.accepting,
        draining=report.draining,
        state=state,
        reason=reason,
        slots_used=report.slots.used,
        slots_limit=report.slots.limit,
        slots_max=report.slots.max,
        cpu_pct=report.cpu_pct,
        mem_pct=report.mem_pct,
        busy=report.busy,
        busy_reason=report.busy_reason,
        scratch_free_gb=report.scratch.free_gb if report.scratch else None,
        memory_free_gb=report.memory.free_gb if report.memory else None,
        report_age_s=age_s,
        stale=stale,
        settings=report.settings,
        runners=[
            RunnerView(
                name=name,
                available=runner.available,
                authenticated=runner.authenticated,
                auth_failed_at=runner.auth_failed_at,
            )
            for name, runner in sorted(report.runners.items())
        ],
    )


def status(
    config_path: str | os.PathLike[str] | None,
    *,
    clock: Callable[[], datetime] = _utc_now,
) -> StatusView:
    """Read everything ``status`` shows. Writes nothing."""
    config = load_config(config_path)
    prefect: StatusPort = pauses.connect(config)
    now = clock()
    held = prefect.read_pauses().pauses
    names = pauses.queue_names(config) if any(p.scope.kind == "queue" for p in held) else None
    reports = sorted(prefect.read_host_reports().values(), key=lambda r: r.ts, reverse=True)

    truncated = False
    runs: dict[str, RunInfo] = {}
    # One read per state, so that many scheduled runs cannot hide the running ones. A run that
    # changes state between two reads appears once, with the later state.
    for state in _UNFINISHED:
        found = prefect.find_runs(["torca"], [state], limit=RUNS_PER_STATE)
        truncated = truncated or len(found) >= RUNS_PER_STATE
        # Only job runs carry a job key; intake and report runs do not.
        runs.update({run.id: run for run in found if _tag(run, "key")})

    unstarted = dict.fromkeys(config.routes, 0)
    for run in runs.values():
        route = _tag(run, "route")
        if route and run.state and run.state.type in _UNSTARTED:
            unstarted[route] = unstarted.get(route, 0) + 1

    order = {state.value.lower(): rank for rank, state in enumerate(_UNFINISHED)}
    jobs = [_job_view(run, reports, now) for run in runs.values()]
    jobs.sort(key=lambda j: (order.get(j.state, len(order)), -(j.age_s or 0), j.job_key))
    held_up, held_up_total = _held_up(config)
    return redact_model(
        StatusView(
            pauses=[pause_view(p, now, names) for p in held],
            routes=[RouteView(route=r, unstarted=n) for r, n in sorted(unstarted.items())],
            jobs=jobs,
            hosts=[_host_view(r, held, now) for r in sorted(reports, key=lambda r: r.host)],
            truncated=truncated,
            merger=_merger_lines(config, now),
            held_up=held_up,
            held_up_total=held_up_total,
        )
    )


def _held_up(config: TorcaConfig) -> tuple[list[HeldUpView] | None, int | None]:
    """The first :data:`HELD_UP_SHOWN` roots and their number, from one read of the tickets.

    ``torca status`` never writes or migrates the store, and a store it cannot read (another
    schema version, a locked or damaged file) only leaves this part out.
    """
    path = data_dir(config.bridge.data_dir) / DB_NAME
    if not path.is_file():  # no store yet, so no tickets
        return None, None
    try:
        store = Store(path, read_only=True)
        roots = hold_up(store.list_tickets(), store.wait_reasons()).roots()
    except (StoreError, sqlite3.Error) as error:
        _log.warning("status: cannot read the store: %s", redact(str(error)))
        return None, None
    if not roots:
        return None, None
    views = [
        HeldUpView(
            ticket=r.ticket.id,
            project=r.ticket.project,
            title=r.ticket.title,
            state=r.ticket.state.value,
            what=r.what,
            behind=r.behind,
        )
        for r in roots[:HELD_UP_SHOWN]
    ]
    return views, len(roots)


def _merger_lines(config: TorcaConfig, now: datetime) -> list[str] | None:
    """The status line of each merger lane; None (no store read) without the merger."""
    if not config.merger_projects():
        return None
    from torca.control import merger  # the merger's views import the reconcile steps

    store = Store.in_data_dir(config.bridge.data_dir)
    return [lane.line for lane in merger.status(config, store, now=now).lanes]


def budgets(
    config_path: str | os.PathLike[str] | None,
    *,
    clock: Callable[[], datetime] = _utc_now,
) -> BudgetsView:
    """Every ``[budget]`` and ``[projects.<p>.budget]`` cap with what it used, from the store.

    Writes nothing and does not ask Prefect.
    """
    config = load_config(config_path)
    events = Store.in_data_dir(config.bridge.data_dir).list_events()
    views: list[BudgetView] = []
    for used in budget_usages(config, events, clock()):
        limit = used.limit
        hit = reached(used) is not None
        views.append(
            BudgetView(
                scope=limit.scope,
                window=limit.window,
                jobs=used.jobs,
                max_jobs=limit.max_jobs,
                usd=used.usd,
                max_usd=limit.max_usd,
                window_start=used.window_start,
                window_end=used.window_end,
                reached=hit,
                resumes_at=resumes_at(used) if hit else None,
            )
        )
    return redact_model(BudgetsView(budgets=views))
