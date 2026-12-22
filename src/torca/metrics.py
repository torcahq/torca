"""Metrics of one installation as Prometheus text (format 0.0.4; SPEC §11.6, ``docs/metrics.md``).

:func:`collect` reads the store and the Prefect API and writes nothing; :func:`render` turns the
result into the exposition text. torca opens no port for it: ``torca metrics`` prints the text.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, Protocol

from torca import __version__, paths
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.pauses import PausesEnvelope
from torca.core.intake import HOST_REPORT_INTERVAL_S, budget_limits, budget_usages
from torca.core.report import FINISHED_EVENT
from torca.hoststate import STATES, host_state
from torca.model import _PAUSE_KINDS
from torca.plan import FRESH_INTERVALS
from torca.prefect_io import PrefectError, RunInfo, StateType
from torca.redact import redact
from torca.store import Store

__all__ = ["RUNS_PER_STATE", "Metric", "MetricsPort", "Sample", "collect", "render"]

RUNS_PER_STATE = 200
"""Most runs read per state: the largest page a Prefect server returns."""

_UNFINISHED = (
    StateType.SCHEDULED,
    StateType.PENDING,
    StateType.RUNNING,
    StateType.PAUSED,
    StateType.CANCELLING,
)
_SCOPE_KINDS = _PAUSE_KINDS


class MetricsPort(Protocol):
    """What :func:`collect` reads from :mod:`torca.prefect_io` (the module, or its double)."""

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
    ) -> list[RunInfo]: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


@dataclass(frozen=True)
class Sample:
    """One series of a metric: its labels as ``(name, value)`` pairs, and the value."""

    labels: tuple[tuple[str, str], ...]
    value: float


@dataclass(frozen=True)
class Metric:
    """One metric family. ``name`` is the full name, including ``torca_``."""

    name: str
    help: str
    type: Literal["gauge", "counter"]
    samples: tuple[Sample, ...]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _metric(
    name: str,
    help: str,
    labels: Sequence[str],
    values: Mapping[tuple[str, ...], float],
    type: Literal["gauge", "counter"] = "gauge",
) -> Metric:
    """``values`` maps label values (in the order of ``labels``) to the sample value."""
    samples = tuple(
        Sample(tuple(zip(labels, (redact(v) for v in key), strict=True)), value)
        for key, value in sorted(values.items())
    )
    return Metric(f"torca_{name}", help, type, samples)


def _tag(run: RunInfo, name: str) -> str | None:
    prefix = f"torca-{name}:"
    return next((t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)), None)


def _store_metrics(store: Store, now: datetime) -> list[Metric]:
    tickets: Counter[tuple[str, ...]] = Counter(
        (t.state.value, t.project) for t in store.list_tickets()
    )
    finished: Counter[tuple[str, ...]] = Counter()
    cost: dict[tuple[str, ...], float] = {}
    for event in store.list_events():
        if event.type != FINISHED_EVENT:
            continue
        project = str(event.data.get("project") or "")
        finished[project, str(event.data.get("outcome") or "")] += 1
        cost[(project,)] = cost.get((project,), 0.0) + float(event.data.get("cost_usd") or 0)
    # A window that has reset since it was last seen no longer has the stored usage.
    quota: dict[tuple[str, ...], float] = {
        (w.account, w.window): w.utilization
        for w in store.list_quota_windows()
        if w.resets_at is None or w.resets_at > now
    }
    return [
        _metric("tickets", "Tickets in the store.", ("state", "project"), tickets),
        _metric(
            "quota_utilization",
            "Last seen use of a quota window of a runner account (1 is all of it).",
            ("account", "window"),
            quota,
        ),
        _metric(
            "jobs_finished_total",
            "Finished job runs.",
            ("project", "outcome"),
            finished,
            "counter",
        ),
        _metric(
            "cost_usd_total",
            "Cost of finished job runs in US dollars.",
            ("project",),
            cost,
            "counter",
        ),
    ]


def _budget_metric(cfg: TorcaConfig, store: Store, now: datetime) -> Metric:
    """What each configured budget used in the window holding ``now`` (``docs/budgets.md``)."""
    used: dict[tuple[str, ...], float] = {}
    for u in budget_usages(cfg, store.list_events(), now):
        used[(u.limit.scope, u.limit.window, "jobs")] = u.jobs
        used[(u.limit.scope, u.limit.window, "usd")] = u.usd
    return _metric(
        "budget_used",
        "Jobs or US dollars a budget used in its current window.",
        ("scope", "window", "unit"),
        used,
    )


def _merger_metrics(cfg: TorcaConfig, store: Store, now: datetime) -> list[Metric]:
    """The merger's numbers per lane (``docs/merger.md``); none without the merger."""
    from torca import merger_stats, merger_store  # here: only with the merger on
    from torca.merger_model import EntryState, LaneState, RunState

    entries: dict[tuple[str, ...], float] = {}
    oldest: dict[tuple[str, ...], float] = {}
    lane_state: dict[tuple[str, ...], float] = {}
    red: dict[tuple[str, ...], float] = {}
    run_count: Counter[tuple[str, ...]] = Counter()
    merges: dict[tuple[str, ...], float] = {}
    remaining: dict[tuple[str, ...], float] = {}
    lanes = {lane.project: lane for lane in merger_store.lanes(store)}
    names = sorted(set(cfg.merger_projects()) | (set(lanes) & set(cfg.projects)))
    finished = set(RunState) - {RunState.QUEUED, RunState.RUNNING}
    for name in names:
        lane = lanes.get(name)
        rows = merger_store.entries(store, name)
        for state in EntryState:
            entries[name, state.value] = sum(e.state is state for e in rows)
        ready = [e.ready_at for e in rows if e.state is EntryState.READY and e.ready_at]
        oldest[(name,)] = max(((now - min(ready)).total_seconds(), 0.0)) if ready else 0.0
        for lane_kind in LaneState:
            lane_state[name, lane_kind.value] = float(lane is not None and lane.state is lane_kind)
        changes = merger_stats.lane_changes(store, name)
        red[(name,)] = merger_stats.red_seconds(merger_stats.red_periods(changes, now))
        for run in merger_store.runs(store, name, sorted(finished)):
            run_count[name, run.kind.value, run.state.value] += 1
        merges[(name,)] = sum(e.merged_at is not None for e in rows)
        if lane is not None and lane.api_remaining is not None:
            remaining[(name,)] = lane.api_remaining
    return [
        _metric("merger_entries", "Pull requests of a merger lane.", ("project", "state"), entries),
        _metric(
            "merger_oldest_ready_seconds",
            "Age of the oldest ready pull request (0: none).",
            ("project",),
            oldest,
        ),
        _metric(
            "merger_lane_state", "1 for the state of a lane.", ("project", "state"), lane_state
        ),
        _metric(
            "merger_red_seconds_total",
            "Seconds the base branch was red.",
            ("project",),
            red,
            "counter",
        ),
        _metric(
            "merger_runs_total",
            "Finished test runs of the merger.",
            ("project", "kind", "result"),
            run_count,
            "counter",
        ),
        _metric("merger_merges_total", "Pull requests merged.", ("project",), merges, "counter"),
        _metric(
            "merger_api_remaining",
            "GitHub calls left in the window, as last seen.",
            ("project",),
            remaining,
        ),
    ]


def _prefect_metrics(prefect: MetricsPort, now: datetime) -> list[Metric]:
    runs: dict[str, RunInfo] = {}
    # One read per state, so that many scheduled runs cannot hide the running ones. A run that
    # changes state between two reads is counted once, with the later state.
    for state in _UNFINISHED:
        found = prefect.find_runs(["torca"], [state], limit=RUNS_PER_STATE)
        # Only job runs carry a job key; intake and report runs do not.
        runs.update({run.id: run for run in found if _tag(run, "key")})
    unfinished: Counter[tuple[str, ...]] = Counter(
        (_tag(run, "route") or "", run.state.type.value.lower() if run.state else "unknown")
        for run in runs.values()
    )

    held = prefect.read_pauses().pauses
    hosts: dict[tuple[str, ...], float] = {("fresh",): 0, ("stale",): 0}
    free_slots: dict[tuple[str, ...], float] = {}
    slots: dict[tuple[str, ...], float] = {}
    cpu: dict[tuple[str, ...], float] = {}
    mem: dict[tuple[str, ...], float] = {}
    busy: dict[tuple[str, ...], float] = {}
    states: dict[tuple[str, ...], float] = {}
    for report in prefect.read_host_reports().values():
        if (now - report.ts).total_seconds() > FRESH_INTERVALS * HOST_REPORT_INTERVAL_S:
            hosts[("stale",)] += 1
            continue
        hosts[("fresh",)] += 1
        name = report.host
        takes_jobs = report.accepting and not report.draining
        free = max(0, report.slots.limit - report.slots.used) if takes_jobs else 0
        free_slots[(name,)] = free
        slots[(name, "used")] = report.slots.used
        slots[(name, "effective")] = report.slots.limit
        if report.slots.max is not None:
            slots[(name, "max")] = report.slots.max
        if report.cpu_pct is not None:
            cpu[(name,)] = report.cpu_pct
        if report.mem_pct is not None:
            mem[(name,)] = report.mem_pct
        if report.busy is not None:
            busy[(name,)] = int(report.busy)
        verdict = host_state(report, held, now=now).state
        for one in STATES:
            states[(name, one)] = int(one == verdict)

    pauses: dict[tuple[str, ...], float] = {(kind,): 0 for kind in _SCOPE_KINDS}
    for pause in held:
        if pause.active_at(now):
            pauses[(pause.scope.kind,)] += 1

    return [
        _metric("runs_unfinished", "Job runs not finished.", ("route", "state"), unfinished),
        _metric("hosts", "Worker hosts by the age of their last report.", ("state",), hosts),
        _metric(
            "host_free_slots",
            "Free job slots of a host; 0 if it takes no new jobs.",
            ("host",),
            free_slots,
        ),
        _metric(
            "host_slots",
            "Job slots of a host: used, effective (what fits now) and max (the limit).",
            ("host", "kind"),
            slots,
        ),
        _metric("host_cpu_percent", "CPU use of the whole host.", ("host",), cpu),
        _metric("host_memory_percent", "Memory use of the whole host.", ("host",), mem),
        _metric(
            "host_busy", "1 if the host is busy and takes no new job, else 0.", ("host",), busy
        ),
        _metric(
            "host_state",
            "1 for the state a host is in: free, full, busy, paused, draining or broken.",
            ("host", "state"),
            states,
        ),
        _metric("pauses_active", "Pauses in force.", ("scope_kind",), pauses),
    ]


def collect(
    cfg: TorcaConfig,
    store: Store,
    prefect: MetricsPort,
    *,
    clock: Callable[[], datetime] = _utc_now,
) -> list[Metric]:
    """Every metric of the installation.

    If the Prefect API cannot be read, ``torca_up{component="prefect"}`` is 0 and the metrics that
    come from it are left out; those from the store are still there.
    """
    now = clock()
    installation = cfg.bridge.installation or paths.installation_id(
        paths.data_dir(cfg.bridge.data_dir)
    )
    try:
        from_prefect = _prefect_metrics(prefect, now)
        up = 1
    except PrefectError:
        from_prefect = []
        up = 0
    return [
        _metric(
            "info",
            "Version and installation id of torca; always 1.",
            ("version", "installation"),
            {(__version__, installation): 1},
        ),
        _metric("up", "1 if the component answered.", ("component",), {("prefect",): up}),
        *_store_metrics(store, now),
        *([_budget_metric(cfg, store, now)] if budget_limits(cfg) else []),
        *(_merger_metrics(cfg, store, now) if cfg.merger_projects() else []),
        *from_prefect,
    ]


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label(value: str) -> str:
    return _escape_help(value).replace('"', '\\"')


def render(metrics: Iterable[Metric]) -> str:
    """``metrics`` in the Prometheus text format 0.0.4, ending with a newline."""
    lines: list[str] = []
    for metric in metrics:
        lines.append(f"# HELP {metric.name} {_escape_help(metric.help)}")
        lines.append(f"# TYPE {metric.name} {metric.type}")
        for sample in metric.samples:
            labels = ",".join(f'{k}="{_escape_label(v)}"' for k, v in sample.labels)
            series = f"{metric.name}{{{labels}}}" if labels else metric.name
            lines.append(f"{series} {sample.value}")
    return "".join(f"{line}\n" for line in lines)
