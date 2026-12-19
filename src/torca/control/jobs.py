"""``torca jobs``: the job runs behind the tickets: list, show, cancel and logs.

Runs are read from Prefect; the results come from the ``job.finished`` event in the Bridge store
and from the report run, so these functions run on the Bridge.
"""

from __future__ import annotations

import contextlib
import logging
import sqlite3
import time
import uuid
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Protocol

from torca import prefect_io
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.control import NotFound, ViewModel, tickets
from torca.core.report import FINISHED_EVENT, parse_job_key
from torca.host.workspace import job_dir_name
from torca.logcursor import LogCursor
from torca.model import ItemState
from torca.paths import data_dir, installation_id
from torca.prefect_io import LogLine, RunInfo, StateType
from torca.redact import redact, redact_model
from torca.store import Store, StoreError
from torca.trackers.tickets import tracker_name

RUNS_PER_PROJECT = 200
"""Most runs listed per project: the largest page a Prefect server returns."""


class JobError(Exception):
    """A jobs command that failed (exit 1)."""


class JobsPort(Protocol):
    """What ``jobs`` reads from :mod:`torca.prefect_io` (the module, or its double)."""

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
        newest_first: bool = ...,
    ) -> list[RunInfo]: ...

    def get_run(self, run_id: str) -> RunInfo: ...

    def get_run_history(self, run_id: str) -> list[prefect_io.StateInfo]: ...

    def read_run_logs(self, run_id: str) -> list[LogLine]: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


class JobView(ViewModel):
    """One job run. ``duration_s`` runs until now while the run is not finished."""

    run_id: str
    job_key: str
    ticket: str | None
    project: str | None
    runner: str | None
    route: str | None
    host: str | None
    state: str
    started: datetime | None
    duration_s: int | None
    run_url: str


class JobListView(ViewModel):
    jobs: list[JobView]
    truncated: bool
    """True when a project had more runs than one read returns: only its newest are listed."""


class JobDetailView(JobView):
    """``jobs show``. The result fields are ``None`` until the run has been reported."""

    outcome: str | None
    detail: str | None
    cost_usd: float | None
    branch: str | None


class LogView(ViewModel):
    timestamp: datetime
    level: str
    message: str


class JobLogsView(ViewModel):
    job_key: str
    run_id: str
    host: str | None
    host_log_path: str | None
    """The job's ``logs`` folder on its host."""
    lines: list[LogView]


class JobCancelView(ViewModel):
    job_key: str
    ticket_id: int
    state: ItemState
    cancelled_runs: list[str]


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except prefect_io.PrefectUnavailable:
        raise  # exit 3
    except (prefect_io.PrefectError, StoreError, sqlite3.Error, OSError) as error:
        raise JobError(str(error)) from error


def _connect(config: TorcaConfig) -> JobsPort:
    port: JobsPort = tickets.connect(config)  # type: ignore[assignment]  # the whole module
    return port


def _tag(run: RunInfo, prefix: str) -> str | None:
    return next((t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)), None)


def _own_prefix(config: TorcaConfig) -> str:
    """What the job keys of this installation start with."""
    installation = config.bridge.installation or installation_id(data_dir(config.bridge.data_dir))
    return f"torca:{installation}:"


def _is_own_job(run: RunInfo, own: str) -> bool:
    key = _tag(run, prefect_io.KEY_TAG_PREFIX)
    return key is not None and key.startswith(own)


def _find(config: TorcaConfig, port: JobsPort, job_key: str) -> RunInfo:
    if job_key.startswith(_own_prefix(config)):
        found = port.find_runs([prefect_io.key_tag(job_key)])
        if found:
            return found[-1]
    raise NotFound(f"no job {job_key}")


def _view(config: TorcaConfig, port: JobsPort, run: RunInfo, now: datetime) -> JobView:
    state = run.state
    started = ended = None
    if run.run_count:  # a run that never ran has no start time
        history = port.get_run_history(run.id)
        started = next((s.timestamp for s in history if s.type is StateType.RUNNING), None)
    if started is not None:
        final = state is not None and state.type.is_final
        ended = state.timestamp if final and state is not None else now
    duration = None
    if started is not None and ended is not None:
        duration = max(0, int((ended - started).total_seconds()))
    return JobView(
        run_id=run.id,
        job_key=_tag(run, prefect_io.KEY_TAG_PREFIX) or "",
        ticket=_tag(run, "torca-ticket:"),
        project=_tag(run, "torca-project:"),
        runner=_tag(run, "torca-runner:"),
        route=_tag(run, "torca-route:"),
        host=_tag(run, prefect_io.HOST_TAG_PREFIX),
        state=state.type.value.lower() if state else "unknown",
        started=started,
        duration_s=duration,
        run_url=tickets._run_url(config.prefect, run.id),
    )


def _utc_now() -> datetime:
    return datetime.now(UTC)


def list_jobs(
    cfg: TorcaConfig,
    state: Collection[StateType] | None = None,
    since: datetime | None = None,
    project: str | None = None,
    *,
    clock: Callable[[], datetime] = _utc_now,
) -> JobListView:
    """The job runs of the configured projects (or of ``project``), newest first.

    ``since`` keeps the runs expected to start at or after it; without a time zone it is UTC.
    """
    if project is not None and project not in cfg.projects:
        raise NotFound(f'no project "{project}" in the configuration')
    if since is not None and since.tzinfo is None:
        since = since.replace(tzinfo=UTC)
    now = clock()
    with _errors():
        port = _connect(cfg)
        own = _own_prefix(cfg)
        found: list[RunInfo] = []
        truncated = False
        # By project tag: report runs do not carry it, so they cannot fill the page.
        for name in [project] if project is not None else sorted(cfg.projects):
            runs = port.find_runs(
                [f"torca-project:{name}"],
                state or None,
                limit=RUNS_PER_PROJECT,
                newest_first=True,
            )
            truncated = truncated or len(runs) >= RUNS_PER_PROJECT
            found += [r for r in runs if _is_own_job(r, own)]
        oldest = datetime.min.replace(tzinfo=UTC)
        if since is not None:
            found = [r for r in found if (r.expected_start_time or oldest) >= since]
        found.sort(key=lambda r: r.expected_start_time or oldest, reverse=True)
        jobs = [_view(cfg, port, run, now) for run in found]
    return redact_model(JobListView(jobs=jobs, truncated=truncated))


def _finished(cfg: TorcaConfig, job_key: str) -> Mapping[str, Any]:
    """The data of the ``job.finished`` event of ``job_key``; empty if there is none."""
    try:
        key = parse_job_key(job_key)
    except ValueError:
        return {}
    if key.tracker != tracker_name(cfg) or not (key.id.isascii() and key.id.isdigit()):
        return {}
    events = Store.in_data_dir(cfg.bridge.data_dir).list_events(int(key.id))
    return next(
        (e.data for e in events if e.type == FINISHED_EVENT and e.job_key == job_key),
        {},
    )


def _reported(port: JobsPort, job_key: str) -> Mapping[str, Any]:
    """The ``JobResult`` the report run of ``job_key`` was given; empty if there is none."""
    for run in port.find_runs([prefect_io.report_tag(job_key)]):
        result = run.parameters.get("result")
        if isinstance(result, Mapping):
            return result
    return {}


def show(
    cfg: TorcaConfig, job_key_or_run_id: str, *, clock: Callable[[], datetime] = _utc_now
) -> JobDetailView:
    """One job run with its result, found by job key or flow run id."""
    with _errors():
        port = _connect(cfg)
        try:
            run_id = str(uuid.UUID(job_key_or_run_id))
        except ValueError:
            run = _find(cfg, port, job_key_or_run_id)
        else:
            try:
                run = port.get_run(run_id)
            except prefect_io.RunNotFound:
                raise NotFound(f"no job {run_id}") from None
            if not _is_own_job(run, _own_prefix(cfg)):
                raise NotFound(f"no job {run_id}")
        view = _view(cfg, port, run, clock())
        event = _finished(cfg, view.job_key)
        result = _reported(port, view.job_key)
    usage = result.get("usage")
    cost = event.get("cost_usd", usage.get("cost_usd") if isinstance(usage, Mapping) else None)
    fields = view.model_dump()
    fields["host"] = view.host or event.get("host") or result.get("host") or None
    return redact_model(
        JobDetailView(
            **fields,
            # `decided` is what torca made of the reported outcome (for example a budget stop).
            outcome=event.get("decided") or result.get("outcome"),
            detail=result.get("detail") or None,
            cost_usd=cost,
            branch=event.get("branch") or result.get("branch"),
        )
    )


def _host_log(
    port: JobsPort, job_key: str, host: str | None, result: Mapping[str, Any]
) -> tuple[str | None, str | None]:
    """``(host, path)``: the reported log path, else the one the host's scratch folder implies."""
    host = host or result.get("host") or None
    reports = None
    if host is None:
        reports = port.read_host_reports()
        host = next(
            (n for n, r in reports.items() if any(j.job_key == job_key for j in r.running)),
            None,
        )
    path = result.get("log_path")
    if path or host is None:
        return host, path or None
    report = (reports if reports is not None else port.read_host_reports()).get(host)
    if report is None or report.scratch is None:
        return host, None
    return host, str(PurePosixPath(report.scratch.path, "jobs", job_dir_name(job_key), "logs"))


def logs(cfg: TorcaConfig, target: str) -> JobLogsView:
    """The Prefect logs of a job run and where its log files are on the host.

    ``target`` is a job key or a ticket number (its newest run), as in :func:`follow_logs`.
    """
    with _errors():
        port = _connect(cfg)
        run = _newest_run(cfg, port, target)
        job_key = _tag(run, prefect_io.KEY_TAG_PREFIX) or target
        lines = port.read_run_logs(run.id)
        host, path = _host_log(
            port,
            job_key,
            _tag(run, prefect_io.HOST_TAG_PREFIX),
            _reported(port, job_key),
        )
    return redact_model(
        JobLogsView(
            job_key=job_key,
            run_id=run.id,
            host=host,
            host_log_path=path,
            lines=[
                LogView(
                    timestamp=line.timestamp,
                    level=logging.getLevelName(line.level),
                    message=line.message,
                )
                for line in lines
            ],
        )
    )


def cancel(config_path: str | None, job_key: str, *, release: bool = False) -> JobCancelView:
    """Cancel the ticket of a job run, as ``torca ticket cancel`` does.

    With ``release`` the ticket is then re-queued, so it is ``ready`` again. Only the ticket's
    newest run can be cancelled: an older key would stop a run the caller did not name.
    """
    cfg = load_config(config_path)
    with _errors():
        _find(cfg, _connect(cfg), job_key)
        try:
            key = parse_job_key(job_key)
        except ValueError:
            raise NotFound(f"no job {job_key}") from None
        if key.tracker != tracker_name(cfg) or not (key.id.isascii() and key.id.isdigit()):
            raise JobError(f"job {job_key} does not belong to a torca ticket")
        ticket_id = int(key.id)
        ticket = Store.in_data_dir(cfg.bridge.data_dir).get_ticket(ticket_id)
    if ticket is None:
        raise NotFound(f"no ticket {ticket_id}")
    if ticket.runs != key.run:
        raise JobError(
            f"job {job_key} is not the newest run of ticket {ticket_id} (run {ticket.runs}); "
            f"use `torca ticket cancel {ticket_id}` to cancel the ticket"
        )
    cancelled = tickets.cancel(config_path, ticket_id)
    state = cancelled.state
    if release:
        state = tickets.requeue(config_path, ticket_id, reset=False).state
    return JobCancelView(
        job_key=job_key,
        ticket_id=ticket_id,
        state=state,
        cancelled_runs=cancelled.cancelled_runs,
    )


FOLLOW_POLL_S = 2.0
"""How often ``logs --follow`` asks Prefect for new lines."""
FOLLOW_GRACE_S = 2 * FOLLOW_POLL_S
"""How long ``logs --follow`` waits after the run is final before its last read: the run's last
records can still be in Prefect's log batch (sent every 2 s) when the final state is set."""


def _newest_run(cfg: TorcaConfig, port: JobsPort, target: str) -> RunInfo:
    """The run of a job key, or the newest run of a ticket (a number)."""
    if not target.isdecimal():
        return _find(cfg, port, target)
    found = [
        run
        for run in port.find_runs([f"torca-ticket:{tracker_name(cfg)}/{int(target)}"])
        if _is_own_job(run, _own_prefix(cfg))
    ]
    if not found:
        raise NotFound(f"no job run of ticket {target}")
    return found[-1]


def follow_logs(
    cfg: TorcaConfig,
    target: str,
    *,
    poll_s: float = FOLLOW_POLL_S,
    grace_s: float = FOLLOW_GRACE_S,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[LogView]:
    """The Prefect log lines of a run as they appear; ends once the run is final and read.

    After the final state is seen, it waits ``grace_s`` and reads once more, for the records that
    were still in flight.

    ``target`` is a job key or a ticket number (its newest run). Every line is redacted. Lines that
    Prefect sorts in front of lines already shown (a late batch) are shown when they arrive.
    """
    with _errors():
        port = _connect(cfg)
        run = _newest_run(cfg, port, target)
    cursor = LogCursor()
    final = False
    while True:
        with _errors():
            last = final  # the read after the grace period
            if not final:
                state = port.get_run(run.id).state
                final = state is not None and state.type.is_final  # read before the lines
            batch: list[LogLine] = []
            while True:
                lines, at_end = cursor.next_lines(port, run.id)
                batch += lines
                if at_end:
                    break
        for line in batch:
            yield LogView(
                timestamp=line.timestamp,
                level=logging.getLevelName(line.level),
                message=redact(line.message),
            )
        if last:
            return
        sleep(grace_s if final else poll_s)
