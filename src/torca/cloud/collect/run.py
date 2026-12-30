"""Collector for ``run``: unfinished runs from ``torca status``, finished ones from ``events``.

Unfinished runs need Prefect (:class:`SourceUnavailable` without it); finished ones are the
``job.finished`` events of the store, newest :data:`MAX_FINISHED` of them. A run of another
installation is not sent.

The collector lives as long as the connector and reads only the events after the last one it saw
(:class:`EventTail`); it keeps the newest :data:`MAX_FINISHED` ``job.finished`` events and the flow
run ids of their jobs, and those of at most :data:`MAX_PENDING` jobs submitted and not finished.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Iterable
from datetime import datetime

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store, prefect_errors, prefect_for
from torca.cloud.collect._event_tail import EventTail
from torca.cloud.registry import Collector, Context
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.run import RunData
from torca.control import status
from torca.core.intake import EVENT_SUBMITTED
from torca.core.report import FINISHED_EVENT, parse_job_key
from torca.paths import data_dir, installation_id
from torca.prefect_io import StateType
from torca.store import Event

MAX_FINISHED = 1000
"""Most finished runs sent; older ones are no longer listed."""

MAX_PENDING = 10 * MAX_FINISHED
"""Most flow run ids kept of jobs submitted and not yet finished; the oldest are dropped first."""


def _own(config: TorcaConfig) -> str:
    return config.bridge.installation or installation_id(data_dir(config.bridge.data_dir))


def _parsed(job_key: str) -> tuple[str, int | None]:
    try:
        key = parse_job_key(job_key)
    except ValueError:
        return "", None
    return key.installation, key.run


def _ticket_id(raw: str | None) -> int | None:
    """The tag holds ``<tracker>/<id>``; only a number is a ticket id."""
    tail = (raw or "").rpartition("/")[2]
    return int(tail) if tail.isascii() and tail.isdigit() and int(tail) > 0 else None


class _Seen:
    """What :class:`RunCollector` keeps from the events: no more than :data:`MAX_FINISHED` needs."""

    def __init__(self) -> None:
        self.finished: deque[Event] = deque()
        """The newest ``job.finished`` events, oldest first."""
        self.in_finished: Counter[str] = Counter()
        """How many of :attr:`finished` each job has."""
        self.run_ids: dict[str, str] = {}
        """The last flow run id of each job in :attr:`finished`."""
        self.pending: dict[str, str] = {}
        """The last flow run id of jobs submitted and not in :attr:`finished`, oldest first."""

    def take(self, event: Event) -> None:
        job = event.job_key
        if job is None:
            return
        if event.type == EVENT_SUBMITTED and event.data.get("flow_run_id"):
            run_id = str(event.data["flow_run_id"])
            if job in self.in_finished:
                self.run_ids[job] = run_id
            else:
                self.pending.pop(job, None)
                self.pending[job] = run_id
                while len(self.pending) > MAX_PENDING:
                    del self.pending[next(iter(self.pending))]
        elif event.type == FINISHED_EVENT:
            self.finished.append(event)
            self.in_finished[job] += 1
            if job in self.pending:
                self.run_ids[job] = self.pending.pop(job)
            while len(self.finished) > MAX_FINISHED:
                old = str(self.finished.popleft().job_key)
                self.in_finished[old] -= 1
                if not self.in_finished[old]:
                    del self.in_finished[old]
                    self.run_ids.pop(old, None)


class RunCollector(Collector):
    KIND = "run"

    def __init__(self) -> None:
        self._seen = _Seen()
        self._tail = EventTail()

    def _reset(self) -> None:
        self._seen = _Seen()

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        store = open_store(config)
        own = _own(config)
        with prefect_errors():
            view = status.status(ctx.config_path, clock=ctx.now)
            started = _prefect_starts(config)

        self._tail.read(store, ctx.epoch, take=lambda e: self._seen.take(e), reset=self._reset)
        out: dict[str, RunData] = {}
        submitted = self._seen.run_ids
        for event in self._seen.finished:
            installation, number = _parsed(str(event.job_key))
            if installation != own:
                continue
            d = event.data
            run_id = submitted.get(str(event.job_key))
            out[str(event.job_key)] = RunData(
                job_key=str(event.job_key),
                run_id=run_id,
                ticket_id=event.ticket_id,
                repo=str(d["project"]) if d.get("project") else None,
                run_number=number,
                state="finished",
                host=d.get("host"),
                runner=d.get("runner"),
                started_at=_moment(d.get("started_at")) or started.get(run_id or ""),
                ended_at=event.ts,
                outcome=d.get("outcome"),
                cost_usd=d.get("cost_usd"),
                verify=_verify(d),
            )
        for job in view.jobs:
            installation, number = _parsed(job.job_key)
            if installation != own or job.job_key in out:
                continue
            out[job.job_key] = RunData(
                job_key=job.job_key,
                run_id=job.run_id,
                ticket_id=_ticket_id(job.ticket),
                repo=job.project or None,
                run_number=number,
                state=job.state,
                phase=job.phase,
                host=job.host,
                runner=job.runner,
                route=job.route,
                started_at=job.started_at,
            )
        return [restrict(run, ctx.shared) for _, run in sorted(out.items())]


def _verify(data: dict[str, object]) -> str | None:
    if not data.get("verify_ran"):
        return "skipped" if "verify_ran" in data else None
    return "passed" if data.get("verify_passed") else "failed"


def _moment(raw: object) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return moment if moment.tzinfo is not None else None


def _prefect_starts(config: TorcaConfig) -> dict[str, datetime]:
    """Real start times of the newest ended flow runs, by flow run id.

    Fills runs whose ``job.finished`` event predates ``started_at`` there; the server holds no
    more than one page of them, so older runs stay without a start time.
    """
    found = prefect_for(config).find_runs(
        ["torca"],
        [StateType.COMPLETED, StateType.FAILED, StateType.CRASHED, StateType.CANCELLED],
        limit=status.RUNS_PER_STATE,
        newest_first=True,
    )
    return {run.id: run.start_time for run in found if run.start_time is not None}
