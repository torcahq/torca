"""Collector for ``run``: unfinished runs from ``torca status``, finished ones from ``events``.

Unfinished runs need Prefect (:class:`SourceUnavailable` without it); finished ones are the
``job.finished`` events of the store, newest :data:`MAX_FINISHED` of them. A run of another
installation is not sent.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store, prefect_errors, prefect_for
from torca.cloud.registry import Collector, Context
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.run import RunData
from torca.control import status
from torca.core.intake import EVENT_SUBMITTED
from torca.core.report import FINISHED_EVENT, parse_job_key
from torca.paths import data_dir, installation_id
from torca.prefect_io import StateType

MAX_FINISHED = 1000
"""Most finished runs sent; older ones are no longer listed."""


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


class RunCollector(Collector):
    KIND = "run"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        store = open_store(config)
        own = _own(config)
        with prefect_errors():
            view = status.status(ctx.config_path, clock=ctx.now)
            started = _prefect_starts(config)

        out: dict[str, RunData] = {}
        submitted: dict[str, str] = {}
        finished = []
        for event in store.list_events():
            if event.job_key is None:
                continue
            if event.type == EVENT_SUBMITTED and event.data.get("flow_run_id"):
                submitted[event.job_key] = str(event.data["flow_run_id"])
            elif event.type == FINISHED_EVENT:
                finished.append(event)
        for event in finished[-MAX_FINISHED:]:
            installation, number = _parsed(str(event.job_key))
            if installation != own:
                continue
            d = event.data
            run_id = submitted.get(str(event.job_key))
            out[str(event.job_key)] = RunData(
                job_key=str(event.job_key),
                run_id=run_id,
                ticket_id=event.ticket_id,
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
