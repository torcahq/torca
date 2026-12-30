"""The ``report`` flow: the thin Prefect wrapper around :func:`torca.core.report.report_pass`.

It runs on the Bridge (served by ``torca bridge run``), with ``report:<job_key>`` as the
idempotency key of its run (SPEC §8.7). It is the only torca flow with flow retries: when the
tracker or the Prefect API is down the pass raises, and Prefect runs it again, :data:`RETRIES`
times, :data:`RETRY_DELAY_S` apart. (SPEC §9.1 asks for 5 retries from 30 s to 30 min; a Prefect 3
flow takes one fixed delay, so the five retries are spread evenly over those 30 minutes.) The pass
is idempotent, so a retry finishes what the failed attempt started.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from prefect import flow

from torca import prefect_io
from torca.config.load import load_config
from torca.contracts.jobresult import JobResult
from torca.core.report import ReportDeps, report_pass
from torca.store import Store
from torca.trackers.tickets import TicketsTracker, tracker_name

__all__ = ["RETRIES", "RETRY_DELAY_S", "bridge_deps", "report"]

RETRIES = 5
"""Flow retries of one report run (SPEC §9.1 "tracker unavailable")."""

RETRY_DELAY_S = 360
"""Seconds between two flow retries: five of them cover 30 minutes."""


def bridge_deps() -> ReportDeps:
    """The Bridge's real services: ``torca.toml``, ``torca.db``, torca tickets and Prefect."""
    config = load_config()
    store = Store.in_data_dir(config.bridge.data_dir)
    return ReportDeps(
        config=config,
        tracker=TicketsTracker(tracker_name(config), store=store, torca_config=config),
        store=store,
        prefect=prefect_io,
    )


deps_factory: Callable[[], ReportDeps] = bridge_deps
"""Builds the pass's services; tests replace it."""


@flow(
    name="report",
    retries=RETRIES,
    retry_delay_seconds=RETRY_DELAY_S,
    persist_result=False,
)
def report(result: dict[str, Any]) -> dict[str, Any]:
    """Write one finished job back to its ticket, the store and the notices."""
    return report_pass(JobResult.model_validate(result), deps_factory()).as_dict()
