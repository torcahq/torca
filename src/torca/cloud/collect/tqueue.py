"""Collector for ``tqueue``: the ticket queues, as ``torca queue list`` shows them.

A deleted queue is sent while it can be restored (:data:`torca.queues.RESTORE_KEEP`), then no
longer, so the connector sends it as removed. ``paused`` needs Prefect: when it cannot be read
the last records of the kind are kept (:class:`~torca.cloud.collect._common.SourceUnavailable`).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta

from torca import machine_store
from torca import queues as rules
from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import (
    SourceUnavailable,
    config_of,
    open_store,
    prefect_errors,
    prefect_for,
)
from torca.cloud.registry import Collector, Context
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.tqueue import TicketQueueData
from torca.contracts.hostreport import HostReport
from torca.control import ControlError, NotFound
from torca.control import queues as control
from torca.control.machines import FRESH_S
from torca.control.queues import QueueView
from torca.machines import matches


def _labels(config: TorcaConfig) -> dict[str, tuple[str, ...]]:
    try:
        return {h: v.labels for h, v in machine_store.host_labels(open_store(config)).items()}
    except Exception as error:
        raise SourceUnavailable(f"store: {error}") from error


def _machines(
    view: QueueView,
    reports: list[HostReport],
    labels: dict[str, tuple[str, ...]],
    now: datetime,
) -> tuple[list[str] | None, bool | None]:
    """The hosts with a fresh report that match a bound queue now, and whether one takes work."""
    if view.machines is None:
        return None, None
    fresh = timedelta(seconds=FRESH_S)
    hosts = [
        r
        for r in reports
        if abs(now - r.ts) <= fresh and matches(view.machines, r.host, labels.get(r.host, ()))
    ]
    return sorted(r.host for r in hosts), any(r.accepting and not r.draining for r in hosts)


def tqueue_data(
    view: QueueView,
    *,
    paused: bool = False,
    old_names: dict[str, datetime] | None = None,
    machine_hosts: list[str] | None = None,
    machines_ok: bool | None = None,
) -> TicketQueueData:
    return TicketQueueData(
        id=view.id,
        name=view.name,
        priority=view.priority,
        weight=view.weight,
        share_pct=view.share_pct,
        max_running=view.max_running,
        route=view.route,
        default=view.default,
        paused=paused,
        projects=view.projects,
        running=view.running,
        ready=view.ready,
        held=view.held,
        in_review=view.in_review,
        blocked=view.blocked,
        stuck=view.stuck,
        needs_attention=view.needs_attention,
        changed_at=view.changed_at,
        changed_by=view.changed_by,
        deleted_at=view.deleted_at,
        closed_at=view.closed_at,
        origin=view.origin,
        old_names=old_names or {},
        machines=view.machines,
        base=view.base,
        machine_hosts=machine_hosts or [],
        machines_ok=machines_ok,
        budget_day_usd=view.budget_day_usd,
        budget_day_jobs=view.budget_day_jobs,
        budget_month_usd=view.budget_month_usd,
        budget_month_jobs=view.budget_month_jobs,
        used_day_usd=view.used_day_usd,
        used_day_jobs=view.used_day_jobs,
        used_month_usd=view.used_month_usd,
        used_month_jobs=view.used_month_jobs,
        budget_resumes_at=view.budget_resumes_at,
        tags=view.tags,
    )


class TicketQueueCollector(Collector):
    KIND = "tqueue"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        try:
            views, names = control.read_queues(config, open_store(config))
        except NotFound:
            return []  # no queue yet: the Bridge has not started since queues came
        except ControlError as error:
            raise SourceUnavailable(f"store: {error}") from error
        prefect = prefect_for(config)
        with prefect_errors():
            held = prefect.read_pauses().pauses
        now = ctx.now()
        paused = {
            p.scope.value
            for p in held
            if p.scope.kind == "queue" and p.scope.value is not None and p.active_at(now)
        }
        with prefect_errors():
            reports = (
                list(prefect.read_host_reports().values())
                if any(v.machines is not None for v in views)
                else []
            )
        labels = _labels(config)
        out: list[KindData] = []
        for v in views:
            if not (v.deleted_at is None or v.deleted_at > now - rules.RESTORE_KEEP):
                continue
            hosts, ok = _machines(v, reports, labels, now)
            data = tqueue_data(
                v,
                paused=v.id in paused,
                old_names=names.get(v.id),
                machine_hosts=hosts,
                machines_ok=ok,
            )
            out.append(restrict(data, ctx.shared))
        return out
