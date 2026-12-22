"""Collector for ``tqueue``: the ticket queues, as ``torca queue list`` shows them.

A deleted queue is sent while it can be restored (:data:`torca.queues.RESTORE_KEEP`), then no
longer, so the connector sends it as removed. ``paused`` needs Prefect: when it cannot be read
the last records of the kind are kept (:class:`~torca.cloud.collect._common.SourceUnavailable`).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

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
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.tqueue import TicketQueueData
from torca.control import ControlError, NotFound
from torca.control import queues as control
from torca.control.queues import QueueView


def tqueue_data(
    view: QueueView, *, paused: bool = False, old_names: dict[str, datetime] | None = None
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
        changed_at=view.changed_at,
        changed_by=view.changed_by,
        deleted_at=view.deleted_at,
        old_names=old_names or {},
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
        return [
            restrict(tqueue_data(v, paused=v.id in paused, old_names=names.get(v.id)), ctx.shared)
            for v in views
            if v.deleted_at is None or v.deleted_at > now - rules.RESTORE_KEEP
        ]
