"""``queue.restore``: the same as ``torca queue restore``."""

from __future__ import annotations

from collections.abc import Mapping

from torca.cloud.commands._common import writable_store
from torca.cloud.commands._queues import (
    QUEUE_SETTING,
    changed_guard,
    queue_refusals,
    record,
    view_result,
)
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.queues import RestoreQueueArgs
from torca.control import queues as control


class RestoreQueue(RequestHandler[RestoreQueueArgs]):
    NAME = RestoreQueueArgs.NAME
    SCOPE = RestoreQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = RestoreQueueArgs

    def run(
        self, ctx: RequestContext, args: RestoreQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.restore_queue(
                ctx.config_path,
                args.queue,
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
            )
        record(ctx, "cloud.queue_restored", view.queue.id, view.changed)
        # Undo: ``queue.delete``.
        return view_result(
            view,
            restored_projects=len(view.detail.get("projects", [])),
            restored_tickets=len(view.detail.get("tickets", [])),
        )
