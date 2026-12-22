"""``queue.delete``: the same as ``torca queue rm``."""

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
from torca.contracts.cloud.requests.queues import DeleteQueueArgs
from torca.control import queues as control
from torca.queues import RESTORE_KEEP


class DeleteQueue(RequestHandler[DeleteQueueArgs]):
    NAME = DeleteQueueArgs.NAME
    SCOPE = DeleteQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = DeleteQueueArgs

    def run(
        self, ctx: RequestContext, args: DeleteQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.delete_queue(
                ctx.config_path,
                args.queue,
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
            )
        record(ctx, "cloud.queue_deleted", view.queue.id, view.changed)
        detail = view.detail
        # Undo: ``queue.restore``, which also brings back what moved.
        return view_result(
            view,
            moved_projects=len(detail.get("projects", [])),
            moved_tickets=len(detail.get("tickets", [])),
            moved_to=detail.get("moved_to"),
            restore_until=None
            if view.queue.deleted_at is None
            else (view.queue.deleted_at + RESTORE_KEEP).isoformat(),
        )
