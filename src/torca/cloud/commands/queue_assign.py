"""``queue.assign``: the same as ``torca queue assign``."""

from __future__ import annotations

from torca.cloud.commands._common import writable_store
from torca.cloud.commands._queues import (
    QUEUE_SETTING,
    changed_guard,
    queue_refusals,
    record,
    view_result,
)
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.queues import AssignQueueArgs
from torca.control import queues as control


class AssignQueue(RequestHandler[AssignQueueArgs]):
    NAME = AssignQueueArgs.NAME
    SCOPE = AssignQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = AssignQueueArgs

    def run(self, ctx: RequestContext, args: AssignQueueArgs, expect: Expect) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.assign(
                ctx.config_path,
                args.queue,
                projects=args.projects,
                tickets=args.ticket_ids,
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
                undo=True,
            )
        record(ctx, "cloud.queue_assigned", view.queue.id, view.changed)
        # Undo: ``queue.assign`` of each project and ticket to its old queue. That may be the
        # catch-all: a project assigned to it has no queue of its own again.
        return view_result(
            view,
            old_projects=view.detail.get("old_projects", {}),
            old_tickets=view.detail.get("old_tickets", {}),
        )
