"""``queue.set``: the same as ``torca queue set``."""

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
from torca.contracts.cloud.requests.queues import SetQueueArgs
from torca.control import queues as control


class SetQueue(RequestHandler[SetQueueArgs]):
    NAME = SetQueueArgs.NAME
    SCOPE = SetQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = SetQueueArgs

    def run(
        self, ctx: RequestContext, args: SetQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.set_queue(
                ctx.config_path,
                args.queue,
                priority=args.priority,
                weight=args.weight,
                max_running="keep" if args.keeps_max_running else args.max_running,
                default=bool(args.default),
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
            )
        record(ctx, "cloud.queue_set", view.queue.id, view.changed)
        # Undo: ``queue.set`` with ``old`` (and ``default`` true on ``default_was``).
        return view_result(view, old=view.detail.get("old", {}), new=view.detail.get("new", {}))
