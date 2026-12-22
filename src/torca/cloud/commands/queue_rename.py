"""``queue.rename``: the same as ``torca queue rename``."""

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
from torca.contracts.cloud.requests.queues import RenameQueueArgs
from torca.control import queues as control


class RenameQueue(RequestHandler[RenameQueueArgs]):
    NAME = RenameQueueArgs.NAME
    SCOPE = RenameQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = RenameQueueArgs

    def run(
        self, ctx: RequestContext, args: RenameQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.rename_queue(
                ctx.config_path,
                args.queue,
                args.name,
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
            )
        record(ctx, "cloud.queue_renamed", view.queue.id, view.changed)
        # Undo: ``queue.rename`` back to ``old_name`` (the old name stays this queue's).
        return view_result(view, old_name=view.detail.get("old_name", view.queue.name))
