"""``queue.add``: the same as ``torca queue add`` and ``assign`` of its projects, in one go."""

from __future__ import annotations

from torca.cloud.commands._common import writable_store
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals, record, view_result
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.queues import AddQueueArgs
from torca.control import queues as control


class AddQueue(RequestHandler[AddQueueArgs]):
    NAME = AddQueueArgs.NAME
    SCOPE = AddQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = AddQueueArgs

    def run(self, ctx: RequestContext, args: AddQueueArgs, expect: Expect) -> dict[str, object]:
        # ``args.name`` may come from an older web app: accepted, not used (torca draws the name).
        with queue_refusals(), writable_store():
            view = control.add_queue(
                ctx.config_path,
                priority=args.priority,
                weight=args.weight,
                max_running=args.max_running,
                projects=args.projects,
                machines=None if args.machines == "any" else list(args.machines),
                base=None if args.base in (None, "none") else args.base,
                actor=ctx.request.created_by,
            )
        record(ctx, "cloud.queue_added", view.queue.id)
        # Undo: put each project back in its old queue, then delete the queue.
        return view_result(
            view,
            projects=view.detail.get("projects", []),
            old_projects=view.detail.get("old_projects", {}),
        )
