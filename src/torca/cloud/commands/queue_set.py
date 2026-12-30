"""``queue.set``: the same as ``torca queue set``."""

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
from torca.contracts.cloud.requests.queues import SetQueueArgs
from torca.control import queues as control


def _machines(args: SetQueueArgs) -> list[str] | str | None:
    if "machines" not in args.model_fields_set:
        return "keep"
    return None if args.machines == "any" else list(args.machines or ())


def _base(args: SetQueueArgs) -> str | None:
    if "base" not in args.model_fields_set:
        return "keep"
    return None if args.base == "none" else args.base


def _settings(found: object) -> dict[str, object]:
    """``old`` or ``new`` of the change as ``queue.set`` takes it: any machine is ``"any"``."""
    settings: dict[str, object] = dict(found) if isinstance(found, dict) else {}
    if "machines" in settings and settings["machines"] is None:
        settings["machines"] = "any"
    if "base" in settings and settings["base"] is None:
        settings["base"] = "none"
    return settings


class SetQueue(RequestHandler[SetQueueArgs]):
    NAME = SetQueueArgs.NAME
    SCOPE = SetQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = SetQueueArgs

    def run(self, ctx: RequestContext, args: SetQueueArgs, expect: Expect) -> dict[str, object]:
        with queue_refusals(), writable_store():
            view = control.set_queue(
                ctx.config_path,
                args.queue,
                priority=args.priority,
                weight=args.weight,
                max_running="keep" if args.keeps_max_running else args.max_running,
                default=bool(args.default),
                machines=_machines(args),
                base=_base(args),
                budget=args.budget,
                actor=ctx.request.created_by,
                guard=changed_guard(expect),
            )
        record(ctx, "cloud.queue_set", view.queue.id, view.changed)
        # Undo: ``queue.set`` with ``old`` (and ``default`` true on ``default_was``).
        return view_result(
            view,
            old=_settings(view.detail.get("old")),
            new=_settings(view.detail.get("new")),
        )
