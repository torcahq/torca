"""``ticket.set_priority``: the same as ``torca ticket set --priority``."""

from __future__ import annotations

from typing import Any

from torca.cloud.commands._common import (
    TICKET_SETTING,
    expect_guard,
    line_result,
    ticket_refusals,
    writable_store,
)
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.tickets import SetPriorityArgs
from torca.control import tickets as control


class SetPriority(RequestHandler[SetPriorityArgs]):
    NAME = SetPriorityArgs.NAME
    SCOPE = SetPriorityArgs.SCOPE
    SETTING = TICKET_SETTING
    Args = SetPriorityArgs

    def run(self, ctx: RequestContext, args: SetPriorityArgs, expect: Expect) -> dict[str, Any]:
        request = ctx.request
        with ticket_refusals(), writable_store():
            if args.follow_tracker:
                view = control.follow_tracker(
                    ctx.config_path,
                    args.ticket_id,
                    by=request.created_by,
                    request_id=request.id,
                    guard=expect_guard(expect),
                )
            else:
                view = control.set_priority(
                    ctx.config_path,
                    args.ticket_id,
                    str(args.priority),
                    by=request.created_by,
                    request_id=request.id,
                    guard=expect_guard(expect),
                )
        ctx.record_event(
            "cloud.ticket_priority_set",
            {
                "ticket_id": view.id,
                "changed": view.changed,
                "request_id": request.id,
                "requested_by": request.created_by,
            },
        )
        return line_result(view)
