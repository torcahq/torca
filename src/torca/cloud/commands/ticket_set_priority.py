"""``ticket.set_priority``: ``torca ticket set --priority``, if the ticket is as it was seen."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands import _tickets
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.tickets import SetTicketPriorityArgs
from torca.control import tickets as control


class SetTicketPriority(RequestHandler[SetTicketPriorityArgs]):
    NAME = SetTicketPriorityArgs.NAME
    SCOPE = SetTicketPriorityArgs.SCOPE
    SETTING = _tickets.SETTING
    EVENT = "cloud.ticket_priority_set"
    Args = SetTicketPriorityArgs

    def run(
        self, ctx: RequestContext, args: SetTicketPriorityArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        with _tickets.refusals():
            view = control.set_priority(
                ctx.config_path,
                args.ticket_id,
                str(args.priority),
                by=ctx.requested_by,
                expect=_tickets.expect_of(expect),
                request_id=ctx.request_id,
            )
        return _tickets.line_change(view)

    def event_data(self, args: SetTicketPriorityArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "ticket_id": args.ticket_id,
            "old_priority": result["old_priority"],
            "priority": result["priority"],
        }
