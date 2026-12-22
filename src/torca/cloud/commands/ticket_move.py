"""``ticket.move``: like ``torca ticket move --top | --bottom | --before``, if the ticket is as it
was seen."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands import _tickets
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.tickets import MoveTicketArgs
from torca.control import tickets as control


class MoveTicket(RequestHandler[MoveTicketArgs]):
    NAME = MoveTicketArgs.NAME
    SCOPE = MoveTicketArgs.SCOPE
    SETTING = _tickets.SETTING
    EVENT = "cloud.ticket_moved"
    Args = MoveTicketArgs

    def run(
        self, ctx: RequestContext, args: MoveTicketArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        with _tickets.refusals():
            view = control.move(
                ctx.config_path,
                args.ticket_id,
                before=args.before,
                bottom=args.to == "bottom",
                by=ctx.requested_by,
                expect=_tickets.expect_of(expect),
                request_id=ctx.request_id,
            )
        return _tickets.line_change(view)

    def event_data(self, args: MoveTicketArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "ticket_id": args.ticket_id,
            "to": args.to,
            "before": result["before"],
            "old_before": result["old_before"],
        }
