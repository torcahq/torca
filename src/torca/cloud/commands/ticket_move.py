"""``ticket.move``: the same as ``torca ticket move --top | --bottom | --before``."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands._common import (
    TICKET_SETTING,
    expect_guard,
    line_result,
    ticket_refusals,
    writable_store,
)
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.tickets import MoveTicketArgs
from torca.control import tickets as control


class MoveTicket(RequestHandler[MoveTicketArgs]):
    NAME = MoveTicketArgs.NAME
    SCOPE = MoveTicketArgs.SCOPE
    SETTING = TICKET_SETTING
    Args = MoveTicketArgs

    def run(
        self, ctx: RequestContext, args: MoveTicketArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        request = ctx.request
        with ticket_refusals(), writable_store():
            view = control.move(
                ctx.config_path,
                args.ticket_id,
                before=args.before,
                bottom=args.to == "bottom",
                by=request.created_by,
                request_id=request.id,
                guard=expect_guard(expect),
            )
        ctx.record_event(
            "cloud.ticket_moved",
            {
                "ticket_id": view.id,
                "changed": view.changed,
                "before": view.before,
                "request_id": request.id,
                "requested_by": request.created_by,
            },
        )
        return line_result(view)
