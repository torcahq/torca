"""``ticket.hold``: hold ready tickets again; the same as ``torca ticket hold``."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands._common import (
    TICKET_SETTING,
    many_result,
    ticket_refusals,
    writable_store,
)
from torca.cloud.registry import HandlerError, RequestContext, RequestHandler
from torca.contracts.cloud.messages import RefusalCode
from torca.contracts.cloud.requests.tickets import HoldTicketsArgs
from torca.control import tickets as control


class HoldTickets(RequestHandler[HoldTicketsArgs]):
    NAME = HoldTicketsArgs.NAME
    SCOPE = HoldTicketsArgs.SCOPE
    SETTING = TICKET_SETTING
    Args = HoldTicketsArgs

    def run(
        self, ctx: RequestContext, args: HoldTicketsArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        request = ctx.request
        with ticket_refusals(), writable_store():
            view = control.hold(
                ctx.config_path, args.ticket_ids, by=request.created_by, request_id=request.id
            )
        result = many_result("held", view.held, view.unchanged, view.skipped)
        if not view.held and not view.unchanged:
            raise HandlerError(RefusalCode.CHANGED, "no ticket was held", result=result)
        ctx.record_event(
            "cloud.tickets_held",
            {"ticket_ids": view.held, "request_id": request.id, "requested_by": request.created_by},
        )
        return result
