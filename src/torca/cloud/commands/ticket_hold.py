"""``ticket.hold``: hold ready tickets again until they are approved, like ``torca ticket hold``."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands import _tickets
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.tickets import HoldTicketsArgs
from torca.control import tickets as control


class HoldTickets(RequestHandler[HoldTicketsArgs]):
    NAME = HoldTicketsArgs.NAME
    SCOPE = HoldTicketsArgs.SCOPE
    SETTING = _tickets.SETTING
    EVENT = "cloud.tickets_held"
    Args = HoldTicketsArgs

    def run(
        self, ctx: RequestContext, args: HoldTicketsArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        with _tickets.refusals():
            view = control.hold(
                ctx.config_path, args.ticket_ids, by=ctx.requested_by, request_id=ctx.request_id
            )
        return _tickets.many(view.held, view.unchanged, view.skipped, "held", "held")

    def event_data(self, args: HoldTicketsArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {"ticket_ids": list(result["held"])}
