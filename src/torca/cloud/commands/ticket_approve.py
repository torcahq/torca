"""``ticket.approve``: make held tickets ready, like ``torca ticket approve``, each only if its
text is still the text whose digest the person saw."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands import _tickets
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.tickets import ApproveTicketsArgs
from torca.control import tickets as control


class ApproveTickets(RequestHandler[ApproveTicketsArgs]):
    NAME = ApproveTicketsArgs.NAME
    SCOPE = ApproveTicketsArgs.SCOPE
    SETTING = _tickets.SETTING
    EVENT = "cloud.tickets_approved"
    Args = ApproveTicketsArgs

    def run(
        self, ctx: RequestContext, args: ApproveTicketsArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        with _tickets.refusals():
            view = control.approve(
                ctx.config_path,
                [t.id for t in args.tickets],
                by=ctx.requested_by,
                digests={t.id: t.digest for t in args.tickets},
                request_id=ctx.request_id,
            )
        return _tickets.many(view.approved, view.unchanged, view.skipped, "approved", "approved")

    def event_data(self, args: ApproveTicketsArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {"ticket_ids": list(result["approved"])}
