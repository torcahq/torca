"""``ticket.approve``: make held tickets ready; the same as ``torca ticket approve``.

An approval starts an agent on the ticket's text, so each ticket names the digest of the text the
person saw. It is compared with the digest of the text in the store inside the transaction that
makes the ticket ready; a ticket whose text changed is skipped, never approved.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.commands._common import (
    TICKET_SETTING,
    many_result,
    same_digest,
    ticket_refusals,
    writable_store,
)
from torca.cloud.registry import HandlerError, RequestContext, RequestHandler
from torca.config.load import load_config
from torca.contracts.cloud.messages import RefusalCode
from torca.contracts.cloud.requests.tickets import ApproveTicketsArgs
from torca.control import tickets as control
from torca.store import Ticket


class ApproveTickets(RequestHandler[ApproveTicketsArgs]):
    NAME = ApproveTicketsArgs.NAME
    SCOPE = ApproveTicketsArgs.SCOPE
    SETTING = TICKET_SETTING
    Args = ApproveTicketsArgs

    def run(
        self, ctx: RequestContext, args: ApproveTicketsArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        request = ctx.request
        seen = {t.id: t.digest for t in args.tickets}
        with ticket_refusals():
            key = digest_key(load_config(ctx.config_path))

            def guard(ticket: Ticket) -> None:
                if not same_digest(seen[ticket.id], digest(ticket, key)):
                    raise control.Stale(
                        "its text changed after it was shown; look at it again and approve "
                        "what it says now"
                    )

            with writable_store():
                view = control.approve(
                    ctx.config_path,
                    list(seen),
                    by=request.created_by,
                    request_id=request.id,
                    guard=guard,
                )
        result = many_result("approved", view.approved, view.unchanged, view.skipped)
        if not view.approved and not view.unchanged:
            raise HandlerError(RefusalCode.CHANGED, "no ticket was approved", result=result)
        ctx.record_event(
            "cloud.tickets_approved",
            {
                "ticket_ids": view.approved,
                "request_id": request.id,
                "requested_by": request.created_by,
            },
        )
        return result
