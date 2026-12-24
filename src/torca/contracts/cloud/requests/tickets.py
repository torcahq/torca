"""Ticket requests: approve, hold, reprioritise and move tickets from the web app.

Each is the same as one ``torca ticket`` command and runs the same code on the Bridge. They need
``[cloud] ticket_actions = true`` and the ``tickets`` scope, granted and accepted. Ids are whole
numbers; nothing from a request is used as text in a query, a path or a shell.
"""

from __future__ import annotations

from typing import Annotated, ClassVar, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from torca.contracts.cloud.requests import RequestArgs

MAX_TICKETS = 50
"""Most tickets one ``ticket.approve`` or ``ticket.hold`` names."""

TicketId = Annotated[int, Field(strict=True, ge=1, lt=2**63, description="A ticket id.")]
Digest = Annotated[
    str,
    Field(
        pattern=r"^[0-9a-f]{64}$",
        description="The `digest` of the ticket's text as the person saw it (record `ticket`).",
    ),
]
PriorityNumber = Annotated[int, Field(strict=True, ge=0, le=100)]


class ApprovedTicket(BaseModel):
    """One ticket to approve and the digest of the text the person approved. Strict, like the
    arguments it is part of."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: TicketId
    digest: Digest


class ApproveTicketsArgs(RequestArgs):
    """``ticket.approve``: make held tickets ready, each only if its text still has ``digest``.

    The same as ``torca ticket approve``. An id may be named twice only with the same digest.
    """

    NAME: ClassVar[str] = "ticket.approve"
    SCOPE: ClassVar[str] = "tickets"

    tickets: list[ApprovedTicket] = Field(min_length=1, max_length=MAX_TICKETS)

    @model_validator(mode="after")
    def _one_digest_per_ticket(self) -> Self:
        seen: dict[int, str] = {}
        for ticket in self.tickets:
            if seen.setdefault(ticket.id, ticket.digest) != ticket.digest:
                raise ValueError(f"ticket {ticket.id} is named with two digests")
        return self


class HoldTicketsArgs(RequestArgs):
    """``ticket.hold``: hold ready tickets again; the same as ``torca ticket hold``."""

    NAME: ClassVar[str] = "ticket.hold"
    SCOPE: ClassVar[str] = "tickets"

    ticket_ids: list[TicketId] = Field(min_length=1, max_length=MAX_TICKETS)


class SetPriorityArgs(RequestArgs):
    """``ticket.set_priority``: the same as ``torca ticket set --priority``, or with
    ``follow_tracker`` the same as ``torca ticket set --follow-tracker``.

    A word, or a whole number from 0 to 100 (an undo sets the number the ticket had). ``urgent``
    is refused when the Bridge has no ``[intake] urgent_priority``. Exactly one of ``priority``
    and ``follow_tracker``; an undo of a change whose result has ``old_follows_tracker`` asks to
    follow again, and sends no ``ticket.move`` after it (a move ends following).
    """

    NAME: ClassVar[str] = "ticket.set_priority"
    SCOPE: ClassVar[str] = "tickets"

    ticket_id: TicketId
    priority: Literal["urgent", "high", "normal", "low"] | PriorityNumber | None = None
    follow_tracker: bool = False

    @model_validator(mode="after")
    def _priority_or_follow(self) -> Self:
        if (self.priority is None) == (not self.follow_tracker):
            raise ValueError("give exactly one of `priority` and `follow_tracker`")
        return self


class MoveTicketArgs(RequestArgs):
    """``ticket.move``: the same as ``torca ticket move --top | --bottom | --before``.

    Exactly one of ``to`` and ``before``.
    """

    NAME: ClassVar[str] = "ticket.move"
    SCOPE: ClassVar[str] = "tickets"

    ticket_id: TicketId
    to: Literal["top", "bottom"] | None = None
    before: TicketId | None = None

    @model_validator(mode="after")
    def _one_place(self) -> Self:
        if (self.to is None) == (self.before is None):
            raise ValueError("give exactly one of `to` and `before`")
        return self
