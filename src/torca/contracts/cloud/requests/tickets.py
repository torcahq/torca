"""Ticket actions: approve, hold, reprioritise and move held or ready tickets (``ticket.approve``,
``ticket.hold``, ``ticket.set_priority``, ``ticket.move``).

On the Bridge they are the same code as ``torca ticket approve | hold | set --priority | move``.
Every member is strict: a ticket id is a whole JSON number (never ``true``, ``1.5`` or ``"42"``),
and a request with a member this torca does not know is refused, never half understood.
"""

from __future__ import annotations

from typing import Annotated, ClassVar, Literal, Self

from pydantic import Field, StrictInt, StringConstraints, model_validator

from torca.contracts.cloud.requests import RequestArgs

MAX_TICKETS = 50
"""Most tickets one approve or hold request names."""

TicketId = Annotated[StrictInt, Field(ge=1, le=2**53 - 1)]
"""A ticket number, as a JSON integer."""

Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
"""The ticket's ``digest`` as the ``ticket`` record carries it: 64 lower-case hex digits."""

PriorityWord = Literal["urgent", "high", "normal", "low"]
Priority = PriorityWord | Annotated[StrictInt, Field(ge=0, le=100)]


def _unique(ids: list[int]) -> None:
    if len(set(ids)) != len(ids):
        raise ValueError("a ticket may be named only once")


class ApprovedTicket(RequestArgs):
    """One ticket to approve, and the digest of the text the person saw."""

    id: TicketId
    digest: Digest


class ApproveTicketsArgs(RequestArgs):
    """``ticket.approve``: make held tickets ready, each only if its text still has ``digest``."""

    NAME: ClassVar[str] = "ticket.approve"
    SCOPE: ClassVar[str] = "tickets"

    tickets: list[ApprovedTicket] = Field(min_length=1, max_length=MAX_TICKETS)

    @model_validator(mode="after")
    def _once_each(self) -> Self:
        _unique([t.id for t in self.tickets])
        return self


class HoldTicketsArgs(RequestArgs):
    """``ticket.hold``: hold ready tickets again until they are approved."""

    NAME: ClassVar[str] = "ticket.hold"
    SCOPE: ClassVar[str] = "tickets"

    ticket_ids: list[TicketId] = Field(min_length=1, max_length=MAX_TICKETS)

    @model_validator(mode="after")
    def _once_each(self) -> Self:
        _unique(self.ticket_ids)
        return self


class SetTicketPriorityArgs(RequestArgs):
    """``ticket.set_priority``: a word (``urgent`` needs ``[intake] urgent_priority``) or 0-100."""

    NAME: ClassVar[str] = "ticket.set_priority"
    SCOPE: ClassVar[str] = "tickets"

    ticket_id: TicketId
    priority: Priority


class MoveTicketArgs(RequestArgs):
    """``ticket.move``: to the ``top`` or ``bottom`` of its project's line, or right ``before``
    another held or ready ticket of the same project. Exactly one of ``to`` and ``before``."""

    NAME: ClassVar[str] = "ticket.move"
    SCOPE: ClassVar[str] = "tickets"

    ticket_id: TicketId
    to: Literal["top", "bottom"] | None = None
    before: TicketId | None = None

    @model_validator(mode="after")
    def _one_place(self) -> Self:
        if (self.to is None) == (self.before is None):
            raise ValueError("give exactly one of 'to' and 'before'")
        return self
