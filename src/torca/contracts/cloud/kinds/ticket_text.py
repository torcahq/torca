"""Record kind ``ticket_text``: the text of one ticket, only if shared (SPEC-R3-UI §5.2)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class TicketTextData(KindData):
    """Body and agent summary of a ticket, redacted. Key: the ticket id as a decimal string."""

    KIND: ClassVar[str] = "ticket_text"
    SHARE: ClassVar[str] = "tickets"

    ticket_id: int = Field(ge=1)
    body: str = ""
    summary_md: str | None = None
    digest: str = Field(min_length=1)

    def record_key(self) -> str:
        return str(self.ticket_id)
