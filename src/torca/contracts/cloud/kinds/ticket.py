"""Record kind ``ticket``: one ticket's state (SPEC-R3-UI §5.2 ``tickets``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class TicketData(KindData):
    """A ticket. Key: the ticket id as a decimal string.

    ``title``, ``branch``, ``pr_url`` and ``touches`` belong to the shared section ``tickets``
    (SPEC-R3-UI §4.3); they are ``null`` when the Bridge does not share it. ``digest`` is a hash of
    the ticket text that an approval must name (SPEC-R3-UI §6.4); it reveals nothing of the text.
    ``state`` is one of torca's ticket states (``held``, ``ready``, ``claimed``, ``running``,
    ``in_review``, ``done`` …); a receiver keeps a state it does not know.
    """

    KIND: ClassVar[str] = "ticket"

    id: int = Field(ge=1)
    project: str | None = None
    state: str = Field(min_length=1)
    priority: int = 0
    after: list[int] = Field(default_factory=list)
    batch: str | None = None
    runs: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    cost_usd: float | None = Field(default=None, ge=0)
    waiting_reason: str | None = None
    author: str | None = Field(default=None, description="`created_by`, e.g. `cli:…` or `cloud:…`.")
    digest: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    title: str | None = None
    branch: str | None = None
    pr_url: str | None = None
    touches: list[str] | None = None

    def record_key(self) -> str:
        return str(self.id)
