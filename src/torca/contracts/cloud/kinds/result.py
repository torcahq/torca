"""Record kind ``result``: where a ticket's work landed (SPEC-R3-UI §5.2 ``results``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class ResultData(KindData):
    """Branch, pull request and gate state of a ticket. Key: the ticket id as a decimal string.

    Branch names, PR links and changed file names are in the shared section ``tickets``.
    """

    KIND: ClassVar[str] = "result"
    SHARE: ClassVar[str] = "tickets"

    ticket_id: int = Field(ge=1)
    branch: str | None = None
    pr_url: str | None = None
    pr_state: str | None = Field(default=None, description="`open`, `merged`, `closed` …")
    checks: str | None = Field(default=None, description="`passing`, `failing`, `pending` …")
    conflict_paths: list[str] = Field(default_factory=list)
    gate_state: str | None = None
    updated_at: datetime | None = None

    def record_key(self) -> str:
        return str(self.ticket_id)
