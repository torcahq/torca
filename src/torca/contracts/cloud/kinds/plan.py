"""Record kind ``plan``: what starts next, and where (``docs/queues.md``, QUEUES-FORECAST).

One record, key ``current``. A web app that does not know the kind ignores it.
"""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import CloudModel, KindData


class PlanTicket(CloudModel):
    """A ready ticket: its place in the forecast when it has one, and why it waits now."""

    ticket_id: int = Field(ge=1)
    project: str = ""
    position: int | None = Field(
        default=None, ge=1, description="1 starts first; none: not in line."
    )
    likely_host: str | None = Field(default=None, description="A guess: workers pull their runs.")
    wave: int | None = Field(default=None, ge=1)
    eta_s: int | None = Field(
        default=None, ge=0, description="Seconds from `at` to the expected start, to the minute."
    )
    starts_at: datetime | None = Field(
        default=None, description="The expected start, to the minute."
    )
    code: str | None = Field(default=None, description="The code of the wait reason.")
    reason: str | None = Field(default=None, description="The text of the wait reason.")


class PlanData(KindData):
    """The forecast of the intake pass whose picture last changed. Key: ``current``.

    It is sent again only when a position, reason, host or the minute of an expected start
    changed (or the forecast became old), so ``at`` is the pass of that change.
    """

    KIND: ClassVar[str] = "plan"

    at: datetime
    horizon_s: float = Field(default=0, ge=0)
    lookahead: int = Field(default=0, ge=0)
    placed: int = Field(default=0, ge=0)
    cut: bool = Field(default=False, description="The line stopped at its most tickets.")
    old: bool = Field(default=False, description="A later pass could not work out a forecast.")
    tickets: list[PlanTicket] = Field(default_factory=list)

    def record_key(self) -> str:
        return "current"
