"""Record kind ``run``: one job run of a ticket (SPEC-R3-UI §5.2 ``runs``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class RunData(KindData):
    """A job run. Key: the job key.

    ``phase`` is a ``JobPhase`` value while the run is unfinished; ``outcome`` is set once it
    ended. ``cost_estimated`` says whether ``cost_usd`` is an estimate.
    """

    KIND: ClassVar[str] = "run"

    job_key: str = Field(min_length=1)
    run_id: str | None = None
    ticket_id: int | None = Field(default=None, ge=1)
    repo: str | None = Field(
        default=None, description="The repository profile of the run's ticket."
    )
    run_number: int | None = Field(default=None, ge=1)
    state: str = Field(min_length=1)
    phase: str | None = None
    host: str | None = None
    runner: str | None = None
    model: str | None = None
    route: str | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    outcome: str | None = None
    cost_usd: float | None = Field(default=None, ge=0)
    cost_estimated: bool | None = None
    verify: str | None = Field(default=None, description="`passed`, `failed` or `skipped`.")

    def record_key(self) -> str:
        return self.job_key
