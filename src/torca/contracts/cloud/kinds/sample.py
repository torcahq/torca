"""Record kind ``sample``: the pool every 5 minutes, for trends (SPEC-R3-UI §5.2 ``samples``)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class SampleData(KindData):
    """A sample. Key: its time in RFC 3339 UTC, e.g. ``2026-12-16T10:05:00Z``."""

    KIND: ClassVar[str] = "sample"

    time: datetime
    slots_used: int = Field(ge=0)
    slots_total: int = Field(ge=0)
    waiting: int = Field(default=0, ge=0)
    running: int = Field(default=0, ge=0)
    finished: int = Field(default=0, ge=0)
    cost_usd: float = Field(default=0, ge=0)

    def record_key(self) -> str:
        return self.time.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
