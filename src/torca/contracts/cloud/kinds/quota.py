"""Record kind ``quota``: one usage window of a runner (SPEC-R3-UI §5.2 ``quota_windows``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class QuotaData(KindData):
    """A quota window. Key: ``<runner>/<window>``, e.g. ``claude/five_hour``."""

    KIND: ClassVar[str] = "quota"

    runner: str = Field(min_length=1)
    window: str = Field(min_length=1)
    used_pct: float | None = Field(default=None, ge=0)
    status: str = Field(default="ok", description="`ok`, `near`, `exhausted` …")
    resets_at: datetime | None = None
    observed_at: datetime | None = None

    def record_key(self) -> str:
        return f"{self.runner}/{self.window}"
