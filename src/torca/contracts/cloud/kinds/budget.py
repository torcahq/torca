"""Record kind ``budget``: one spending limit and what was spent (SPEC-R3-UI §5.2 ``budgets``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class BudgetData(KindData):
    """A budget. Key: ``<scope>/<period>``, e.g. ``project:web/day``."""

    KIND: ClassVar[str] = "budget"

    scope: str = Field(min_length=1, description="`global`, `project:<name>` …")
    period: str = Field(min_length=1, description="`day`, `month` …")
    limit_usd: float | None = Field(default=None, ge=0)
    spent_usd: float = Field(default=0, ge=0)
    resets_at: datetime | None = None
    exceeded: bool = False

    def record_key(self) -> str:
        return f"{self.scope}/{self.period}"
