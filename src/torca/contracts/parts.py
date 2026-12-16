"""Parts shared by wire contracts: ``ItemRef``, ``Usage``, ``QuotaSignal``, ``QuotaWindow`` and
``Limits``."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import ConfigDict, Field

from torca.contracts.base import WireModel


class ItemRef(WireModel):
    """Identifies one work item: the tracker's config name and its opaque id (SPEC §4.1).

    ``external_ref`` is the id the item has in an outside system (R31, F1). Equality and hashing use
    ``(tracker, id)`` only, so a reference with and without ``external_ref`` names the same item.
    """

    model_config = ConfigDict(frozen=True)

    tracker: str = Field(min_length=1)
    id: str = Field(min_length=1)
    external_ref: str | None = None

    def __eq__(self, other: object) -> bool:
        if isinstance(other, ItemRef):
            return (self.tracker, self.id) == (other.tracker, other.id)
        return NotImplemented

    def __hash__(self) -> int:
        return hash((self.tracker, self.id))

    def __str__(self) -> str:
        return f"{self.tracker}:{self.id}"


class Usage(WireModel):
    """What a run used, as the runner reports it; every field is optional (SPEC §4.3)."""

    cost_usd: float | None = Field(default=None, ge=0)
    cost_is_estimate: bool = True
    tokens_in: int | None = Field(default=None, ge=0)
    tokens_out: int | None = Field(default=None, ge=0)
    cache_read: int | None = Field(default=None, ge=0)
    cache_write: int | None = Field(default=None, ge=0)
    turns: int | None = Field(default=None, ge=0)


class QuotaKind(StrEnum):
    """Kinds of provider limits (SPEC §4.3)."""

    RATE_LIMIT = "rate_limit"
    USAGE_WINDOW = "usage_window"
    BILLING = "billing"
    OVERLOADED = "overloaded"


class QuotaSignal(WireModel):
    """A provider limit the runner hit (set for ``quota_exhausted``).

    ``scope`` is the runner's own label for the limit (for example ``five_hour``); ``resets_at`` is
    when it lifts, if the provider said.
    """

    kind: QuotaKind
    scope: str = ""
    resets_at: datetime | None = None


class QuotaWindow(WireModel):
    """How much of one provider usage window was used, as last seen during a run.

    ``window`` is the provider's name for it (for example ``five_hour``); ``utilization`` is the
    used fraction (0..1); ``resets_at`` is when the window starts again, if the provider said.
    """

    window: str = Field(min_length=1)
    utilization: float = Field(ge=0)
    resets_at: datetime | None = None


class Limits(WireModel):
    """Run limits of one job (SPEC §4.2 ``runner.limits``)."""

    timeout_s: int = Field(gt=0)
    max_turns: int | None = Field(default=None, gt=0)
    budget_usd: float | None = Field(default=None, gt=0)
