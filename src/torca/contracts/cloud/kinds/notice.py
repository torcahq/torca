"""Record kind ``notice``: one notice the Bridge sent (SPEC-R3-UI §3.9, R3-NOTICES)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class NoticeData(KindData):
    """A sent notice. Key: the notice id. The text itself is not sent."""

    KIND: ClassVar[str] = "notice"

    id: str = Field(min_length=1)
    notifier: str = Field(min_length=1)
    topic: str = Field(min_length=1, description="What it was about, e.g. `job.failed`.")
    ticket_id: int | None = Field(default=None, ge=1)
    job_key: str | None = None
    sent_at: datetime
    delivered: bool = True
    count: int = Field(default=1, ge=1)

    def record_key(self) -> str:
        return self.id
