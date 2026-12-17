"""Record kind ``pause``: one pause of a scope (SPEC-R3-UI §5.2 ``pauses``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class PauseData(KindData):
    """A pause, as ``control/pauses.py`` shows it. Key: the scope, e.g. ``runner:claude``."""

    KIND: ClassVar[str] = "pause"

    scope: str = Field(min_length=1)
    reason: str = ""
    since: datetime
    until: datetime | None = None
    set_by: str = ""
    auto_resume: bool = False
    note: str = ""
    active: bool = True

    def record_key(self) -> str:
        return self.scope
