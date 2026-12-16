"""``JobEvent`` (``torca.event/1``): one entry of the lifecycle stream (SPEC §4.10; model only)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, ClassVar

from pydantic import Field

from torca.contracts.base import Contract
from torca.contracts.parts import ItemRef


class JobEvent(Contract):
    """A lifecycle fact (``item.claimed``, ``job.finished`` …).

    ``type`` is a dotted string, not an enum: an unknown type is stored and ignored
    (SPEC §4 rule 3).
    ``data`` is small, type-specific and holds no secrets.
    """

    contract_name: ClassVar[str] = "event"

    schema_: str = Field(default="torca.event/1", alias="schema")
    id: str = Field(min_length=1)
    type: str = Field(min_length=1)
    ts: datetime
    source: str = Field(min_length=1)
    installation: str = Field(min_length=1)
    job_key: str | None = None
    item: ItemRef | None = None
    project: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)
