"""``PausesEnvelope`` (``torca.pauses/1``): every active pause of one installation (SPEC §4.8)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import Field

from torca.contracts.base import Contract
from torca.model import Pause


class PausesEnvelope(Contract):
    """The value of the pauses store (Prefect variable ``torca_pauses`` in Release 1)."""

    contract_name: ClassVar[str] = "pauses"

    schema_: str = Field(default="torca.pauses/1", alias="schema")
    installation: str = Field(min_length=1)
    pauses: list[Pause] = Field(default_factory=list)
