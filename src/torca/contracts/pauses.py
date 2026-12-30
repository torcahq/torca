"""``PausesEnvelope`` (``torca.pauses/1``): every active pause of one installation (SPEC §4.8)."""

from __future__ import annotations

from typing import Any, ClassVar

from pydantic import (
    Field,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from torca.contracts.base import Contract
from torca.model import Pause

WIRE_REPO_KIND = "project"
"""How a repository scope is written on the wire: the form every worker knows.
``min_worker_version``
(``torca.compat``) still lets workers of a version that reads only ``project:<name>`` serve, so the
envelope is written in that form for as long as the minimum allows them, and read in both
(:meth:`torca.model.PauseScope.parse`). Raise the minimum first, then write ``repo:`` here."""

QUEUE_PAUSES_KEY = "queue_pauses"
"""Where the envelope keeps the pauses of ticket queues (``queue:<id>``) on the wire."""


class PausesEnvelope(Contract):
    """The value of the pauses store (Prefect variable ``torca_pauses`` in Release 1).

    ``pauses`` holds every pause in memory. On the wire the pauses of ticket queues go to the
    field ``queue_pauses``: only the Bridge's planner reads them, and a worker of a version that
    does not know the ``queue`` scope ignores an unknown field (SPEC §4 rule 2), where an unknown
    scope in ``pauses`` would make the whole envelope unreadable to it. So such a pause needs no
    newer ``min_worker_version``.
    """

    contract_name: ClassVar[str] = "pauses"

    schema_: str = Field(default="torca.pauses/1", alias="schema")
    installation: str = Field(min_length=1)
    pauses: list[Pause] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _join_queue_pauses(cls, data: object) -> object:
        if isinstance(data, dict) and QUEUE_PAUSES_KEY in data:
            data = dict(data)
            queued = data.pop(QUEUE_PAUSES_KEY) or []
            data["pauses"] = [*(data.get("pauses") or []), *queued]
        return data

    @model_serializer(mode="wrap")
    def _split_queue_pauses(
        self, handler: SerializerFunctionWrapHandler, info: SerializationInfo
    ) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        rows = out.get("pauses", [])
        for pause, row in zip(self.pauses, rows, strict=True):
            if pause.scope.kind == "repo":
                row["scope"] = f"{WIRE_REPO_KIND}:{pause.scope.value}"
        kept = [p for p in self.pauses if p.scope.kind != "queue"]
        if len(kept) == len(self.pauses):
            return out
        out["pauses"] = [
            r for p, r in zip(self.pauses, rows, strict=True) if p.scope.kind != "queue"
        ]
        out[QUEUE_PAUSES_KEY] = [
            r for p, r in zip(self.pauses, rows, strict=True) if p.scope.kind == "queue"
        ]
        return out
