"""Record kind ``queue``: one route and its waiting work (SPEC-R3-UI §5.2 ``queues``)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class QueueData(KindData):
    """A route (work queue). Key: the route name.

    ``no_host`` marks a route that no accepting host can serve, so its work waits for ever.
    """

    KIND: ClassVar[str] = "queue"

    route: str = Field(min_length=1)
    unstarted: int = Field(default=0, ge=0)
    running: int = Field(default=0, ge=0)
    hosts: list[str] = Field(default_factory=list, description="Hosts that can serve the route.")
    no_host: bool = False

    def record_key(self) -> str:
        return self.route
