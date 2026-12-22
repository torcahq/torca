"""Project request: set a project's queue, share and limit (``project.set``).

The same as ``torca project set`` and run by the same code on the Bridge. Like the queue requests
(:mod:`torca.contracts.cloud.requests.queues`) it needs ``[cloud] queue_actions = true`` and the
``tickets`` scope, and only administrators may make it: the service checks the role before it
signs.
"""

from __future__ import annotations

from typing import Annotated, ClassVar, Literal, Self

from pydantic import AfterValidator, Field, model_validator

from torca.contracts.cloud.requests import RequestArgs
from torca.contracts.cloud.requests.queues import ProjectName, QueueId

_PAUSE = "to stop a project, pause it instead of setting 0"


def _one_or_more(value: int) -> int:
    if value < 1:
        raise ValueError(f"must be 1 or more, not {value}; {_PAUSE}")
    return value


Number = Annotated[int, Field(strict=True, lt=2**31), AfterValidator(_one_or_more)]
Resettable = Literal["weight", "max_running", "queue"]


class SetProjectArgs(RequestArgs):
    """``project.set``: the same as ``torca project set``. One or more of ``queue``, ``weight``,
    ``max_running`` and ``reset``. Left out keeps a value; ``max_running`` null stores "no limit"
    (it wins over a limit in ``torca.toml``); ``reset`` takes stored values away so that the file
    (for ``queue``, the route) decides again. ``queue`` is ``queue.assign`` of this project."""

    NAME: ClassVar[str] = "project.set"
    SCOPE: ClassVar[str] = "tickets"

    project: ProjectName
    queue: QueueId | None = None
    weight: Number | None = Field(default=None, description="A whole number of 1 or more.")
    max_running: Number | None = Field(
        default=None, description="A whole number of 1 or more; `null`: no limit."
    )
    reset: list[Resettable] = Field(default_factory=list, max_length=3)

    @model_validator(mode="after")
    def _something(self) -> Self:
        given = self.model_fields_set & {"queue", "weight", "max_running", "reset"}
        if not given:
            raise ValueError("give one or more of queue, weight, max_running and reset")
        for name in ("queue", "weight", "reset"):
            if name in given and getattr(self, name) is None:
                raise ValueError(f"{name} may not be null")
        if len(set(self.reset)) != len(self.reset):
            raise ValueError("reset names a value twice")
        both = given & set(self.reset)
        if both:
            raise ValueError(f"{', '.join(sorted(both))} cannot be set and reset at once")
        return self

    @property
    def keeps_max_running(self) -> bool:
        """``max_running`` was left out (null is given: no limit)."""
        return "max_running" not in self.model_fields_set
