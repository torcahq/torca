"""Record kind ``project``: one configured project (SPEC-R3-UI §5.2 ``projects``)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class ProjectData(KindData):
    """A project. Key: the project name.

    Without the shared section ``config`` only ``name`` is sent; the other fields are ``null``.
    """

    KIND: ClassVar[str] = "project"

    name: str = Field(min_length=1)
    repo: str | None = None
    publisher: str | None = None
    base_branch: str | None = None
    weight: float | None = Field(default=None, ge=0)
    limits: dict[str, int] | None = None
    queue: str | None = Field(
        default=None, description="The id of the queue (`tqueue`) of the project's tickets."
    )

    def record_key(self) -> str:
        return self.name
