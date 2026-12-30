"""Record kind ``project``: one configured project (SPEC-R3-UI §5.2 ``projects``)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import AwareDatetime, Field

from torca.contracts.cloud.base import KindData


class ProjectData(KindData):
    """A project. Key: the project name.

    Without the shared section ``config`` the repo, publisher and branch are ``null``; without
    ``state`` the queue and the counts are. Sent beside ``repo`` for this release. The share and
    limit moved to the queue (``tqueue``): ``weight``, ``max_running``, ``set_by``, ``set_at`` and
    ``digest`` are always ``null`` ("not set"); a record of an older Bridge may still carry them.
    """

    KIND: ClassVar[str] = "project"

    name: str = Field(min_length=1)
    repo: str | None = None
    publisher: str | None = None
    base_branch: str | None = None
    weight: int | None = Field(
        default=None, ge=1, description="The share in effect: from `project.set`, else the file."
    )
    max_running: int | None = Field(
        default=None,
        ge=1,
        description="The limit in effect; `null`: no limit (or the section `state` is not shared).",
    )
    limits: dict[str, int] | None = None
    queue: str | None = Field(
        default=None, description="The id of the queue (`tqueue`) of the project's tickets."
    )
    running: int | None = Field(default=None, ge=0, description="Tickets claimed or running.")
    ready: int | None = Field(default=None, ge=0)
    held: int | None = Field(default=None, ge=0)
    set_by: str | None = Field(
        default=None,
        description="Who set the stored value set last: `cloud:<member>`, or `cli` for someone at"
        " the Bridge; `null`: only the file's.",
    )
    set_at: AwareDatetime | None = None
    digest: str | None = Field(
        default=None,
        description="Of the share and limit in effect, the stored values and the stored queue."
        " A `project.set` names it in `expect.digest`.",
    )

    def record_key(self) -> str:
        return self.name
