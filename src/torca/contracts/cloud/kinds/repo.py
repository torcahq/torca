"""Record kind ``repo``: one repository profile (``docs/configuration.md``, ``[repos.<name>]``)."""

from __future__ import annotations

from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class RepoData(KindData):
    """A repository, as ``torca repo list`` shows it. Key: the profile's name (the same as the
    key of the ``project`` record, which is sent beside it for this release).

    Without the shared section ``config`` the address, route, base branch and publisher are
    ``null``; without ``state`` the counts are. ``address`` never holds a user name or token.
    The share and limit of the old ``project`` record are not here: they are settings of a queue.
    """

    KIND: ClassVar[str] = "repo"

    name: str = Field(min_length=1)
    address: str | None = Field(
        default=None,
        description="The repository address, without credentials; `null` for a local path.",
    )
    route: str | None = Field(default=None, description="The route of the profile, if it has one.")
    base_branch: str | None = Field(
        default=None,
        description="The base branch of tickets that name none and whose queue names none.",
    )
    publisher: str | None = Field(default=None, description="The name of the publisher.")
    publisher_type: str | None = Field(
        default=None, description="Its type, such as `github`, `gitea` or `gitlab`."
    )
    running: int | None = Field(default=None, ge=0, description="Tickets claimed or running.")
    ready: int | None = Field(default=None, ge=0)
    held: int | None = Field(default=None, ge=0)

    def record_key(self) -> str:
        return self.name
