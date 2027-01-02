"""Record kind ``ticket``: one ticket's state (SPEC-R3-UI §5.2 ``tickets``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class TicketData(KindData):
    """A ticket. Key: the ticket id as a decimal string.

    ``title``, ``branch``, ``pr_url``, ``touches``, ``group``, ``release`` and every ``source_*``
    field but ``source_system`` and ``source_type`` belong to the shared section ``tickets``
    (SPEC-R3-UI §4.3); they are ``null`` when the Bridge does not share it. ``source_*`` names the
    item of another tracker the ticket came from, in that tracker's own words; ``group`` and
    ``release`` name the sets the ticket belongs to. ``digest`` is a hash of the ticket text that
    an approval must name (SPEC-R3-UI §6.4); it reveals nothing of the text.
    ``queue`` is the id of the ticket's queue, decided as for the planner; ``band`` follows
    ``[intake] urgent_priority``.
    ``state`` is one of torca's ticket states (``held``, ``ready``, ``claimed``, ``running``,
    ``in_review``, ``done`` …); a receiver keeps a state it does not know.
    """

    KIND: ClassVar[str] = "ticket"

    id: int = Field(ge=1)
    project: str | None = None
    repo: str | None = Field(
        default=None,
        description="The repository profile of the ticket: the same value as `project`.",
    )
    state: str = Field(min_length=1)
    priority: int = 0
    after: list[int] = Field(default_factory=list)
    batch: str | None = None
    runs: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    cost_usd: float | None = Field(default=None, ge=0)
    waiting_reason: str | None = None
    author: str | None = Field(default=None, description="`created_by`, e.g. `cli:…` or `cloud:…`.")
    digest: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    title: str | None = None
    branch: str | None = None
    pr_url: str | None = None
    touches: list[str] | None = None
    source_system: str | None = None
    source_type: str | None = None
    source_id: str | None = None
    source_key: str | None = None
    source_parent: str | None = None
    source_url: str | None = None
    source_rev: str | None = None
    group: str | None = None
    release: str | None = None
    queue: str | None = Field(
        default=None, description="The id of the ticket queue (`tqueue`) the ticket is in."
    )
    base: str | None = Field(
        default=None,
        description="The base branch the ticket's job clones from and its pull request targets: "
        "the ticket's own, else its queue's, else the project's `base_branch`.",
    )
    base_source: str | None = Field(
        default=None,
        description="Where `base` came from: `ticket`, `queue:<name>` or `project`.",
    )
    band: str | None = Field(
        default=None,
        description="`urgent`, `high`, `normal` or `low`: the band of `priority` on this Bridge.",
    )
    priority_set_by: str | None = Field(
        default=None, description="Who last set the priority by hand, e.g. `cli:…` or `cloud:…`."
    )
    priority_set_at: datetime | None = None
    tracker_priority: str | None = Field(
        default=None,
        max_length=64,
        description="The tracker's own priority word, such as `P1`, as the tracker gave it.",
    )
    follows_tracker: bool = Field(
        default=False,
        description="`priority` follows `tracker_priority` through the project's "
        "`tracker_priorities`; false once a person set it.",
    )

    delivers: str | None = Field(
        default=None,
        description="What the ticket delivers: `change`, `report` or `review` (section `tickets`).",
    )
    verdict: str | None = Field(
        default=None,
        description="The verdict of a review: `pass` or `block`; `null` for any other ticket "
        "(section `tickets`).",
    )
    repeats: int | None = Field(
        default=None,
        description="The id of the review this review repeats; `null` for any other ticket "
        "(section `tickets`).",
    )

    def record_key(self) -> str:
        return str(self.id)
