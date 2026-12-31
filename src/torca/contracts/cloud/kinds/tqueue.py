"""Record kind ``tqueue``: one ticket queue that people make and change (``docs/ticket-queues.md``).

The older kind ``queue`` is a route with two counts and stays as it is, so an older web app keeps
working; a service that does not know ``tqueue`` ignores it.
"""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import KindData


class TicketQueueData(KindData):
    """A ticket queue, as ``torca queue list`` shows it. Key: the queue id (``q_...``).

    ``share_pct`` is the queue's weight over the weights of the live queues of the same priority,
    as the planner shares. A deleted queue is sent with ``deleted_at`` while it can be restored
    (7 days), then removed. ``old_names`` maps each old name that still finds the queue to the
    time it stops doing so. ``paused`` is true while a pause of ``queue:<id>`` holds.
    """

    KIND: ClassVar[str] = "tqueue"

    id: str = Field(pattern=r"^q_[a-z0-9]+$")
    name: str = Field(min_length=1)
    priority: str = Field(min_length=1, description="`high`, `normal` or `low`.")
    weight: int = Field(default=1, ge=1)
    share_pct: float = Field(default=0.0, ge=0, le=100)
    max_running: int | None = Field(default=None, ge=0, description="`null`: no limit.")
    route: str | None = Field(default=None, description="The route the queue was made for.")
    default: bool = False
    paused: bool = False
    projects: list[str] = Field(default_factory=list)
    running: int = Field(default=0, ge=0)
    ready: int = Field(default=0, ge=0)
    held: int = Field(default=0, ge=0)
    in_review: int = Field(default=0, ge=0, description="Tickets in review.")
    blocked: int = Field(default=0, ge=0, description="Blocked tickets.")
    stuck: int = Field(
        default=0,
        ge=0,
        description="Ready tickets that wait, directly or through others, for a ticket that is "
        "blocked or cancelled, that does not exist, or in a cycle. Counts only.",
    )
    needs_attention: bool = Field(default=False, description="`blocked` or `stuck` is above 0.")
    changed_at: datetime | None = None
    changed_by: str | None = None
    deleted_at: datetime | None = None
    closed_at: datetime | None = Field(
        default=None,
        description="When the queue was closed; `null` while it is open. A closed queue has no "
        "share and is left out of `torca queue list`; it opens again when a ticket comes to it.",
    )
    origin: str = Field(
        default="person",
        description="How the queue was made: `person` (`queue add`, the web request, a route, or "
        "a queue from before this field) or `handover` (a ticket named it). Only a hand-over's "
        "queue closes by itself.",
    )
    old_names: dict[str, datetime] = Field(default_factory=dict)
    machines: list[str] | None = Field(
        default=None,
        description="The machines it may use (`host:<name>`, `label:<label>`); `null`: any.",
    )
    machine_hosts: list[str] = Field(
        default_factory=list,
        description="The hosts with a fresh report that match `machines` now (empty for any).",
    )
    base: str | None = Field(
        default=None,
        description="The base branch of the queue's tickets that name none; `null`: the project's.",
    )
    machines_ok: bool | None = Field(
        default=None,
        description="Whether one of `machine_hosts` takes work now; `null` for any machine.",
    )
    budget_day_usd: float | None = Field(
        default=None, gt=0, description="The most dollars per day; `null`: no cap."
    )
    budget_day_jobs: int | None = Field(
        default=None, ge=1, description="The most finished jobs per day; `null`: no cap."
    )
    budget_month_usd: float | None = Field(
        default=None, gt=0, description="The most dollars per month; `null`: no cap."
    )
    budget_month_jobs: int | None = Field(
        default=None, ge=1, description="The most finished jobs per month; `null`: no cap."
    )
    used_day_usd: float = Field(default=0, ge=0, description="Dollars used in today's window.")
    used_day_jobs: int = Field(default=0, ge=0, description="Finished jobs in today's window.")
    used_month_usd: float = Field(default=0, ge=0, description="Dollars used this month.")
    used_month_jobs: int = Field(default=0, ge=0, description="Finished jobs this month.")
    budget_resumes_at: datetime | None = Field(
        default=None,
        description="While the queue is over a budget window: when the window ends and it starts "
        "tickets again; `null` otherwise.",
    )

    tags: list[str] = Field(
        default_factory=list,
        max_length=10,
        description="What the queue is about: sorted labels, at most 10. Tags decide nothing: "
        "the planner, the forecast, budgets and closing do not read them. A record without "
        "the field has none.",
    )

    def record_key(self) -> str:
        return self.id
