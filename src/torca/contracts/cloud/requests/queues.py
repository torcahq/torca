"""Queue requests: make, change, rename, delete, restore, assign, pause and resume ticket queues.

Each is the same as one ``torca queue`` (or ``torca pause``/``resume queue:<q>``) command and runs
the same code on the Bridge. They need ``[cloud] queue_actions = true`` and the ``tickets`` scope,
granted and accepted. Queues are named by id (``q_...``), never by name: a name can change, and an
id cannot be mistaken for one (names have no ``_``). Only administrators may change queues; the
Bridge cannot see a member's role, so the service checks it before it signs.
"""

from __future__ import annotations

from typing import Annotated, ClassVar, Literal, Self

from pydantic import AwareDatetime, Field, model_validator

from torca.contracts.cloud.requests import RequestArgs
from torca.contracts.cloud.requests.tickets import TicketId

MAX_NAMED = 50
"""Most projects, and most tickets, one ``queue.add`` or ``queue.assign`` names."""

QueueId = Annotated[
    str, Field(pattern=r"^q_[a-z0-9]{1,32}$", description="A queue id (record `tqueue`).")
]
QueueName = Annotated[
    str,
    Field(
        min_length=1,
        max_length=64,
        description="A new queue name; the Bridge checks it as `torca queue` does.",
    ),
]
ProjectName = Annotated[
    str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$", description="A project name.")
]
Priority = Literal["high", "normal", "low"]
Weight = Annotated[int, Field(strict=True, ge=1, lt=2**31)]
MaxRunning = Annotated[int, Field(strict=True, ge=0, lt=2**31)]
BudgetUsd = Annotated[float, Field(gt=0, allow_inf_nan=False, lt=1e12)]
BudgetJobs = Annotated[int, Field(strict=True, ge=1, lt=2**31)]
BUDGET_FIELDS = ("budget_day_usd", "budget_day_jobs", "budget_month_usd", "budget_month_jobs")
Selector = Annotated[
    str,
    Field(
        pattern=r"^(host:[A-Za-z0-9][A-Za-z0-9._-]{0,62}|label:[a-z0-9]+(-[a-z0-9]+)*)$",
        max_length=68,
        description="`host:<name>` or `label:<label>`.",
    ),
]
Machines = Annotated[
    Literal["any"] | Annotated[list[Selector], Field(min_length=1, max_length=50)],
    Field(
        description="The machines the queue may use: `any`, or hosts and labels (a host matches "
        "when its name or one of its labels is listed)."
    ),
]
QueueBase = Annotated[
    str,
    Field(
        pattern=r"^[^\s-][^\s]*$",
        max_length=255,
        description="A branch name, no spaces, not starting with `-`; `none` clears it.",
    ),
]


class AddQueueArgs(RequestArgs):
    """``queue.add``: the same as ``torca queue add`` (and ``assign`` of ``projects``), in one
    transaction. torca draws the name: ``name`` is accepted from an older web app and not used."""

    NAME: ClassVar[str] = "queue.add"
    SCOPE: ClassVar[str] = "tickets"

    name: QueueName | None = Field(
        default=None, description="Not used: torca draws the name; the answer gives it."
    )
    priority: Priority = "normal"
    weight: Weight = 1
    max_running: MaxRunning | None = None
    projects: list[ProjectName] = Field(default_factory=list, max_length=MAX_NAMED)
    machines: Machines = "any"
    base: QueueBase | None = Field(
        default=None,
        description="The base branch of the queue's tickets that name none; null or `none`: the "
        "project's.",
    )


class SetQueueArgs(RequestArgs):
    """``queue.set``: the same as ``torca queue set``. One or more of ``priority``, ``weight``,
    ``max_running``, ``default``, ``machines``, ``base`` (a branch, or ``none``) and the budget
    windows ``budget_day_usd``, ``budget_day_jobs``, ``budget_month_usd`` and ``budget_month_jobs``
    (null: no cap). Left out keeps a setting; ``max_running`` null is no limit; ``default`` may only
    be ``true`` (another queue
    is made the default to undo it); ``machines`` is ``any`` or a list of selectors."""

    NAME: ClassVar[str] = "queue.set"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId
    priority: Priority | None = None
    weight: Weight | None = None
    max_running: MaxRunning | None = None
    default: Literal[True] | None = None
    machines: Machines | None = None
    base: QueueBase | None = None
    budget_day_usd: BudgetUsd | None = None
    budget_day_jobs: BudgetJobs | None = None
    budget_month_usd: BudgetUsd | None = None
    budget_month_jobs: BudgetJobs | None = None

    @model_validator(mode="after")
    def _something(self) -> Self:
        names = {"priority", "weight", "max_running", "default", "machines", "base", *BUDGET_FIELDS}
        given = self.model_fields_set & names
        if not given:
            raise ValueError(
                "give one or more of priority, weight, max_running, default, machines, base "
                "and the budget windows"
            )
        for name in ("priority", "weight", "default", "machines", "base"):
            if name in given and getattr(self, name) is None:
                raise ValueError(f"{name} may not be null")
        return self

    @property
    def keeps_max_running(self) -> bool:
        """``max_running`` was left out (null is given: no limit)."""
        return "max_running" not in self.model_fields_set

    @property
    def budget(self) -> dict[str, float | None]:
        """The budget windows that were given; null is no cap."""
        return {k: getattr(self, k) for k in BUDGET_FIELDS if k in self.model_fields_set}


class RenameQueueArgs(RequestArgs):
    """``queue.rename``: the same as ``torca queue rename``."""

    NAME: ClassVar[str] = "queue.rename"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId
    name: QueueName


class DeleteQueueArgs(RequestArgs):
    """``queue.delete``: the same as ``torca queue rm``."""

    NAME: ClassVar[str] = "queue.delete"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId


class RestoreQueueArgs(RequestArgs):
    """``queue.restore``: the same as ``torca queue restore``."""

    NAME: ClassVar[str] = "queue.restore"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId


class AssignQueueArgs(RequestArgs):
    """``queue.assign``: the same as ``torca queue assign``; at least one project or ticket."""

    NAME: ClassVar[str] = "queue.assign"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId
    projects: list[ProjectName] = Field(default_factory=list, max_length=MAX_NAMED)
    ticket_ids: list[TicketId] = Field(default_factory=list, max_length=MAX_NAMED)

    @model_validator(mode="after")
    def _one_at_least(self) -> Self:
        if not self.projects and not self.ticket_ids:
            raise ValueError("name at least one project or ticket")
        return self


class PauseQueueArgs(RequestArgs):
    """``queue.pause``: the same as ``torca pause queue:<q>``, but a queue that is paused already
    keeps its pause. ``until`` null pauses until someone resumes it."""

    NAME: ClassVar[str] = "queue.pause"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId
    until: AwareDatetime | None = None


class ResumeQueueArgs(RequestArgs):
    """``queue.resume``: the same as ``torca resume queue:<q>``; a queue that is not paused is
    no error."""

    NAME: ClassVar[str] = "queue.resume"
    SCOPE: ClassVar[str] = "tickets"

    queue: QueueId
