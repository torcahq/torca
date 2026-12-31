"""Domain types and state machines of Release 1 (SPEC §4.1, §4.5-§4.8, §5.1).

Everything here is pure: no I/O and no Prefect types. Payloads that cross a machine boundary live in
:mod:`torca.contracts`; this module holds the vocabulary they share (outcomes, phases, pauses)
and the transition tables every flow checks against.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    PlainValidator,
    WithJsonSchema,
    model_validator,
)

from torca.contracts.parts import ItemRef

# --------------------------------------------------------------------------------------- outcomes


class Outcome(StrEnum):
    """How one job run ended; exactly one per run (SPEC §4.5)."""

    SUCCESS = "success"
    NO_CHANGES = "no_changes"
    TASK_FAILED = "task_failed"
    TIMEOUT = "timeout"
    INFRA_FAILURE = "infra_failure"
    QUOTA_EXHAUSTED = "quota_exhausted"
    AUTH_EXPIRED = "auth_expired"
    DECLINED = "declined"
    CANCELLED = "cancelled"

    @classmethod
    def read(cls, raw: object) -> tuple[Outcome, str | None]:
        """Read an outcome from the wire, degrading safely.

        Returns the outcome and ``None`` for a known value. An unknown value (for example from a
        newer worker) reads as ``infra_failure``, and the raw value is returned so that the caller
        can keep it in ``detail``.
        """
        if isinstance(raw, cls):
            return raw, None
        if isinstance(raw, str):
            try:
                return cls(raw), None
            except ValueError:
                pass
        return cls.INFRA_FAILURE, str(raw)


class Counted(StrEnum):
    """How an ended run counts against a ticket (SPEC §4.5, ``release(counted=...)`` in §5.1)."""

    ATTEMPT = "attempt"
    INFRA = "infra"
    NONE = "none"


OUTCOME_COUNTED: Mapping[Outcome, Counted] = MappingProxyType(
    {
        Outcome.SUCCESS: Counted.ATTEMPT,
        Outcome.NO_CHANGES: Counted.ATTEMPT,
        Outcome.TASK_FAILED: Counted.ATTEMPT,
        Outcome.TIMEOUT: Counted.ATTEMPT,
        Outcome.INFRA_FAILURE: Counted.INFRA,
        Outcome.QUOTA_EXHAUSTED: Counted.NONE,
        Outcome.AUTH_EXPIRED: Counted.NONE,
        Outcome.DECLINED: Counted.NONE,
        Outcome.CANCELLED: Counted.NONE,
    }
)
"""The "counts as attempt" column of SPEC §4.5, for every outcome."""


# ------------------------------------------------------------------------------- states and phases


class Delivers(StrEnum):
    """What a ticket delivers."""

    CHANGE = "change"
    REPORT = "report"
    REVIEW = "review"


class ItemState(StrEnum):
    """torca's view of a work item (SPEC §4.6).

    ``retry`` is the internal hold left by ``release(to="retry")``. A ``held`` item waits for a
    person to approve it (SPEC §5.1b).
    """

    HELD = "held"
    READY = "ready"
    CLAIMED = "claimed"
    RUNNING = "running"
    IN_REVIEW = "in_review"
    DONE = "done"
    BLOCKED = "blocked"
    CANCELLED = "cancelled"
    RETRY = "retry"


class JobPhase(StrEnum):
    """Where one job run is (SPEC §4.7)."""

    SUBMITTED = "submitted"
    ACCEPTED = "accepted"
    PREPARING = "preparing"
    AGENT_RUNNING = "agent_running"
    VERIFYING = "verifying"
    PUBLISHING = "publishing"
    REPORTED = "reported"
    LOST = "lost"


@dataclass(frozen=True, slots=True)
class Transition[S: StrEnum]:
    """One allowed edge of a state machine: its SPEC number, the edge and its trigger."""

    id: str
    src: S
    dst: S
    trigger: str


class InvalidTransition(ValueError):
    """A state change that the state machine does not allow."""

    def __init__(self, machine: str, src: StrEnum, dst: StrEnum) -> None:
        self.machine = machine
        self.src = src
        self.dst = dst
        super().__init__(f"{machine}: no transition from {src.value!r} to {dst.value!r}")


def _index[S: StrEnum](
    rows: tuple[Transition[S], ...],
) -> Mapping[tuple[S, S], tuple[Transition[S], ...]]:
    index: dict[tuple[S, S], tuple[Transition[S], ...]] = {}
    for row in rows:
        index[(row.src, row.dst)] = (*index.get((row.src, row.dst), ()), row)
    return MappingProxyType(index)


_I = ItemState
_IT = Transition[ItemState]

ITEM_TRANSITIONS: tuple[Transition[ItemState], ...] = (
    _IT("T1", _I.READY, _I.CLAIMED, "intake claims the item"),
    _IT("T1", _I.RETRY, _I.CLAIMED, "intake claims the item held for a retry (next run number)"),
    _IT("T2", _I.CLAIMED, _I.RUNNING, "job accepted (first report event `started`)"),
    _IT("T3", _I.CLAIMED, _I.READY, "submit failed for good, orphaned claim, or operator release"),
    _IT("T4", _I.RUNNING, _I.IN_REVIEW, "outcome success with a pull request or result branch"),
    _IT("T5", _I.RUNNING, _I.DONE, "outcome success without PR, or no_changes with done"),
    _IT("T6", _I.RUNNING, _I.READY, "deferred: quota_exhausted, auth_expired or declined"),
    _IT("T7", _I.RUNNING, _I.CLAIMED, "requeue: infra failure or retryable failure, next run"),
    _IT("T7", _I.RUNNING, _I.RETRY, "requeue: release(to='retry') ends the run first"),
    _IT("T8", _I.RUNNING, _I.BLOCKED, "retries exhausted or non-retryable failure"),
    _IT("T9", _I.IN_REVIEW, _I.DONE, "pull request merged"),
    _IT("T10", _I.IN_REVIEW, _I.BLOCKED, "gate failed or review rejected"),
    _IT("T11", _I.BLOCKED, _I.READY, "a person re-queues the item"),
    _IT("T18", _I.READY, _I.BLOCKED, "intake: the publisher cannot reach the repository"),
    _IT("T13", _I.READY, _I.CANCELLED, "torca ticket cancel"),
    _IT("T13", _I.CLAIMED, _I.CANCELLED, "torca ticket cancel"),
    _IT("T13", _I.RUNNING, _I.CANCELLED, "torca ticket cancel"),
    _IT("T13", _I.RETRY, _I.CANCELLED, "torca ticket cancel"),
    _IT("T13", _I.HELD, _I.CANCELLED, "torca ticket cancel"),
    _IT("T13", _I.IN_REVIEW, _I.CANCELLED, "torca ticket cancel (the pull request stays)"),
    _IT("T13", _I.BLOCKED, _I.CANCELLED, "torca ticket cancel (the pull request, if any, stays)"),
    _IT("T14", _I.CANCELLED, _I.READY, "torca ticket requeue"),
    _IT("T15", _I.HELD, _I.READY, "torca ticket approve"),
    _IT("T16", _I.READY, _I.HELD, "torca ticket hold"),
    _IT(
        "T17",
        _I.BLOCKED,
        _I.DONE,
        "landing: proof that the work is already in the base branch (docs/landing.md)",
    ),
    _IT(
        "T17",
        _I.READY,
        _I.DONE,
        "landing: the old pull request of a rebuild not started yet was merged (docs/landing.md)",
    ),
)
"""Allowed work item transitions (SPEC §4.6: T1-T11, T13-T18), one row per edge.

``retry`` is the internal hold between the two halves of T7 (``release(to="retry")``, then
``claim``). A ticket starts ``ready`` or ``held``; ``held`` ends by approval (T15) or cancel.
``torca ticket hold`` holds a ``ready`` ticket again (T16), before anything claimed it.
A ``blocked`` ticket becomes ``done`` (T17) only by the landing step, with proof that its work is
already in the base branch (a rebuild that ended ``no_changes``). A ``ready`` ticket waiting for a
rebuild run takes T17 too, when its old pull request was merged before the run was claimed. No job
report or command uses T17: they only finish a ticket from ``claimed``, ``running`` or
``in_review``.
"""

LANDED_TRANSITION = "T17"
"""The id of ``blocked → done`` and ``ready → done``: the landing proof only (see
:data:`ITEM_TRANSITIONS`)."""

_J = JobPhase
_JT = Transition[JobPhase]

JOB_TRANSITIONS: tuple[Transition[JobPhase], ...] = (
    _JT("J1", _J.SUBMITTED, _J.ACCEPTED, "worker pulled the run and guards pass"),
    _JT("J2", _J.SUBMITTED, _J.SUBMITTED, "declined, rescheduled"),
    _JT("J3", _J.SUBMITTED, _J.LOST, "pending too long"),
    _JT("J4", _J.ACCEPTED, _J.PREPARING, "workspace and clone"),
    _JT("J5", _J.PREPARING, _J.AGENT_RUNNING, "runner started"),
    _JT("J6", _J.AGENT_RUNNING, _J.VERIFYING, "agent exited"),
    _JT("J7", _J.VERIFYING, _J.PUBLISHING, "verify done"),
    _JT("J8", _J.PUBLISHING, _J.REPORTED, "report run created"),
    _JT("J9", _J.PREPARING, _J.REPORTED, "failure classified"),
    _JT("J9", _J.AGENT_RUNNING, _J.REPORTED, "failure classified"),
    _JT("J9", _J.VERIFYING, _J.REPORTED, "failure classified"),
    _JT("J9", _J.PUBLISHING, _J.REPORTED, "failure classified"),
    _JT("J10", _J.ACCEPTED, _J.LOST, "lease expired"),
    _JT("J10", _J.PREPARING, _J.LOST, "lease expired"),
    _JT("J10", _J.AGENT_RUNNING, _J.LOST, "lease expired"),
    _JT("J10", _J.VERIFYING, _J.LOST, "lease expired"),
    _JT("J10", _J.PUBLISHING, _J.LOST, "lease expired"),
    _JT("J11", _J.LOST, _J.REPORTED, "reconciler reports for the lost run"),
)
"""Allowed job phase transitions (SPEC §4.7, J1-J11), one row per edge.

J8 and J9 share the edge ``publishing → reported``.

J11 ("reconciler reports for it") is recorded as ``lost → reported``.
"""


_ITEM_INDEX = _index(ITEM_TRANSITIONS)
_JOB_INDEX = _index(JOB_TRANSITIONS)


def check_item_transition(src: ItemState, dst: ItemState) -> tuple[Transition[ItemState], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    key = (ItemState(src), ItemState(dst))
    if key not in _ITEM_INDEX:
        raise InvalidTransition("item", *key)
    return _ITEM_INDEX[key]


def check_job_transition(src: JobPhase, dst: JobPhase) -> tuple[Transition[JobPhase], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    key = (JobPhase(src), JobPhase(dst))
    if key not in _JOB_INDEX:
        raise InvalidTransition("job", *key)
    return _JOB_INDEX[key]


# ------------------------------------------------------------------------------------ work items


class TicketOverrides(BaseModel):
    """Per-ticket overrides (SPEC §5.1a, R21); applied after the project's settings (M1-E1-S3)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    model: str | None = None
    timeout_s: int | None = Field(default=None, gt=0)
    max_turns: int | None = Field(default=None, gt=0)
    budget_usd: float | None = Field(default=None, ge=0)
    route: str | None = None
    runner: str | None = None
    #: ``tier`` and ``size`` of tickets made before they left torca; a row keeps them, they are
    #: ignored (LEAN-TIERS-OUT).
    tier: str | None = None
    size: str | None = None


def _touched_path(entry: str) -> str:
    """One ``touches`` entry without leading ``./``; it must stay inside the repository."""
    path = entry
    while path.startswith("./"):
        path = path.removeprefix("./")
    if not path.strip():
        problem = "must not be empty"
    elif path.startswith("/"):
        problem = "must be relative to the repository, not absolute"
    elif ".." in path.split("/"):
        problem = "must not contain '..'"
    else:
        return path
    raise ValueError(f"touches entry {entry!r} {problem}")


Touches = Annotated[list[Annotated[str, AfterValidator(_touched_path)]], Field(max_length=50)]
"""The repo-relative files, folders (ending in ``/``) and globs a ticket says it will change."""


def _one_line(value: str) -> str:
    if not value.strip():
        raise ValueError("must not be empty")
    if not value.isprintable():
        raise ValueError("must be one line of printable text")
    return value


def _web_url(value: str) -> str:
    """Only a plain web address: it is shown as a link to people who did not write it."""
    try:
        parts = urlsplit(value)
        ok = parts.scheme in ("http", "https") and bool(parts.hostname) and "@" not in parts.netloc
    except ValueError:
        ok = False
    if not ok or " " in value:
        raise ValueError("must be an http(s) address without a user name or password")
    return value


ShortText = Annotated[str, Field(min_length=1, max_length=200), AfterValidator(_one_line)]
"""One line of printable text."""


def _tracker_word(value: str) -> str:
    if not value.strip() or any(not c.isprintable() for c in value):
        raise ValueError("expected one line of printable text that is not blank")
    return value


TrackerPriority = Annotated[str, Field(min_length=1, max_length=64), AfterValidator(_tracker_word)]
"""The tracker's own priority word, such as ``P1`` or ``High``; kept exactly as given."""


class TicketSource(BaseModel):
    """Where a ticket came from. torca stores and shows it and never interprets it.

    ``external_ref``, not this, keeps a ticket unique. The words are the other tracker's own.
    """

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True, hide_input_in_errors=True)

    system: ShortText | None = Field(
        default=None, description="The kind of tracker, such as 'github'."
    )
    id: ShortText | None = Field(
        default=None, description="The tracker's own id, which survives a rename."
    )
    key: ShortText | None = Field(default=None, description="The key people use, such as 'APP-12'.")
    type: ShortText | None = Field(
        default=None, description="The tracker's own word, such as 'task' or 'bug'."
    )
    parent: ShortText | None = Field(default=None, description="The key of the item's parent.")
    url: Annotated[str, Field(max_length=2000), AfterValidator(_web_url)] | None = Field(
        default=None, description="A link to the item (http or https)."
    )
    rev: ShortText | None = Field(
        default=None, description="The version of the item's text that the ticket holds."
    )

    def __bool__(self) -> bool:
        """Whether it says anything."""
        return any(value is not None for value in self.__dict__.values())


def queue_key(
    priority: int, place: int, created_at: datetime, item_id: str | int
) -> tuple[int, int, datetime, tuple[int, int | str]]:
    """The order of the line of items: priority (highest first), place, age, then id.

    The same as :data:`torca.store.TICKET_ORDER`. An id of digits sorts as a number, as the
    store does.
    """
    text = str(item_id)
    number: tuple[int, int | str] = (0, int(text)) if text.isdigit() else (1, text)
    return (-priority, place, created_at, number)


class WorkItem(BaseModel):
    """One item as a tracker reports it (SPEC §4.1, with the Release 1 additions of R31)."""

    ref: ItemRef
    external_ref: str | None = None
    repo: str | None = None
    project: str
    title: str
    body: str = ""
    url: str | None = None
    labels: list[str] = Field(default_factory=list)
    priority: int = Field(default=50, ge=0, le=100)
    created_at: datetime
    updated_at: datetime
    runs: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    infra_failures: int = Field(default=0, ge=0)
    state: ItemState = ItemState.READY
    start_ref: str | None = None
    push_to: str | None = None
    #: The base branch the ticket or its queue names, or that it kept since it was first claimed;
    #: ``None`` leaves it to the project (:func:`torca.bases.item_base`).
    base: str | None = None
    #: Where ``base`` came from: ``ticket`` or ``queue:<name>``.
    base_source: str | None = None
    #: ``base`` was resolved when the ticket was first claimed and stays.
    base_kept: bool = False
    #: What the ticket delivers, and the ref a report or review looks at (``None``: the default).
    delivers: Delivers = Delivers.CHANGE
    from_ref: str | None = None
    overrides: TicketOverrides = Field(default_factory=TicketOverrides)
    #: A hint of what the ticket changes, not a limit on what the agent may edit.
    touches: Touches = Field(default_factory=list)
    source: TicketSource | None = None
    #: The place among items of the same priority (``torca ticket move``); lowest goes first.
    place: int = 0
    extra: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _same_external_ref(self) -> Self:
        """Keep ``external_ref`` and ``ref.external_ref`` in step: fill one from the other."""
        mine, refs = self.external_ref, self.ref.external_ref
        if mine is not None and refs is not None and mine != refs:
            raise ValueError(f"external_ref {mine!r} differs from ref.external_ref {refs!r}")
        if mine is None and refs is not None:
            self.external_ref = refs
        elif refs is None and mine is not None:
            self.ref = self.ref.model_copy(update={"external_ref": mine})
        return self

    @property
    def next_run(self) -> int:
        """The run number the next claim uses."""
        return self.runs + 1


class ClaimResult(BaseModel):
    """Answer of ``TrackerAdapter.claim`` (SPEC §5.1)."""

    model_config = ConfigDict(frozen=True)

    ok: bool
    reason: str = ""


# ---------------------------------------------------------------------------------------- pauses

PauseKind = Literal["all", "repo", "host", "runner", "account", "queue"]
_PAUSE_KINDS: tuple[PauseKind, ...] = ("all", "repo", "host", "runner", "account", "queue")
_OLD_REPO_KIND = "project"
"""The form of a repository scope before ``repo:``; accepted on input, and the one workers that
do not know ``repo:`` read (:data:`torca.contracts.pauses.WIRE_REPO_KIND`)."""
_SCOPE_VALUE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/@-]*")
_ACCOUNT_VALUE = re.compile(r"[^/]+/[^/]+")


@dataclass(frozen=True, slots=True)
class PauseScope:
    """What a pause covers.

    Forms: ``all``, ``repo:<r>`` (``project:<r>`` is accepted and read as ``repo:<r>``),
    ``host:<h>``, ``runner:<r>``,
    ``account:<provider>/<label>`` (a quota account shared by the runners that name it) and
    ``queue:<id>`` (a ticket queue, ``docs/ticket-queues.md``; a person may name the queue, the
    pause commands store its id). Queue pauses are kept apart from the others in the envelope
    (:class:`torca.contracts.pauses.PausesEnvelope`), so workers that do not know them never see
    them.
    """

    kind: PauseKind
    value: str | None = None

    def __post_init__(self) -> None:
        if self.kind == _OLD_REPO_KIND:  # the old kind, given as a value: the same scope
            object.__setattr__(self, "kind", "repo")

    @classmethod
    def parse(cls, text: str) -> PauseScope:
        """Parse a scope string; raise ``ValueError`` for any other form."""
        text = text.strip()
        if text == "all":
            return cls("all")
        kind, sep, value = text.partition(":")
        if kind == _OLD_REPO_KIND:
            kind = "repo"
        if not sep or kind == "all":
            raise ValueError(f"invalid pause scope {text!r}: expected {_scope_forms()}")
        for known in _PAUSE_KINDS:
            if kind == known:
                if not _SCOPE_VALUE.fullmatch(value):
                    raise ValueError(f"invalid pause scope {text!r}: bad {kind} name")
                if known == "account" and not _ACCOUNT_VALUE.fullmatch(value):
                    raise ValueError(
                        f"invalid pause scope {text!r}: expected account:<provider>/<label>"
                    )
                return cls(known, value)
        raise ValueError(f"unknown pause scope {text!r}: expected {_scope_forms()}")

    def __str__(self) -> str:
        return self.kind if self.value is None else f"{self.kind}:{self.value}"


def _scope_forms() -> str:
    return "all, repo:<r>, host:<h>, runner:<r>, account:<provider>/<label> or queue:<q>"


def _parse_scope(value: object) -> PauseScope:
    if isinstance(value, PauseScope):
        return value
    if isinstance(value, str):
        return PauseScope.parse(value)
    raise ValueError("pause scope must be a string")


PauseScopeField = Annotated[
    PauseScope,
    PlainValidator(_parse_scope),
    PlainSerializer(str, return_type=str),
    WithJsonSchema({"type": "string"}),
]
"""A :class:`PauseScope` that reads and writes as its string form."""


class PauseReason(StrEnum):
    """Why a pause exists (SPEC §4.8)."""

    QUOTA = "quota"
    BILLING = "billing"
    AUTH = "auth"
    BUDGET = "budget"
    MANUAL = "manual"
    TRACKER_DOWN = "tracker_down"
    FORGE_DOWN = "forge_down"


class Pause(BaseModel):
    """One pause (SPEC §4.8). Stored in the ``torca.pauses/1`` envelope."""

    model_config = ConfigDict(extra="ignore")

    scope: PauseScopeField
    reason: PauseReason
    since: datetime
    until: datetime | None = None
    set_by: str
    auto_resume: bool = False
    note: str = ""
    changed_at: datetime | None = Field(default=None, exclude_if=lambda v: v is None)
    """When the last pause of the same scope was merged into this one (:func:`torca.pauses.merge`);
    None: never merged. Also set on a new pause whose ``since`` is not later than the mark of the
    one before it (the clock did not move on). Left out of the envelope while
    None, so an envelope that was never merged is written as before; a reader
    that does not know it ignores it (SPEC §4 rule 2)."""

    @property
    def mark(self) -> datetime:
        """What a resume compares with ``expect.pause_changed_at``: ``changed_at``, else ``since``.

        It changes with every pause merged in, and a pause set again after a resume (or after it
        ran out) has a new ``since``, so a mark is never given to another pause of the scope.
        """
        return self.changed_at or self.since

    def active_at(self, now: datetime) -> bool:
        """True if the pause holds at ``now`` (``until`` null means until a manual resume)."""
        return self.since <= now and (self.until is None or now < self.until)


# --------------------------------------------------------------------------------------- helpers

_SLUG_MAX = 40
_UNSAFE = re.compile(r"[^a-z0-9]+")
_ID_UNSAFE = re.compile(r"[^A-Za-z0-9_-]+")
_PREFIX = re.compile(r"[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")


def job_key(installation: str, tracker: str, id: str, run: int) -> str:
    """The job key ``torca:<installation>:<tracker>:<id>:r<run>`` (SPEC §4.2).

    It is also the Prefect idempotency key of the job run.
    """
    if not installation or not tracker or not id:
        raise ValueError("installation, tracker and id must not be empty")
    if ":" in installation or ":" in tracker:
        raise ValueError("installation and tracker must not contain ':'")
    if run < 1:
        raise ValueError(f"run must be 1 or more, got {run}")
    return f"torca:{installation}:{tracker}:{id}:r{run}"


def slugify(title: str, max_len: int = _SLUG_MAX) -> str:
    """Title to ``[a-z0-9-]``, at most ``max_len`` characters; accents folded, the rest dashed."""
    ascii_title = unicodedata.normalize("NFKD", title).encode("ascii", "ignore").decode("ascii")
    slug = _UNSAFE.sub("-", ascii_title.lower()).strip("-")
    return slug[:max_len].rstrip("-")


def _safe_id(id: str) -> str:
    safe = _ID_UNSAFE.sub("-", id).strip("-")
    if safe == id:
        return safe
    # Changed ids get a short hash of the raw id, so that `a/b` and `a-b` never share a branch.
    digest = hashlib.sha256(id.encode("utf-8")).hexdigest()[:8]
    return f"{safe}-{digest}" if safe else digest


_TITLE_FIELD = re.compile(r"\{(title|source_key)\}")


def ticket_title(template: str, title: str, source: TicketSource | None) -> str:
    """``template`` with ``{title}`` and ``{source_key}`` filled in, in one pass.

    A ticket without a source key gives its plain title when the template asks for one.
    """
    key = source.key if source else None
    if key is None and "{source_key}" in template:
        return title
    values = {"title": title, "source_key": key or ""}
    return _TITLE_FIELD.sub(lambda match: values[match[1]], template)


def branch_name(prefix: str, id: str, title: str, run: int) -> str:
    """The result branch ``<prefix>/<id>-<slug>/r<run>`` (SPEC §4.2, R30).

    The slug is the title lower-cased to ``[a-z0-9-]`` (at most 40 characters); a title with no
    usable character gives ``<prefix>/<id>/r<run>``. An id with characters unsafe in a git ref is
    dashed and gets a short hash of the raw id.
    """
    if not _PREFIX.fullmatch(prefix):
        raise ValueError(f"invalid branch prefix {prefix!r}")
    if not id:
        raise ValueError("id must not be empty")
    if run < 1:
        raise ValueError(f"run must be 1 or more, got {run}")
    slug = slugify(title)
    head = f"{_safe_id(id)}-{slug}" if slug else _safe_id(id)
    return f"{prefix}/{head}/r{run}"
