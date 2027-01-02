"""``torca ticket``: add, list, show, approve, cancel and requeue torca tickets.

The tickets are in the Bridge store, so these functions run on the Bridge. Only ``show`` and
``cancel`` talk to Prefect, and only for a ticket that has had a run.
"""

import contextlib
import getpass
import json
import socket
import sqlite3
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, Protocol, Self
from urllib.parse import urlsplit, urlunsplit

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    TypeAdapter,
    ValidationError,
    model_serializer,
    model_validator,
)

from torca import auto_queue, prefect_io, queue_store, repo_store
from torca.bases import check_base, shown_base, ticket_base
from torca.bridge import prefect_home as bridge_prefect_home
from torca.config.load import load_config
from torca.config.resolve import ResolveError, project_for, required_sections, resolved_choice
from torca.config.schema import PrefectConfig, TorcaConfig
from torca.contracts.hostreport import HostReport
from torca.contracts.pauses import PausesEnvelope
from torca.control import ControlError, NotFound, ViewModel
from torca.core.report import changed_files
from torca.core.work_stuck import hold_up
from torca.model import (
    ItemState,
    ShortText,
    TicketOverrides,
    TicketSource,
    Touches,
    TrackerPriority,
)
from torca.paths import data_dir, installation_id, state_dir
from torca.plugins import ItemRef, TrackerError, TrackerUnavailable
from torca.promote import PROMOTED_EVENT
from torca.queue_spec import NEW, QueueRef, QueueSpec
from torca.redact import redact, redact_model
from torca.store import Store, StoreError, Ticket, TicketEvent, WaitReasonRow
from torca.tracker_priority import tracker_value
from torca.trackers.tickets import TicketsTracker, tracker_name

#: Budget of one Prefect call for ``show``, which works without the server.
_SHOW_TIMEOUT_S = 5.0


class TicketError(Exception):
    """A ticket command that failed (exit 1)."""


class UnknownChoice(TicketError):
    """A value or setting torca does not take (exit 2)."""


class Stale(TicketError):
    """What the caller saw of a ticket is no longer true (a web request's ``expect`` or digest)."""


#: Called with the ticket as read inside the transaction that changes it; raises :class:`Stale`
#: when the change must not be made. A web request checks what the person saw with it.
Guard = Callable[["Ticket"], None]


def _signed(who: str, request_id: str | None) -> str:
    """``who`` for a ticket event body, with the web request id when there is one."""
    return who if request_id is None else f"{who} (request {request_id})"


def _who_data(who: str, request_id: str | None) -> dict[str, Any]:
    data: dict[str, Any] = {"by": who}
    if request_id is not None:
        data["request_id"] = request_id
    return data


# --------------------------------------------------------------------------------------- input


def _filled(value: str) -> str:
    if not value.strip():
        raise ValueError("must not be empty")
    return value


def _git_ref(value: str) -> str:
    # The value reaches git on a worker: never something that reads as an option.
    if not value or value.startswith("-") or any(c.isspace() or not c.isprintable() for c in value):
        raise ValueError("expected a branch name without spaces that does not start with '-'")
    return value


Filled = Annotated[str, AfterValidator(_filled)]
#: A place to start from or push to: a branch, and for ``start_ref`` also a tag or any revision.
GitRef = Annotated[str, AfterValidator(_git_ref)]
#: A base is a branch name only (:func:`torca.bases.check_base`).
BaseRef = Annotated[str, AfterValidator(check_base)]
#: A limit of a job: a whole number above zero.
Positive = Annotated[int, Field(gt=0)]
_TRACKER_WORD: TypeAdapter[str] = TypeAdapter(TrackerPriority)


DeliversWord = Literal["change", "report", "review"]
DELIVERS_HELP = (
    "What the ticket delivers: `change` (default: a pull request), `report` (a written answer) or "
    "`review` (an answer with a pass or block verdict). A report or review changes nothing."
)
AFTER_REVIEW_HELP = (
    "Review tickets that must say PASS before this one starts (ids, or `ref:<external_ref>`); a "
    "review that said BLOCK keeps it waiting. Each is also a prerequisite in `after`. Only a "
    "ticket that delivers a `review` can be named."
)
REPEATS_HELP = (
    "The review this review repeats (an id, or `ref:<external_ref>`; in a story file also a ref): "
    "a ticket that waits for a PASS of that review waits for the newest review that repeats it "
    "instead, so a new review replaces an older one without editing what waits. Only for "
    "`delivers: review`; the named ticket must be a review of the same repository."
)
FROM_REF_HELP = "The base of the range a report or review reads: from_ref..start_ref."


def check_delivery(
    delivers: str | None,
    from_ref: str | None,
    push_to: str | None,
    touches: Sequence[str] | None,
    repeats: int | str | None = None,
) -> None:
    """Refuse the mixes that make no sense, with the reason."""
    if repeats is not None and delivers != "review":
        raise ValueError(
            f"repeats with delivers {delivers or 'change'}: only a review can repeat a review"
        )
    if delivers in ("report", "review"):
        if push_to is not None:
            raise ValueError(f"push_to with delivers {delivers}: a {delivers} changes nothing")
        if touches:
            raise ValueError(f"touches with delivers {delivers}: a {delivers} changes nothing")
    elif from_ref is not None:
        raise ValueError(
            "from_ref with delivers change: only a report or review reads a range of commits"
        )


class LineInput(BaseModel):
    """One line of ``ticket add --json -``. ``repo`` is the name of a configured project."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    title: Filled
    #: The name of a known repository, or an address (https://host/owner/name, git@host:owner/name,
    #: owner/name): an unknown address is registered with the ticket.
    repo: Filled
    #: The publisher of a repository registered by this ticket, when more than one could serve it.
    publisher: Filled | None = None
    body: str | None = None
    priority: Annotated[int, Field(ge=0, le=100)] | None = None
    #: The tracker's own priority word. Without ``priority`` the ticket follows it through the
    #: project's ``tracker_priorities``; with it, the given ``priority`` stands.
    tracker_priority: TrackerPriority | None = None
    model: Filled | None = None
    timeout_s: Positive | None = None
    max_turns: Positive | None = None
    #: Tiers and sizes left torca; a ticket that names one is refused, with a
    #: message that names ``model``. The fields stay so that the refusal is that message.
    tier: Filled | None = None
    size: Filled | None = None
    labels: list[Filled] | None = None
    touches: Touches | None = None
    external_ref: Filled | None = None
    #: Ticket ids (integers) and external refs (strings).
    after: list[int | str] | None = None
    #: Review tickets that must say PASS (the same shape as ``after``); each is also in ``after``.
    after_pass: list[int | str] | None = Field(default=None, description=AFTER_REVIEW_HELP)
    start_ref: GitRef | None = None
    push_to: GitRef | None = None
    #: What the ticket delivers, and the base of the range a report or review reads.
    delivers: DeliversWord | None = Field(default=None, description=DELIVERS_HELP)
    from_ref: GitRef | None = Field(default=None, description=FROM_REF_HELP)
    #: The review a review repeats (an id, or the external ref of the ticket).
    repeats: int | str | None = Field(default=None, description=REPEATS_HELP)
    #: The branch the job clones from and its pull request targets; else the queue's, else the
    #: project's ``base_branch``.
    base: BaseRef | None = None
    #: Create the ticket ``held``: it does not run until it is approved.
    held: bool | None = None
    #: Where the ticket came from; ``external_ref`` alone keeps it unique.
    source: TicketSource | None = None
    #: The named set the ticket belongs to, such as a story, and its release.
    group: ShortText | None = None
    release: ShortText | None = None
    #: The queue the ticket is put in: a name, or an object that also gives the details to make
    #: the queue with when it is missing. An existing queue is never changed.
    queue: QueueRef = None

    @model_validator(mode="after")
    def _delivery(self) -> Self:
        check_delivery(self.delivers, self.from_ref, self.push_to, self.touches, self.repeats)
        return self


class NewTicket(LineInput):
    """What ``ticket add TITLE`` takes: a line's keys and the route."""

    route: Filled | None = None


def _problems(error: ValidationError) -> str:
    """The problems without the input values, which may hold secrets."""
    return "; ".join(
        f"{'.'.join(str(part) for part in e['loc']) or 'ticket'}: {e['msg']}"
        for e in error.errors(include_url=False, include_input=False)
    )


def parse_ticket(values: dict[str, Any]) -> NewTicket:
    """Check the values given on the command line."""
    try:
        return NewTicket.model_validate(values)
    except ValidationError as error:
        raise TicketError(_problems(error)) from None


# --------------------------------------------------------------------------------------- views


class QueueUse(ViewModel):
    """A queue a call used: ``created`` says it was made by the call; ``settings_kept`` that
    details were given for a queue that already existed and were not applied."""

    name: str
    created: bool
    settings_kept: bool = False

    @model_serializer(mode="wrap")
    def _terse(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        if not self.settings_kept:
            out.pop("settings_kept", None)
        return out


class AddView(ViewModel):
    """The result of ``ticket add``. ``created`` is False when ``external_ref`` already existed."""

    id: int
    created: bool
    #: For an existing ``external_ref``: the tracker priority given was new and was stored.
    tracker_changed: bool = False
    #: The name of the queue the ticket was given with ``queue``; left out without one.
    queue: str | None = None
    #: The queue the call used; left out without ``queue`` or for a ticket that existed.
    queues: list[QueueUse] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def _terse(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        if self.queue is None:
            out.pop("queue", None)
        if not self.queues:
            out.pop("queues", None)
        return out


class LineResult(ViewModel):
    """The result of one input line: ``id`` and ``created``, or ``error``."""

    line: int
    id: int | None = None
    created: bool | None = None
    #: The ticket's queue, when the line named one.
    queue: str | None = None
    error: str | None = None


class LinesQueues(ViewModel):
    """The last line of ``ticket add --json -`` when any line named a queue: the queues the call
    used, once each."""

    queues: list[QueueUse]


class TicketView(ViewModel):
    """One ticket in ``ticket list``."""

    id: int
    state: ItemState
    title: str
    project: str
    priority: int
    #: The tier and size of a ticket made before they left torca; ignored (``ticket show`` says so).
    tier: str | None
    size: str | None
    runs: int
    attempts: int
    external_ref: str | None
    source: TicketSource | None
    group: str | None
    release: str | None
    after: list[int]
    after_pass: list[int] = Field(default_factory=list)
    #: The review this review repeats, and the reviews that repeat it (directly).
    repeats: int | None = None
    repeated_by: list[int] = Field(default_factory=list)
    branch: str | None
    pr_url: str | None
    cost_usd: float | None
    flags: list[str]
    created_at: datetime
    updated_at: datetime
    #: The tracker's own priority word, ``None`` when it gave none (docs/ticket-queues.md).
    tracker_priority: str | None = None
    #: ``priority`` follows the project's ``tracker_priorities`` map; False once a person set it.
    follows_tracker: bool = False
    #: The ticket's queue and, for a ``held`` or ``ready`` ticket, its place in that queue's line
    #: from 1 (what ``ticket move`` changes); ``None`` for the others.
    queue: str | None = None
    queue_place: int | None = None
    #: ``priority`` is not what the map gives for ``tracker_priority``; ``None`` without one.
    tracker_differs: bool | None = None
    #: The base branch the ticket names itself; ``None`` leaves it to its queue and project.
    base: str | None = None
    #: What the ticket delivers (``change``, ``report`` or ``review``) and, once a review
    #: decided, its verdict (``pass`` or ``block``).
    delivers: str = "change"
    verdict: str | None = None


class TicketListView(ViewModel):
    tickets: list[TicketView]


class PromotionView(ViewModel):
    """One ``item.promoted`` event: who pushed the result branch to GitHub, and its PR."""

    at: datetime
    source: str
    mode: str
    branch: str | None
    pr_url: str | None


class ReportView(ViewModel):
    """The latest report of a ticket: what a report or review job answered."""

    text: str
    #: The commit that was read, and the ref it was read from.
    commit: str | None
    from_ref: str | None
    #: The text was cut at 8 KB.
    truncated: bool
    run: int
    at: datetime


class FlagView(ViewModel):
    """One flag of ``ticket show`` and the run it belongs to."""

    #: The run the store records for the flag; ``None`` when it does not.
    run: int | None
    text: str
    #: No newer run recorded a result since (or the flag's run is not known).
    current: bool


class TicketDetailView(TicketView):
    """``ticket show``. ``flags`` holds every flag line the ticket ever got; ``flags_by_run``
    the same flags, current ones first, each with its run."""

    flags_by_run: list[FlagView] = Field(default_factory=list)

    body: str
    labels: list[str]
    touches: list[str]
    infra_failures: int
    start_ref: str | None
    from_ref: str | None = None
    push_to: str | None
    overrides: TicketOverrides
    created_by: str
    summary: str | None
    run_url: str | None
    run_state: str | None
    #: Why a ``ready`` ticket waits: the text the last intake pass stored (``docs/queues.md``),
    #: else, before any pass, the pause that holds it, such as ``project paused``.
    waiting: str | None
    #: The stored reason's code and arguments, when it began, and when the intake pass
    #: that found it ran (an old time means the passes stopped, e.g. the tracker was down).
    waiting_code: str | None = None
    waiting_args: dict[str, Any] | None = None
    waiting_since: datetime | None = None
    waiting_checked_at: datetime | None = None
    #: The ticket that holds up a ``ready`` one that waits, directly or through others, for a
    #: ticket that needs a person (``blocked``, ``cancelled``, ``held``; WORK-STUCK).
    held_up_by: int | None = None
    #: The name of the ticket's queue (``docs/ticket-queues.md``); ``None`` before the Bridge
    #: made the queues.
    queue: str | None = None
    #: The base branch its job uses and where that came from: ``ticket``, ``queue:<name>`` or
    #: ``project``; ``base_kept``: it was resolved when the ticket was first claimed.
    resolved_base: str | None = None
    base_source: str | None = None
    base_kept: bool = False
    #: Why the run could not be looked up.
    run_error: str | None
    #: The files the latest reported run changed; see ``JobResult.changed_files``.
    changed_files: list[str]
    #: ``resolved_choice`` of the ticket, or ``{"error": ...}`` when it cannot resolve.
    resolved: dict[str, Any]
    #: Every promote of the ticket's result branches, oldest first.
    promotions: list[PromotionView]
    #: ``urgent``, ``high``, ``normal`` or ``low`` (see :func:`band`).
    band: str
    #: Who last set the priority or place (``ticket set``, ``ticket move``), and when.
    priority_set_by: str | None
    priority_set_at: datetime | None
    #: The latest report, ``None`` when there is none.
    report: ReportView | None = None


class CancelView(ViewModel):
    id: int
    state: ItemState
    cancelled_runs: list[str]
    pr_url: str | None = None
    """The ticket's pull request, which ``cancel`` leaves open with its branch."""


class RequeueView(ViewModel):
    id: int
    state: ItemState


class SkippedView(ViewModel):
    """A ticket that ``ticket approve`` left alone, and why."""

    id: int
    reason: str


class ApproveView(ViewModel):
    approved: list[int]
    skipped: list[SkippedView]
    #: Ready already, so nothing to do. Not in the command's JSON, which lists them as skipped.
    unchanged: list[int] = Field(default_factory=list, exclude=True)


class ApprovalPlanView(ViewModel):
    """What ``ticket approve`` would do: the ``held`` tickets and the ones it would skip."""

    held: list[TicketView]
    skipped: list[SkippedView]


# ------------------------------------------------------------------------------------- context


class JobRuns(Protocol):
    """The part of :mod:`torca.prefect_io` used here."""

    def find_runs(
        self, tags: Iterable[str], states: Iterable[prefect_io.StateType] | None = None
    ) -> list[prefect_io.RunInfo]: ...

    def get_run(self, run_id: str) -> prefect_io.RunInfo: ...

    def cancel_run(self, run_id: str, message: str = ...) -> bool: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def read_host_reports(self) -> dict[str, HostReport]: ...


def connect(config: TorcaConfig, timeout_s: float = prefect_io.DEFAULT_TIMEOUT_S) -> JobRuns:
    """Point :mod:`torca.prefect_io` at the configured server, with torca's own Prefect home."""
    prefect_io.configure(
        config.prefect.api_url,
        bridge_prefect_home(config),
        timeout_s=timeout_s,
        state_dir=state_dir(config.bridge.state_dir),
        installation=config.bridge.installation,
    )
    return prefect_io


@dataclass(frozen=True)
class _Context:
    config: TorcaConfig
    store: Store
    tracker: TicketsTracker


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except (TrackerError, TrackerUnavailable, StoreError, sqlite3.Error, OSError) as error:
        raise TicketError(str(error)) from error
    except prefect_io.PrefectUnavailable:
        raise  # exit 3
    except prefect_io.PrefectError as error:
        raise TicketError(str(error)) from error


def _is_address(text: str) -> bool:
    """Does ``text`` look like a repository address rather than the name of a repository?"""
    return "/" in text or "@" in text or "://" in text


def _open(config_path: str | None) -> _Context:
    config = load_config(config_path)
    with _errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        repo_store.ensure_imported(store, config, actor=_creator())
    return _Context(
        config, store, TicketsTracker(tracker_name(config), store=store, torca_config=config)
    )


def _require(ctx: _Context, ticket_id: int) -> Ticket:
    ticket = ctx.store.get_ticket(ticket_id) if 0 < ticket_id < 2**63 else None
    if ticket is None:
        raise NotFound(f"no ticket {ticket_id}")
    return ticket


def _ref(ctx: _Context, ticket_id: int) -> ItemRef:
    return ItemRef(tracker=ctx.tracker.name, id=str(ticket_id))


def _creator() -> str:
    try:
        user = getpass.getuser()
    except (OSError, KeyError):
        user = "unknown"
    return f"cli:{user}@{socket.gethostname()}"


# ----------------------------------------------------------------------------------------- add


def _refuse_removed(ticket: LineInput) -> None:
    """A new ticket cannot name a tier or a size: they left torca."""
    named = [name for name in ("tier", "size") if getattr(ticket, name, None) is not None]
    if named:
        raise UnknownChoice(
            f"{' and '.join(named)} {'is' if len(named) == 1 else 'are'} no longer part of torca: "
            "name the `model` of the ticket instead (or leave it out for the project's model)"
        )


def _add(
    ctx: _Context,
    ticket: LineInput,
    *,
    created_by: str | None = None,
    made: set[str] | None = None,
    fresh: auto_queue.NewQueue | None = None,
) -> AddView:
    """Add one ticket; all of it or nothing. ``created_by`` unset means the CLI user. ``fresh``
    is the one new queue of a call, for tickets that say ``queue: new`` or name none."""
    address = None
    if ticket.repo not in ctx.config.projects:
        if not _is_address(ticket.repo):
            raise NotFound(
                f'no repository "{redact(ticket.repo)}": give the name of a known repository '
                "or its address (https://example.org/owner/name, or owner/name)"
            )
        address = ticket.repo
    route = ticket.route if isinstance(ticket, NewTicket) else None
    if route is not None and route not in ctx.config.routes:
        raise NotFound(f'no route "{route}" in the configuration')
    _refuse_removed(ticket)
    # An explicit priority stands as before; a ticket without one follows the tracker, also when
    # the tracker's first word comes later.
    if ticket.priority is not None:
        priority = ticket.priority
    elif ticket.tracker_priority is not None:
        priority = tracker_value(ctx.config, ticket.repo, ticket.tracker_priority)
    else:
        priority = 50
    spec = ticket.queue
    now = ctx.store.clock()
    drawn: auto_queue.NewQueue | None = None
    try:
        with ctx.store.transaction() as db:
            if address is not None:
                # A ticket is enough: an unknown address is registered in this transaction, so the
                # ticket and the repository are made together or not at all.
                name, _made = repo_store.register_in(
                    db,
                    ctx.config,
                    address,
                    actor=created_by or _creator(),
                    at=now,
                    publisher=ticket.publisher,
                )
                ticket = ticket.model_copy(update={"repo": name})
                found = repo_store.profile(db, name)
                if found is not None:
                    ctx.config.projects[name] = found
            row, created = _insert_ticket(ctx, ticket, db, priority, route, created_by)
            used: list[QueueUse] = []
            if spec is None and created and queue_store.person_queue_in(db, ticket.repo) is None:
                # No queue named: the call gets one new queue (QUEUE-NO-DEFAULT); a repository
                # a person gave a queue keeps its tickets there.
                spec = QueueSpec(name=NEW)
            if spec is not None and created:
                generated = spec.is_new
                if spec.is_new:
                    drawn = fresh or auto_queue.NewQueue()
                    try:
                        spec = drawn.resolve(db, spec, now)
                    except queue_store.QueueConflict as error:
                        raise TicketError(str(error)) from None
                # The queue is made and the ticket assigned in the transaction of the ticket: when
                # either is refused, neither is left.
                hand = queue_store.hand_over_in(
                    db,
                    row.id,
                    spec,
                    now=now,
                    actor=created_by or _creator(),
                    made=made if made is not None else (),
                    generated=generated,
                )
                used = [
                    QueueUse(
                        name=hand.queue.name, created=hand.created, settings_kept=hand.settings_kept
                    )
                ]
                queue_name: str | None = hand.queue.name
                if hand.created and made is not None:
                    made.add(hand.queue.id)
            else:
                # The ticket exists, or its repository has a queue a person gave it.
                queue_name = _queue_name(ctx, row)
                if created and queue_name is not None:
                    used = [QueueUse(name=queue_name, created=False)]
    except BaseException:
        if drawn is not None:
            drawn.forget()
        raise
    if drawn is not None:
        drawn.confirm()
    word = ticket.tracker_priority
    if created or word is None or word == row.tracker_priority:
        return AddView(id=row.id, created=created, queue=queue_name, queues=used)
    # The ticket exists: a tracker that sends it again with a new priority word (the update path).
    change = _tracker_change(ctx, row.id, word, created_by or _creator())
    return AddView(
        id=row.id, created=False, tracker_changed=change.changed, queue=queue_name, queues=used
    )


def _queue_name(ctx: _Context, ticket: Ticket) -> str | None:
    """The queue an existing ticket is in now; ``None`` before the Bridge made its queues."""
    try:
        return queue_store.queue_of_ticket(ctx.store, ticket, ctx.config).name
    except queue_store.QueueNotFound:
        return None


def _insert_ticket(
    ctx: _Context,
    ticket: LineInput,
    db: sqlite3.Connection,
    priority: int,
    route: str | None,
    created_by: str | None,
) -> tuple[Ticket, bool]:
    return ctx.store.add_ticket(
        db=db,
        project=ticket.repo,
        title=ticket.title,
        created_by=created_by or _creator(),
        body=ticket.body or "",
        labels=ticket.labels or (),
        touches=ticket.touches or (),
        priority=priority,
        tracker_priority=ticket.tracker_priority,
        follows_tracker=ticket.priority is None,
        external_ref=ticket.external_ref,
        start_ref=ticket.start_ref,
        push_to=ticket.push_to,
        delivers=ticket.delivers or "change",
        from_ref=ticket.from_ref,
        base=ticket.base,
        source=ticket.source,
        group=ticket.group,
        release=ticket.release,
        after=ticket.after or (),
        after_pass=ticket.after_pass or (),
        repeats=ticket.repeats,
        state=ItemState.HELD if ticket.held else ItemState.READY,
        overrides=TicketOverrides(
            model=ticket.model,
            timeout_s=ticket.timeout_s,
            max_turns=ticket.max_turns,
            route=route,
        ),
    )


def add(config_path: str | None, ticket: NewTicket) -> AddView:
    """Add a ticket. An existing ``external_ref`` returns that ticket unchanged."""
    ctx = _open(config_path)
    with _errors():
        try:
            return _add(ctx, ticket)
        except ValueError as error:  # unknown prerequisite, cycle
            raise TicketError(str(error)) from error


def add_lines(
    config_path: str | None, lines: Iterable[bytes], *, default_repo: str | None = None
) -> Iterator[LineResult | LinesQueues]:
    """Add one ticket per JSON line, in order; blank lines are skipped.

    A line that names a failed earlier line in ``after`` fails too, so a partial chain is never
    queued.

    When the call added a ticket or named a queue, the last result is a :class:`LinesQueues`: the
    queues the call used, once each.
    """
    ctx = _open(config_path)
    made: set[str] = set()
    fresh = auto_queue.NewQueue()  # the one new queue of the call
    used: dict[str, QueueUse] = {}
    failed: dict[str, int] = {}  # external_ref of a failed line -> its number
    added: set[str] = set()
    for number, raw in enumerate(lines, start=1):
        if not raw.strip():
            continue
        ref: str | None = None
        try:
            data = json.loads(raw.decode("utf-8-sig"))
            if not isinstance(data, dict):
                raise TicketError("expected a JSON object")
            given = data.get("external_ref")
            ref = given if isinstance(given, str) else None
            if default_repo is not None and "repo" not in data:
                data["repo"] = default_repo  # the origin of the caller's checkout
            ticket = LineInput.model_validate(data)
            for wanted in (*(ticket.after or ()), *(ticket.after_pass or ())):
                if isinstance(wanted, str) and wanted in failed:
                    raise TicketError(f"prerequisite line {failed[wanted]} failed")
            with _errors():
                view = _add(ctx, ticket, made=made, fresh=fresh)
        except ValidationError as error:
            message = _problems(error)
        except (ControlError, TicketError, ValueError, RecursionError) as error:
            message = str(error)
        else:
            if ref is not None:
                added.add(ref)
                failed.pop(ref, None)
            for use in view.queues:
                before = used.get(use.name)
                used[use.name] = QueueUse(
                    name=use.name,
                    created=use.created or (before is not None and before.created),
                    settings_kept=use.settings_kept
                    or (before is not None and before.settings_kept),
                )
            yield LineResult(line=number, id=view.id, created=view.created, queue=view.queue)
            continue
        if ref is not None and ref not in added:
            failed[ref] = number
        yield LineResult(line=number, error=redact(message))
    if used:
        yield LinesQueues(queues=list(used.values()))


# ---------------------------------------------------------------------------------------- edit


class EditInput(BaseModel):
    """What ``ticket edit`` changes; a field left out stays. One line of ``ticket edit --json -``
    also has ``id``. ``touches`` and ``after`` replace the list (``"none"`` or ``[]`` clears it);
    ``base`` ``"none"`` or ``null`` clears it."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    id: Annotated[int, Field(ge=1, lt=2**63)] | None = None
    title: Filled | None = None
    body: str | None = None
    touches: Touches | Literal["none"] | None = None
    after: list[int | str] | Literal["none"] | None = None
    after_pass: list[int | str] | Literal["none"] | None = Field(
        default=None, description=AFTER_REVIEW_HELP + " Replaces the list; `none` clears it."
    )
    model: Filled | None = None
    queue: Filled | None = None
    base: BaseRef | Literal["none"] | None = None
    delivers: DeliversWord | None = Field(default=None, description=DELIVERS_HELP)
    from_ref: GitRef | Literal["none"] | None = Field(
        default=None, description=FROM_REF_HELP + " `none` clears it."
    )

    @property
    def given(self) -> set[str]:
        """The fields the caller named (``base: null`` counts: it clears)."""
        return self.model_fields_set - {"id"}


class EditView(ViewModel):
    """The result of ``ticket edit``. ``changes`` has, per changed field, ``old`` and ``new``; for
    ``body`` only ``old_length`` and ``new_length``. Empty (and ``changed`` False) when the
    ticket already had every value."""

    id: int
    changed: bool
    changes: dict[str, dict[str, Any]] = Field(default_factory=dict)


class EditLineResult(ViewModel):
    """The result of one line of ``ticket edit --json -``."""

    line: int
    id: int | None = None
    changed: bool | None = None
    changes: dict[str, dict[str, Any]] | None = None
    error: str | None = None


def parse_edit(values: dict[str, Any]) -> EditInput:
    """Check the values given on the command line (or one JSON line)."""
    try:
        edit = EditInput.model_validate(values)
    except ValidationError as error:
        raise TicketError(_problems(error)) from None
    if not edit.given:
        raise TicketError("nothing to change: give at least one field")
    return edit


def _sections_missing(config: TorcaConfig, project: str | None, body: str) -> list[str]:
    from torca.storyfile import _headings

    headings = _headings(body)
    return [name for name in required_sections(config, project) if name not in headings]


def _size_problem(config: TorcaConfig, body: str) -> None:
    limit = config.intake.max_body_bytes
    size = len(body.encode("utf-8", errors="surrogatepass"))
    if size > limit:
        raise TicketError(f"body is {size} bytes; the limit is {limit} ([intake] max_body_bytes)")


def _sections_problem(config: TorcaConfig, project: str | None, body: str) -> None:
    missing = _sections_missing(config, project, body)
    if missing:
        raise TicketError("body is missing " + ", ".join(f'section "## {n}"' for n in missing))


def edit(
    config_path: str | None,
    ticket_id: int,
    edit: EditInput,
    *,
    by: str | None = None,
    request_id: str | None = None,
    guard: Guard | None = None,
) -> EditView:
    """Change a ``held`` or ``ready`` ticket's title, text, files, prerequisites, model, queue or
    base, in one transaction with the check of its state: a ticket that intake claims at the same
    moment is either edited first or refused. A field that already has the value changes nothing;
    an edit that changes nothing writes nothing. One ticket event records who, when and the old
    and new value of each changed field, and of the text only the old and new length.
    """
    ctx = _open(config_path)
    who = by or _creator()
    given = edit.given
    if not given:
        raise TicketError("nothing to change: give at least one field")
    if edit.body is not None:
        _size_problem(ctx.config, edit.body)
    with _errors(), ctx.store.transaction() as db:
        ticket = _find(ctx.store, db, ticket_id)
        if ticket is None:
            raise NotFound(f"no ticket {ticket_id}")
        if guard is not None:
            guard(ticket)
        if edit.body is not None:
            # The headings are those of the ticket's own repository.
            _sections_problem(ctx.config, ticket.project, edit.body)
        if ticket.state not in (ItemState.HELD, ItemState.READY):
            raise TicketError(
                f"ticket {ticket_id} is {ticket.state.value}: only a held or ready ticket can be "
                "edited"
            )
        changes: dict[str, dict[str, Any]] = {}
        write: dict[str, Any] = {}
        if edit.title is not None and edit.title != ticket.title:
            if len(edit.title.splitlines()) > 1:
                raise TicketError("title must be one line")
            changes["title"] = {"old": ticket.title, "new": edit.title}
            write["title"] = edit.title
        if edit.body is not None and edit.body != ticket.body:
            changes["body"] = {"old_length": len(ticket.body), "new_length": len(edit.body)}
            write["body"] = edit.body
        if edit.touches is not None:
            try:
                touches = (
                    []
                    if edit.touches == "none"
                    else TypeAdapter(Touches).validate_python(edit.touches)
                )
            except ValidationError as error:
                raise TicketError(_problems(error)) from None
            if tuple(touches) != ticket.touches:
                changes["touches"] = {"old": list(ticket.touches), "new": touches}
                write["touches"] = touches
        if edit.after_pass is not None:
            try:
                reviews = edit.after_pass
                passing = ctx.store.edit_after_pass(
                    db, ticket_id, [] if reviews == "none" else reviews
                )
            except ValueError as error:  # unknown prerequisite, not a review, cycle
                raise TicketError(str(error)) from error
            if tuple(passing) != ticket.after_pass:
                changes["after_pass"] = {"old": list(ticket.after_pass), "new": passing}
                write["after_pass"] = passing
        if edit.after is not None:
            try:
                wanted = ctx.store.edit_prerequisites(
                    db,
                    ticket_id,
                    [] if edit.after == "none" else edit.after,
                    keep=write.get("after_pass", ticket.after_pass),
                )
            except ValueError as error:  # unknown prerequisite, cycle
                raise TicketError(str(error)) from error
            if tuple(wanted) != ticket.after:
                changes["after"] = {"old": list(ticket.after), "new": wanted}
                write["after"] = wanted
        if "after_pass" in write or "after" in write:
            # What must pass stays a prerequisite.
            now_pass = write.get("after_pass", ticket.after_pass)
            joined = [*write.get("after", ticket.after)]
            joined += [n for n in now_pass if n not in joined]
            if tuple(joined) != ticket.after:
                changes["after"] = {"old": list(ticket.after), "new": joined}
                write["after"] = joined
            else:
                changes.pop("after", None)
                write.pop("after", None)
        if edit.delivers is not None or edit.from_ref is not None:
            if ticket.runs:
                raise TicketError(
                    f"ticket {ticket_id} has run {ticket.runs} time(s): delivers and from_ref "
                    "can only change before its first run"
                )
            new_delivers = edit.delivers or ticket.delivers
            new_from = ticket.from_ref
            if edit.from_ref is not None:
                new_from = None if edit.from_ref == "none" else edit.from_ref
            if new_delivers != ticket.delivers:
                if ticket.delivers == "review":
                    if ticket.repeats is not None or ctx.store.repeated_by(db, ticket_id):
                        raise TicketError(
                            f"ticket {ticket_id} stays a review: it repeats a review or is "
                            "repeated by one"
                        )
                    waiting = ctx.store.waiting_for_pass(db, ticket_id)
                    if waiting:
                        names = ", ".join(str(n) for n in waiting)
                        raise TicketError(
                            f"ticket {ticket_id} stays a review: ticket(s) {names} wait for it "
                            "to pass"
                        )
                changes["delivers"] = {"old": ticket.delivers, "new": new_delivers}
                write["delivers"] = new_delivers
            if new_from != ticket.from_ref:
                changes["from_ref"] = {"old": ticket.from_ref, "new": new_from}
                write["from_ref"] = new_from
                write["clear_from_ref"] = new_from is None
        if edit.touches is not None or edit.delivers is not None or edit.from_ref is not None:
            # As the ticket will be after this edit: a report or review changes no file.
            from_ref = write.get("from_ref", ticket.from_ref)
            try:
                check_delivery(
                    write.get("delivers", ticket.delivers),
                    from_ref,
                    ticket.push_to,
                    write.get("touches", ticket.touches),
                )
            except ValueError as error:
                raise TicketError(str(error)) from None
        if edit.model is not None and edit.model != ticket.overrides.model:
            changes["model"] = {"old": ticket.overrides.model, "new": edit.model}
            write["overrides"] = ticket.overrides.model_copy(update={"model": edit.model})
        if "base" in given:
            new_base = None if edit.base in (None, "none") else edit.base
            if new_base != ticket.base:
                changes["base"] = {"old": ticket.base, "new": new_base}
                write["base"] = new_base
                write["clear_base"] = new_base is None
        move_to: str | None = None
        if edit.queue is not None:
            try:
                old_queue = queue_store.queue_name_of_in(db, ticket, ctx.config)
                queue, _alias = queue_store._find(db, edit.queue, ctx.store.clock())
            except queue_store.QueueNotFound:
                raise TicketError(
                    f'no queue "{edit.queue}"; use a queue that exists (torca queue list)'
                ) from None
            if queue.name != old_queue:
                if queue.is_default:
                    raise TicketError(queue_store.DEFAULT_REFUSED)
                changes["queue"] = {"old": old_queue, "new": queue.name}
                move_to = queue.id
        if not changes:
            return EditView(id=ticket_id, changed=False)
        ctx.store.edit_ticket(db, ticket_id, **write)
        if move_to is not None:
            try:
                queue_store.move_ticket_in(
                    db, ticket_id, move_to, now=ctx.store.clock(), actor=who, config=ctx.config
                )
            except (queue_store.QueueNotFound, queue_store.QueueConflict) as error:
                raise TicketError(str(error)) from error
        names = ", ".join(changes)
        text = changes.get("body")
        summary = f"edited by {_signed(who, request_id)}: {names}"
        if text is not None:
            summary += f" (text {text['old_length']} -> {text['new_length']} characters)"
        ctx.store.record(
            db,
            ticket_id,
            "comment",
            body=summary,
            data={"change": "edit", **_who_data(who, request_id), "fields": changes},
        )
    return EditView(id=ticket_id, changed=True, changes=changes)


def edit_lines(config_path: str | None, lines: Iterable[bytes]) -> Iterator[EditLineResult]:
    """Edit one ticket per JSON line (``{"id": 12, "title": ...}``), in order; blank lines are
    skipped. A line that fails does not stop the others."""
    for number, raw in enumerate(lines, start=1):
        if not raw.strip():
            continue
        try:
            data = json.loads(raw.decode("utf-8-sig"))
            if not isinstance(data, dict):
                raise TicketError("expected a JSON object")
            try:
                parsed = EditInput.model_validate(data)
            except ValidationError as error:
                raise TicketError(_problems(error)) from None
            if parsed.id is None:
                raise TicketError("each line needs an id")
            if not parsed.given:
                raise TicketError("nothing to change: give at least one field")
            view = edit(config_path, parsed.id, parsed)
        except (ControlError, TicketError, ValueError, RecursionError) as error:
            yield EditLineResult(line=number, error=redact(str(error)))
        else:
            yield EditLineResult(
                line=number, id=view.id, changed=view.changed, changes=view.changes or None
            )


# ------------------------------------------------------------------------------- list and show


def _current_flags(state: ItemState, events: Sequence[TicketEvent]) -> list[str]:
    """Flag lines since the last state change.

    A ``blocked`` ticket with none shows those of its last run, which may have been recorded just
    before the ticket was blocked.
    """
    changed = max((e.id for e in events if "to" in e.data), default=0)
    flags = [e.body for e in events if e.kind == "flag" and e.id > changed]
    if not flags and state is ItemState.BLOCKED:
        claimed = max((e.id for e in events if e.kind == "claim"), default=0)
        flags = [e.body for e in events if e.kind == "flag" and e.id > claimed]
    return flags


def _int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _flag_run(data: Mapping[str, Any], claimed: int | None) -> int | None:
    """The run of a flag: the one in its data, or in its job key; else the run claimed last. A
    late report of an older run comes after the claim of the newer one, so the key goes first."""
    from torca.core.report import parse_job_key

    if (run := _int(data.get("run"))) is not None:
        return run
    try:
        return parse_job_key(str(data.get("job_key"))).run
    except ValueError:
        return claimed


def _flag_runs(events: Sequence[TicketEvent]) -> list[FlagView]:
    """Every flag with its run (:func:`_flag_run`).

    The newest run is the last one that recorded a flag or ended as a counted attempt: a run that
    still works, was lost, or only merged the base says nothing about older flags. Its flags, and
    those without a known run, are ``current`` and come first; the others follow in the order
    they were recorded.
    """
    claimed: int | None = None
    runs: dict[object, int] = {}  # by claim id
    ended: set[int] = set()
    found: list[tuple[int | None, str]] = []
    for e in events:
        if e.kind == "claim" and (run := _int(e.data.get("run"))) is not None:
            claimed = run
            runs[e.data.get("claim_id")] = run
        elif e.kind == "release" and e.data.get("counted") == "attempt":
            if (run := runs.get(e.data.get("claim_id"))) is not None:
                ended.add(run)
        elif e.kind == "flag":
            found.append((_flag_run(e.data, claimed), e.body))
    newest = max((*ended, *(r for r, _ in found if r is not None)), default=None)
    views = [
        FlagView(run=r, text=t, current=r is None or newest is None or r >= newest)
        for r, t in found
    ]
    return [v for v in views if v.current] + [v for v in views if not v.current]


def _differs(config: TorcaConfig, ticket: Ticket) -> bool | None:
    if ticket.tracker_priority is None:
        return None
    return ticket.priority != tracker_value(config, ticket.project, ticket.tracker_priority)


def _fields(ticket: Ticket, flags: list[str], config: TorcaConfig) -> dict[str, Any]:
    return {
        "id": ticket.id,
        "state": ticket.state,
        "title": ticket.title,
        "project": ticket.project,
        "priority": ticket.priority,
        "tier": ticket.overrides.tier,
        "size": ticket.overrides.size,
        "runs": ticket.runs,
        "attempts": ticket.attempts,
        "external_ref": ticket.external_ref,
        "source": ticket.source,
        "group": ticket.group,
        "release": ticket.release,
        "after": list(ticket.after),
        "after_pass": list(ticket.after_pass),
        "repeats": ticket.repeats,
        "branch": ticket.branch,
        "pr_url": ticket.pr_url,
        "cost_usd": ticket.cost_usd,
        "flags": flags,
        "created_at": ticket.created_at,
        "updated_at": ticket.updated_at,
        "tracker_priority": ticket.tracker_priority,
        "follows_tracker": ticket.following,
        "tracker_differs": _differs(config, ticket),
        "base": ticket.base,
        "delivers": ticket.delivers,
        "verdict": ticket.verdict,
    }


def list_tickets(
    config_path: str | None,
    *,
    states: Collection[ItemState] = (),
    since: datetime | None = None,
    attention: bool = False,
    project: str | None = None,
    batch: str | None = None,
    source: str | None = None,
    source_type: str | None = None,
    group: str | None = None,
    release: str | None = None,
) -> TicketListView:
    """Tickets by priority, or with ``since`` those changed from then on, oldest change first.

    The filters combine. A ``since`` without a time zone is read as UTC. ``batch`` is the id
    that ``ticket add --from`` gave; ``source`` and ``source_type`` are the ``system`` and
    ``type`` of the ticket's source.
    """
    ctx = _open(config_path)
    with _errors():
        if since is not None:
            if since.tzinfo is None:
                since = since.replace(tzinfo=UTC)
            tickets = ctx.store.tickets_since(since)
            if attention:
                wanted = {t.id for t in ctx.store.tickets_needing_attention()}
                tickets = [t for t in tickets if t.id in wanted]
        elif attention:
            tickets = ctx.store.tickets_needing_attention()
        else:
            tickets = ctx.store.list_tickets(states or None)
        if states:
            tickets = [t for t in tickets if t.state in states]
        if project is not None:
            tickets = [t for t in tickets if t.project == project]
        if batch is not None:
            tickets = [t for t in tickets if t.batch == batch]
        if source is not None:
            tickets = [t for t in tickets if t.source and t.source.system == source]
        if source_type is not None:
            tickets = [t for t in tickets if t.source and t.source.type == source_type]
        if group is not None:
            tickets = [t for t in tickets if t.group == group]
        if release is not None:
            tickets = [t for t in tickets if t.release == release]
        # The flags of all listed tickets in one read, not one read per ticket.
        events = ctx.store.flag_events([t.id for t in tickets])
        places = (
            queue_store.line_places(ctx.store, ctx.config)
            if any(t.state in _IN_LINE for t in tickets)
            else {}
        )
        views = [
            TicketView(
                **_fields(t, _current_flags(t.state, events.get(t.id, ())), ctx.config),
                queue=places.get(t.id, (None, None))[0],
                queue_place=places.get(t.id, (None, None))[1],
            )
            for t in tickets
        ]
    return redact_model(TicketListView(tickets=views))


def _ticket_runs(ctx: _Context, runs: JobRuns, ticket_id: int) -> list[prefect_io.RunInfo]:
    """The job runs of a ticket of this installation, oldest first."""
    installation = ctx.config.bridge.installation or installation_id(
        data_dir(ctx.config.bridge.data_dir)
    )
    own = prefect_io.key_tag(f"torca:{installation}:")
    found = runs.find_runs([f"torca-ticket:{ctx.tracker.name}/{ticket_id}"])
    return [r for r in found if any(tag.startswith(own) for tag in r.tags)]


def _run_url(prefect: PrefectConfig, run_id: str) -> str:
    """The UI page of a run: under ``ui_url`` when set, else under ``api_url`` without ``/api``."""
    parts = urlsplit(prefect.ui_url or prefect.api_url)
    path = parts.path.rstrip("/")
    if not prefect.ui_url:
        path = path.removesuffix("/api")
    host = parts.netloc.rpartition("@")[2]  # never show credentials
    return urlunsplit((parts.scheme, host, f"{path}/runs/flow-run/{run_id}", "", ""))


def _resolved(ctx: _Context, ticket_id: int) -> dict[str, Any]:
    item = ctx.tracker.get(_ref(ctx, ticket_id))
    if item is None:  # the ticket was there a moment ago
        raise NotFound(f"no ticket {ticket_id}")
    try:
        return resolved_choice(item, project_for(item, ctx.config) or item.project, ctx.config)
    except ResolveError as error:
        return {"error": str(error)}


def _paused(
    ctx: _Context, project: str, runner: str | None, queue: queue_store.Queue | None = None
) -> str | None:
    """What an active pause holds back of this ticket; ``None`` if nothing or unknown."""
    found = _paused_scope(ctx, project, runner, queue)
    return None if found is None else found[0]


def _paused_scope(
    ctx: _Context, project: str, runner: str | None, queue: queue_store.Queue | None = None
) -> tuple[str, str] | None:
    """The text of the pause that holds this ticket back and its scope as ``torca resume`` takes
    it; ``None`` if nothing or unknown."""
    try:
        held = connect(ctx.config, _SHOW_TIMEOUT_S).read_pauses().pauses
    except (prefect_io.PrefectError, OSError, ValueError):
        return None
    now = datetime.now(UTC)
    scopes = {(p.scope.kind, p.scope.value) for p in held if p.active_at(now)}
    if ("repo", project) in scopes:
        return "repo paused", f"repo:{project}"
    if any(kind == "all" for kind, _ in scopes):
        return "all work paused", "all"
    if ("runner", runner) in scopes:
        return "runner paused", f"runner:{runner}"
    if queue is not None and ("queue", queue.id) in scopes:
        return f"paused: queue {queue.name}", f"queue:{queue.name}"
    return None


def _next_tickets(stored: WaitReasonRow | None, own: int) -> set[int]:
    """The tickets the stored reason names as the next ones waited for, and the ticket itself."""
    named: set[int] = {own}
    if stored is None:
        return named
    values = (
        stored.args.get("tickets")
        if stored.code in ("after", "after_pass")
        else [stored.args.get("ticket")]
    )
    for value in values if isinstance(values, list) else []:
        text = str(value)
        if text.isdigit():
            named.add(int(text))
    return named


def show(config_path: str | None, ticket_id: int) -> TicketDetailView:
    """One ticket with its history. An unreachable Prefect only leaves out the run URL."""
    ctx = _open(config_path)
    with _errors():
        ticket = _require(ctx, ticket_id)
        resolved = _resolved(ctx, ticket.id)
        events = ctx.store.ticket_events(ticket.id)
        changed = changed_files(ctx.store, ticket.id)
        reports = ctx.store.reports(ticket.id)
        promotions = [
            PromotionView(
                at=e.ts,
                source=str(e.data.get("source") or "unknown"),
                mode=str(e.data.get("mode") or "manual"),
                branch=e.data.get("branch"),
                pr_url=e.data.get("pr_url"),
            )
            for e in ctx.store.list_events(ticket.id)
            if e.type == PROMOTED_EVENT
        ]
    result_key = f"comment:{ticket.id}:result:"
    summaries = [e.body for e in events if (e.dedup_key or "").startswith(result_key)]
    run_url = run_state = run_error = None
    if ticket.runs:
        try:
            found = _ticket_runs(ctx, connect(ctx.config, _SHOW_TIMEOUT_S), ticket.id)
        except (prefect_io.PrefectError, OSError, ValueError) as error:
            run_error = str(error)
        else:
            if found:
                run_url = _run_url(ctx.config.prefect, found[-1].id)
                run_state = found[-1].state.name if found[-1].state else None
    try:
        queue: queue_store.Queue | None = queue_store.queue_of_ticket(ctx.store, ticket, ctx.config)
    except queue_store.QueueNotFound:
        queue = None
    queue_place = None
    if ticket.state in _IN_LINE:
        with _errors():
            queue_place = queue_store.line_places(ctx.store, ctx.config).get(ticket.id, (0, None))[
                1
            ]
    project_cfg = ctx.config.projects.get(ticket.project)
    shown = (
        None
        if project_cfg is None
        else ticket_base(
            ticket,
            None if queue is None else queue.name,
            None if queue is None else queue.base,
            shown_base(project_cfg),
        )
    )
    waiting = None
    stored = None
    checked_at = None
    held_up_by = None
    if ticket.state is ItemState.READY:
        with _errors():
            stored = ctx.store.wait_reasons(ticket.id).get(ticket.id)
            checked_at = ctx.store.wait_pass_at() if stored is not None else None
        if stored is not None:
            waiting = stored.text
        else:
            waiting = _paused(ctx, ticket.project, resolved.get("runner"), queue)
        with _errors():
            root = hold_up(ctx.store.list_tickets(), ctx.store.wait_reasons()).root_of(ticket.id)
        if root is not None:
            held_up_by = root.ticket.id
            if waiting is not None and held_up_by not in _next_tickets(stored, ticket.id):
                waiting = f"{waiting} (held up by {held_up_by}, {root.what})"
    with ctx.store.read() as db:
        repeated_by = ctx.store.repeated_by(db, ticket.id)
    return redact_model(
        TicketDetailView(
            **_fields(ticket, [e.body for e in events if e.kind == "flag"], ctx.config),
            flags_by_run=_flag_runs(events),
            body=ticket.body,
            labels=list(ticket.labels),
            touches=list(ticket.touches),
            infra_failures=ticket.infra_failures,
            start_ref=ticket.start_ref,
            push_to=ticket.push_to,
            from_ref=ticket.from_ref,
            repeated_by=repeated_by,
            overrides=ticket.overrides,
            created_by=ticket.created_by,
            summary=summaries[-1] if summaries else None,
            run_url=run_url,
            run_state=run_state,
            run_error=run_error,
            waiting=waiting,
            waiting_code=None if stored is None else stored.code,
            waiting_args=None if stored is None else stored.args,
            waiting_since=None if stored is None else stored.since,
            waiting_checked_at=checked_at,
            held_up_by=held_up_by,
            queue=None if queue is None else queue.name,
            queue_place=queue_place,
            resolved_base=None if shown is None else shown.name,
            base_source=None if shown is None else shown.source,
            base_kept=False if shown is None else shown.kept,
            changed_files=changed,
            resolved=resolved,
            promotions=promotions,
            band=band(ticket.priority, _urgent_priority(ctx.config)),
            priority_set_by=ticket.priority_set_by,
            priority_set_at=ticket.priority_set_at,
            report=(
                ReportView(
                    text=reports[-1].text,
                    commit=reports[-1].commit,
                    from_ref=reports[-1].from_ref,
                    truncated=reports[-1].truncated,
                    run=reports[-1].run,
                    at=reports[-1].at,
                )
                if reports
                else None
            ),
        )
    )


# ------------------------------------------------------------------------------------- approve


def _not_held(ticket_id: int, ticket: Ticket | None) -> SkippedView | None:
    if ticket is None:
        return SkippedView(id=ticket_id, reason=f"no ticket {ticket_id}")
    if ticket.state is not ItemState.HELD:
        return SkippedView(id=ticket_id, reason=f"not held: it is {ticket.state.value}")
    return None


def _find(store: Store, db: sqlite3.Connection, ticket_id: int) -> Ticket | None:
    return store.find_ticket(db, ticket_id) if 0 < ticket_id < 2**63 else None


def approval_plan(config_path: str | None, ticket_ids: Sequence[int]) -> ApprovalPlanView:
    """Which of the tickets can be approved. Changes nothing."""
    ctx = _open(config_path)
    held: list[TicketView] = []
    skipped: list[SkippedView] = []
    with _errors(), ctx.store.read() as db:
        for ticket_id in dict.fromkeys(ticket_ids):
            ticket = _find(ctx.store, db, ticket_id)
            if reason := _not_held(ticket_id, ticket):
                skipped.append(reason)
            elif ticket is not None:
                held.append(TicketView(**_fields(ticket, [], ctx.config)))
    return redact_model(ApprovalPlanView(held=held, skipped=skipped))


def approve(
    config_path: str | None,
    ticket_ids: Sequence[int],
    *,
    by: str | None = None,
    request_id: str | None = None,
    guard: Guard | None = None,
) -> ApproveView:
    """Make ``held`` tickets ``ready`` (T15); the others are skipped with a reason.

    A ticket that is ``ready`` already is ``unchanged``. ``guard`` sees each held ticket inside the
    transaction that would approve it; a :class:`Stale` from it skips the ticket with its message.
    """
    ctx = _open(config_path)
    who = by or _creator()
    approved: list[int] = []
    unchanged: list[int] = []
    skipped: list[SkippedView] = []
    for ticket_id in dict.fromkeys(ticket_ids):
        with _errors(), ctx.store.transaction() as db:
            ticket = _find(ctx.store, db, ticket_id)
            if ticket is not None and ticket.state is ItemState.READY:
                unchanged.append(ticket_id)
                continue
            if reason := _not_held(ticket_id, ticket):
                skipped.append(reason)
                continue
            assert ticket is not None  # noqa: S101 - _not_held said so
            if guard is not None:
                try:
                    guard(ticket)
                except Stale as stale:
                    skipped.append(SkippedView(id=ticket_id, reason=str(stale)))
                    continue
            ctx.store.move(
                db,
                ticket,
                ItemState.READY,
                body=f"approved by {_signed(who, request_id)}",
                data=None if request_id is None else _who_data(who, request_id),
            )
            approved.append(ticket_id)
    return ApproveView(approved=approved, skipped=skipped, unchanged=unchanged)


# -------------------------------------------------------------------------- cancel and requeue


def _cancel_runs(ctx: _Context, ticket_id: int) -> list[str]:
    runs = connect(ctx.config)
    active = [
        r
        for r in _ticket_runs(ctx, runs, ticket_id)
        if r.state is None or not r.state.type.is_final
    ]
    cancelled = []
    for run in active:
        if runs.cancel_run(run.id, "cancelled by torca ticket cancel"):
            cancelled.append(run.id)
            continue
        state = runs.get_run(run.id).state
        if state is None or not state.type.is_final:  # it did not just end by itself
            raise TicketError(f"Prefect refused to cancel run {run.id}; try again")
    return cancelled


def cancel(config_path: str | None, ticket_id: int) -> CancelView:
    """Cancel a ticket and its active job runs.

    The ticket changes first, so that nothing picks it up again while its run is cancelled. If
    Prefect cannot be reached the ticket stays ``cancelled``; calling this again retries the run.
    """
    ctx = _open(config_path)
    with _errors():
        ticket = _require(ctx, ticket_id)
        ctx.tracker.cancel(_ref(ctx, ticket.id), "cancelled by torca ticket cancel")
        cancelled = _cancel_runs(ctx, ticket.id) if ticket.runs else []
    return CancelView(
        id=ticket.id, state=ItemState.CANCELLED, cancelled_runs=cancelled, pr_url=ticket.pr_url
    )


def requeue(config_path: str | None, ticket_id: int, *, reset: bool) -> RequeueView:
    """Make a ``blocked`` or ``cancelled`` ticket ``ready``; ``reset`` clears its failure counts."""
    ctx = _open(config_path)
    with _errors():
        ticket = _require(ctx, ticket_id)
        ctx.tracker.requeue(_ref(ctx, ticket.id), reset=reset)
    return RequeueView(id=ticket.id, state=ItemState.READY)


# ------------------------------------------------------------------- hold, priority and place
#
# A web request will call these too: they take ``by`` (who does it) and return a view. Each
# change is one transaction that reads the ticket again, so a claim by the Bridge between the
# caller's look and the write is seen and refused.

#: The states in which priority and place still matter; later ones already started a run.
_IN_LINE = (ItemState.HELD, ItemState.READY)
_STARTED = (ItemState.CLAIMED, ItemState.RUNNING, ItemState.IN_REVIEW, ItemState.RETRY)

#: The number each word stores, inside its band. ``urgent`` stores :data:`URGENT_VALUE`.
PRIORITY_WORDS: dict[str, int] = {"high": 80, "normal": 50, "low": 20}
URGENT_VALUE = 100
#: The lowest priority of each band below Urgent, highest band first.
BAND_FLOORS: tuple[tuple[str, int], ...] = (("high", 70), ("normal", 40), ("low", 0))


def band(priority: int, urgent_priority: int) -> str:
    """The band of ``priority``: ``urgent`` at or above ``urgent_priority``, else ``high`` (70
    and more), ``normal`` (40 and more) or ``low``."""
    if priority >= urgent_priority:
        return "urgent"
    return next(name for name, floor in BAND_FLOORS if priority >= floor)


def _urgent_priority(config: TorcaConfig) -> int:
    return config.intake.urgent_priority


def priority_value(config: TorcaConfig, value: str) -> int:
    """The number to store for ``value``: a word (see :data:`PRIORITY_WORDS`) or 0-100.

    A word other than ``urgent`` never gives an urgent number: when ``[intake] urgent_priority``
    reaches into its band the word stores the highest number below it, and is refused when the
    whole band is urgent. ``urgent`` needs ``urgent_priority`` set in the configuration.
    """
    word = value.strip().lower()
    urgent = _urgent_priority(config)
    if word == "urgent":
        if "urgent_priority" not in config.intake.model_fields_set:
            raise TicketError(
                '"urgent" is refused: [intake] urgent_priority is not set in the configuration, '
                "so this installation has not chosen which priority skips the queues; set it "
                "(for example 90) or give a number from 0 to 100"
            )
        return URGENT_VALUE  # urgent_priority is at most 100
    if word in PRIORITY_WORDS:
        floor = dict(BAND_FLOORS)[word]
        number = min(PRIORITY_WORDS[word], urgent - 1)
        if number < floor:
            raise TicketError(
                f'"{word}" is refused: [intake] urgent_priority = {urgent} makes every priority '
                f"from {urgent} up urgent, which covers the whole {word.capitalize()} band "
                f'({floor} and more); give a number or "urgent"'
            )
        return number
    if word.isdigit() and 0 <= int(word) <= 100:
        return int(word)
    raise UnknownChoice(
        f"priority must be urgent, high, normal, low or a number from 0 to 100, not {value!r}"
    )


class HoldView(ViewModel):
    """The result of ``ticket hold``: held now, held already, and refused with a reason."""

    held: list[int]
    unchanged: list[int]
    skipped: list[SkippedView]


class LineChangeView(ViewModel):
    """The result of ``ticket set`` and ``ticket move``. ``changed`` is False when nothing was."""

    id: int
    project: str
    changed: bool
    old_priority: int
    priority: int
    old_band: str
    band: str
    #: The ticket's place in its queue's line of held and ready tickets, from 1.
    old_position: int
    position: int
    #: The ticket it now goes right before (``move`` only).
    before: int | None = None
    #: The next ticket of the same priority before the change, ``None`` when it was the last of
    #: its priority: what an undo moves it back before (after setting ``old_priority`` again).
    old_before: int | None = None
    #: What a person should know, such as a band that changed with the move.
    notes: list[str] = Field(default_factory=list)
    #: Whether the priority followed the tracker before and after; an undo of a change that
    #: ended following asks to follow again (``ticket set --follow-tracker``).
    old_follows_tracker: bool = False
    follows_tracker: bool = False
    tracker_priority: str | None = None


class TrackerChangeView(ViewModel):
    """The result of a tracker priority change. ``changed`` is False for the same word again."""

    id: int
    changed: bool
    old_tracker_priority: str | None
    tracker_priority: str
    follows_tracker: bool
    old_priority: int
    priority: int
    #: False for a ticket that was already claimed or later: stored, no effect on that run.
    in_line: bool


def _not_in_line(ticket: Ticket) -> TicketError:
    if ticket.state in _STARTED:
        return TicketError(
            f"ticket {ticket.id} is {ticket.state.value}: it was already started, and its "
            "priority and place have no effect on a started run"
        )
    return TicketError(
        f"ticket {ticket.id} is {ticket.state.value}: priority and place can only be changed "
        "while a ticket is held or ready"
    )


def _hold_refusal(ticket_id: int, ticket: Ticket | None) -> SkippedView | None:
    if ticket is None:
        return SkippedView(id=ticket_id, reason=f"no ticket {ticket_id}")
    if ticket.state in (ItemState.READY, ItemState.HELD):
        return None
    if ticket.state in _STARTED:
        reason = (
            f"it is {ticket.state.value}: it was already started; "
            f"use 'torca ticket cancel {ticket_id}' to stop it"
        )
    else:
        reason = f"it is {ticket.state.value}: only a ready ticket can be held"
    return SkippedView(id=ticket_id, reason=reason)


def hold(
    config_path: str | None,
    ticket_ids: Sequence[int],
    *,
    by: str | None = None,
    request_id: str | None = None,
) -> HoldView:
    """Hold ``ready`` tickets again (T16) until ``ticket approve``; others are skipped.

    A ticket that is ``held`` already is left as it is and records nothing.
    """
    ctx = _open(config_path)
    who = by or _creator()
    held: list[int] = []
    unchanged: list[int] = []
    skipped: list[SkippedView] = []
    for ticket_id in dict.fromkeys(ticket_ids):
        with _errors(), ctx.store.transaction() as db:
            ticket = _find(ctx.store, db, ticket_id)
            if reason := _hold_refusal(ticket_id, ticket):
                skipped.append(reason)
            elif ticket is not None and ticket.state is ItemState.HELD:
                unchanged.append(ticket_id)
            elif ticket is not None:
                ctx.store.move(
                    db,
                    ticket,
                    ItemState.HELD,
                    body=f"held by {_signed(who, request_id)}",
                    data=_who_data(who, request_id),
                )
                held.append(ticket_id)
    return HoldView(held=held, unchanged=unchanged, skipped=skipped)


def _line_ticket(
    ctx: _Context, db: sqlite3.Connection, ticket_id: int, guard: Guard | None = None
) -> Ticket:
    ticket = _find(ctx.store, db, ticket_id)
    if ticket is None:
        raise NotFound(f"no ticket {ticket_id}")
    if guard is not None:
        guard(ticket)
    if ticket.state not in _IN_LINE:
        raise _not_in_line(ticket)
    return ticket


def _line(ctx: _Context, db: sqlite3.Connection, ticket: Ticket) -> list[Ticket]:
    """The line of the ticket's queue; before the Bridge made the queues, of its project."""
    try:
        return queue_store.line_in(db, ctx.config, ticket)
    except queue_store.QueueNotFound:
        return ctx.store.line(db, ticket.project)


def _position(line: Sequence[Ticket], ticket_id: int) -> int:
    return next(i for i, t in enumerate(line, start=1) if t.id == ticket_id)


def _next_same(line: Sequence[Ticket], ticket: Ticket) -> int | None:
    """The ticket right after ``ticket`` when it has the same priority, else ``None``."""
    at = _position(line, ticket.id)
    if at < len(line) and line[at].priority == ticket.priority:
        return line[at].id
    return None


def _record_change(
    ctx: _Context,
    db: sqlite3.Connection,
    view: LineChangeView,
    change: str,
    who: str,
    request_id: str | None = None,
) -> None:
    """The ticket event of a priority or place change: who, and the old and new values.

    No ``to`` key: that marks a change of state (see ``tickets_needing_attention``).
    """
    old = f"{view.old_priority} ({view.old_band})"
    new = f"{view.priority} ({view.band})"
    if change == "priority":
        body = f"priority {old} -> {new}, set by {_signed(who, request_id)}"
    elif change == "follow":
        body = (
            f"priority {old} -> {new}, follows the tracker's {view.tracker_priority!r} again, "
            f"set by {_signed(who, request_id)}"
        )
    else:
        body = (
            f"moved from place {view.old_position} to {view.position} in the line of "
            f"{view.project}, priority {old} -> {new}, by {_signed(who, request_id)}"
        )
    data: dict[str, Any] = {
        "change": change,
        **_who_data(who, request_id),
        "old_priority": view.old_priority,
        "new_priority": view.priority,
        "old_band": view.old_band,
        "new_band": view.band,
        "old_position": view.old_position,
        "new_position": view.position,
    }
    if view.old_follows_tracker != view.follows_tracker:
        data["old_follows_tracker"] = view.old_follows_tracker
        data["follows_tracker"] = view.follows_tracker
    if view.before is not None:
        data["before"] = view.before
    ctx.store.record(db, view.id, "comment", body=body, data=data)


def _change_view(
    ticket: Ticket,
    urgent: int,
    old_position: int,
    **changes: Any,  # noqa: ANN401
) -> LineChangeView:
    values: dict[str, Any] = {
        "id": ticket.id,
        "project": ticket.project,
        "changed": False,
        "old_priority": ticket.priority,
        "priority": ticket.priority,
        "old_position": old_position,
        "position": old_position,
        "old_follows_tracker": ticket.following,
        "tracker_priority": ticket.tracker_priority,
    } | changes
    # A person's change ends following; nothing changed leaves it as it was.
    values.setdefault("follows_tracker", ticket.following and not values["changed"])
    return LineChangeView(
        **values,
        old_band=band(ticket.priority, urgent),
        band=band(values["priority"], urgent),
    )


def _unchanged(
    ctx: _Context,
    db: sqlite3.Connection,
    ticket: Ticket,
    urgent: int,
    old_position: int,
    change: str,
    who: str,
    request_id: str | None,
    **changes: Any,  # noqa: ANN401
) -> LineChangeView:
    """A person's change that gives the ticket the priority and place it has already.

    That changes nothing, unless the ticket follows its tracker: a person's choice always wins,
    so it ends following there (priority and place stay), records who chose and writes one event.
    The same call again then changes nothing. Before the tracker's first word there is nothing to
    record; the choice only keeps a later word from being followed.
    """
    if not ticket.following:
        if ticket.follows_tracker:
            ctx.store.stop_following(db, ticket.id)
        return _change_view(ticket, urgent, old_position, **changes)
    ctx.store.set_priority(
        db, ticket.id, ticket.priority, place=ticket.place, by=who, at=ctx.store.clock()
    )
    view = _change_view(ticket, urgent, old_position, changed=True, **changes)
    _record_change(ctx, db, view, change, who, request_id)
    return view


def set_priority(
    config_path: str | None,
    ticket_id: int,
    value: str,
    *,
    by: str | None = None,
    request_id: str | None = None,
    guard: Guard | None = None,
) -> LineChangeView:
    """Set a ``held`` or ``ready`` ticket's priority to a word or a number (see
    :func:`priority_value`). Its place starts afresh, at its age among that priority.

    The same priority again changes and records nothing, except on a ticket that follows its
    tracker: that ends following (a person's choice always wins) with one event. ``guard`` sees
    the ticket inside the transaction, before anything else is checked.
    """
    ctx = _open(config_path)
    who = by or _creator()
    number = priority_value(ctx.config, value)
    urgent = _urgent_priority(ctx.config)
    with _errors(), ctx.store.transaction() as db:
        ticket = _line_ticket(ctx, db, ticket_id, guard)
        line = _line(ctx, db, ticket)
        old_position = _position(line, ticket.id)
        old_before = _next_same(line, ticket)
        if number == ticket.priority:
            return _unchanged(
                ctx,
                db,
                ticket,
                urgent,
                old_position,
                "priority",
                who,
                request_id,
                old_before=old_before,
            )
        ctx.store.set_priority(db, ticket.id, number, place=0, by=who, at=ctx.store.clock())
        view = _change_view(
            ticket,
            urgent,
            old_position,
            changed=True,
            priority=number,
            position=_position(_line(ctx, db, ticket), ticket.id),
            old_before=old_before,
        )
        _record_change(ctx, db, view, "priority", who, request_id)
    return view


def follow_tracker(
    config_path: str | None,
    ticket_id: int,
    *,
    by: str | None = None,
    request_id: str | None = None,
    guard: Guard | None = None,
) -> LineChangeView:
    """Give a ``held`` or ``ready`` ticket's priority back to its tracker: from now on it is
    what ``tracker_priorities`` gives for its ``tracker_priority`` (``ticket set
    --follow-tracker``). Its place starts afresh, as with :func:`set_priority`.

    A ticket that follows already changes and records nothing; one without a tracker priority
    is refused.
    """
    ctx = _open(config_path)
    who = by or _creator()
    urgent = _urgent_priority(ctx.config)
    with _errors(), ctx.store.transaction() as db:
        ticket = _line_ticket(ctx, db, ticket_id, guard)
        if ticket.tracker_priority is None:
            raise TicketError(
                f"ticket {ticket.id} has no tracker priority, so there is nothing to follow"
            )
        line = _line(ctx, db, ticket)
        old_position = _position(line, ticket.id)
        old_before = _next_same(line, ticket)
        if ticket.follows_tracker:
            return _change_view(ticket, urgent, old_position, old_before=old_before)
        number = tracker_value(ctx.config, ticket.project, ticket.tracker_priority)
        ctx.store.set_priority(
            db, ticket.id, number, place=0, by=who, at=ctx.store.clock(), follows=True
        )
        view = _change_view(
            ticket,
            urgent,
            old_position,
            changed=True,
            priority=number,
            follows_tracker=True,
            position=_position(_line(ctx, db, ticket), ticket.id),
            old_before=old_before,
        )
        _record_change(ctx, db, view, "follow", who, request_id)
    return view


def _tracker_record(
    ctx: _Context,
    db: sqlite3.Connection,
    ticket: Ticket,
    view: TrackerChangeView,
    change: str,
    body: str,
    who: str,
    request_id: str | None,
) -> None:
    data: dict[str, Any] = {
        "change": change,
        **_who_data(who, request_id),
        "old_tracker_priority": ticket.tracker_priority,
        "new_tracker_priority": view.tracker_priority,
        "old_priority": view.old_priority,
        "new_priority": view.priority,
        "follows_tracker": view.follows_tracker,
    }
    ctx.store.record(db, ticket.id, "comment", body=body, data=data)


def _tracker_change(
    ctx: _Context, ticket_id: int, word: str, who: str, request_id: str | None = None
) -> TrackerChangeView:
    try:
        word = _TRACKER_WORD.validate_python(word)
    except ValidationError as error:
        raise TicketError(f"tracker priority: {_problems(error)}") from error
    with _errors(), ctx.store.transaction() as db:
        ticket = _find(ctx.store, db, ticket_id)
        if ticket is None:
            raise NotFound(f"no ticket {ticket_id}")
        view = TrackerChangeView(
            id=ticket.id,
            changed=False,
            old_tracker_priority=ticket.tracker_priority,
            tracker_priority=word,
            follows_tracker=ticket.follows_tracker,
            old_priority=ticket.priority,
            priority=ticket.priority,
            in_line=ticket.state in _IN_LINE,
        )
        if word == ticket.tracker_priority:
            return view
        number = tracker_value(ctx.config, ticket.project, word) if ticket.follows_tracker else None
        ctx.store.set_tracker_priority(db, ticket.id, word, number)
        view = view.model_copy(
            update={"changed": True, "priority": ticket.priority if number is None else number}
        )
        old = "none" if ticket.tracker_priority is None else repr(ticket.tracker_priority)
        body = f"tracker priority {old} -> {word!r}"
        if ticket.follows_tracker:
            body += f", priority {view.old_priority} -> {view.priority}"
        else:
            body += f", priority stays {view.priority}: it was set by hand"
        if not view.in_line:
            body += f"; the ticket is {ticket.state.value}, so it has no effect on that run"
        _tracker_record(ctx, db, ticket, view, "tracker", f"{body}, by {who}", who, request_id)
    return view


def set_tracker_priority(
    config_path: str | None,
    ticket_id: int,
    word: str,
    *,
    by: str | None = None,
    request_id: str | None = None,
) -> TrackerChangeView:
    """Store the tracker's new priority ``word`` for a ticket (a tracker sync).

    A ticket that follows its tracker takes the mapped priority as well; one whose priority a
    person set keeps it. Any state is accepted: on a claimed or later ticket the change is
    stored and has no effect on that run. The same word again changes and records nothing.
    torca never writes its priority back to a tracker.
    """
    ctx = _open(config_path)
    return _tracker_change(ctx, ticket_id, word, by or _creator(), request_id)


def _move_target(
    ctx: _Context, db: sqlite3.Connection, ticket: Ticket, others: list[Ticket], before: int | None
) -> Ticket | None:
    """The ticket to go right before: ``before``, or the first of the line for ``--top``."""
    if before is None:
        return others[0] if others else None
    target = _find(ctx.store, db, before)
    if target is None:
        raise NotFound(f"no ticket {before}")
    if target.id == ticket.id:
        raise TicketError("a ticket cannot be moved before itself")
    mine = queue_store.queue_name_of_in(db, ticket, ctx.config)
    theirs = queue_store.queue_name_of_in(db, target, ctx.config)
    if mine != theirs or (mine is None and target.project != ticket.project):
        raise TicketError(
            f"ticket {target.id} is in queue {theirs or target.project}, ticket {ticket.id} in "
            f"queue {mine or ticket.project}: a move only changes the order inside a queue"
        )
    if target.state not in _IN_LINE:
        raise TicketError(
            f"ticket {target.id} is {target.state.value}: it is not waiting in the line"
        )
    return target


def _renumber(
    ctx: _Context,
    db: sqlite3.Connection,
    group: Sequence[Ticket],
    ticket: Ticket,
    priority: int,
    who: str,
) -> None:
    """Store ``group`` (tickets of one priority, ``ticket`` among them) in this order."""
    now = ctx.store.clock()
    # The end of the group that is in order of age keeps place 0, as every new ticket has, and
    # what comes before it counts up to -1: a ticket added later goes last, not ahead of these.
    tail = len(group) - 1
    while tail > 0 and (group[tail - 1].created_at, group[tail - 1].id) < (
        group[tail].created_at,
        group[tail].id,
    ):
        tail -= 1
    for i, t in enumerate(group):
        place = min(0, i - tail)
        if t.id == ticket.id:
            ctx.store.set_priority(db, t.id, priority, place=place, by=who, at=now)
        elif t.place != place:
            ctx.store.set_place(db, t.id, place)


def move(
    config_path: str | None,
    ticket_id: int,
    *,
    before: int | None = None,
    bottom: bool = False,
    by: str | None = None,
    request_id: str | None = None,
    guard: Guard | None = None,
) -> LineChangeView:
    """Move a ``held`` or ``ready`` ticket to the top of its queue's line, right before
    ``before`` (a held or ready ticket of the same queue), or with ``bottom`` to the end.

    The ticket takes the priority of the one it goes before, so going above a higher band raises
    its band. A move never makes a ticket urgent: before an urgent ticket it goes to the top of
    the tickets that are not. The order between queues stays the planner's. A ticket that
    is in that place already changes and records nothing.

    ``bottom`` never changes the priority: the ticket goes after every other ticket of its
    priority, so it is last of the line unless tickets of a lower priority wait below it.
    ``guard`` sees the ticket inside the transaction, before anything else is checked.
    """
    if bottom and before is not None:
        raise TicketError("give a place to move to, or bottom, not both")
    ctx = _open(config_path)
    who = by or _creator()
    urgent = _urgent_priority(ctx.config)
    with _errors(), ctx.store.transaction() as db:
        ticket = _line_ticket(ctx, db, ticket_id, guard)
        line = _line(ctx, db, ticket)
        old_position = _position(line, ticket.id)
        old_before = _next_same(line, ticket)
        if bottom:
            return _to_bottom(ctx, db, ticket, line, urgent, who, request_id)
        others = [t for t in line if t.id != ticket.id]
        target = _move_target(ctx, db, ticket, others, before)
        notes: list[str] = []
        if target is not None and target.priority >= urgent > ticket.priority:
            notes.append(
                f"ticket {target.id} is urgent and a move never makes a ticket urgent: "
                f"ticket {ticket.id} goes to the top of the tickets that are not"
            )
            target = next((t for t in others if t.priority < urgent), None)
        already = target is None or (
            old_position < len(line) and line[old_position].id == target.id
        )
        if target is None or already:
            return _unchanged(
                ctx,
                db,
                ticket,
                urgent,
                old_position,
                "place",
                who,
                request_id,
                before=None if target is None else target.id,
                notes=notes,
                old_before=old_before,
            )
        priority = target.priority
        group = [t for t in others if t.priority == priority]
        group.insert(group.index(target), ticket)
        _renumber(ctx, db, group, ticket, priority, who)
        old_band, new_band = band(ticket.priority, urgent), band(priority, urgent)
        if new_band != old_band:
            verb = "raised" if priority > ticket.priority else "lowered"
            notes.append(
                f"{verb} from {old_band} to {new_band}: ticket {target.id} has priority {priority}"
            )
        view = _change_view(
            ticket,
            urgent,
            old_position,
            changed=True,
            priority=priority,
            position=_position(_line(ctx, db, ticket), ticket.id),
            before=target.id,
            notes=notes,
            old_before=old_before,
        )
        _record_change(ctx, db, view, "place", who, request_id)
    return view


def _to_bottom(
    ctx: _Context,
    db: sqlite3.Connection,
    ticket: Ticket,
    line: Sequence[Ticket],
    urgent: int,
    who: str,
    request_id: str | None,
) -> LineChangeView:
    """``move --bottom``: last of the tickets of its own priority, which stays as it is."""
    old_position = _position(line, ticket.id)
    old_before = _next_same(line, ticket)
    if old_before is None:
        return _unchanged(ctx, db, ticket, urgent, old_position, "place", who, request_id)
    group = [t for t in line if t.priority == ticket.priority and t.id != ticket.id] + [ticket]
    _renumber(ctx, db, group, ticket, ticket.priority, who)
    view = _change_view(
        ticket,
        urgent,
        old_position,
        changed=True,
        position=_position(_line(ctx, db, ticket), ticket.id),
        old_before=old_before,
    )
    _record_change(ctx, db, view, "place", who, request_id)
    return view
