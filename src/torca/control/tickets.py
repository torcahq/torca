"""``torca ticket``: add, list, show, approve, cancel and requeue torca tickets (SPEC §5.1a, R31).

The tickets are in the Bridge store, so these functions run on the Bridge. Only ``show`` and
``cancel`` talk to Prefect, and only for a ticket that has had a run.
"""

import contextlib
import getpass
import json
import socket
import sqlite3
from collections.abc import Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, Protocol
from urllib.parse import urlsplit, urlunsplit

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
)

from torca import prefect_io
from torca.bridge import prefect_home as bridge_prefect_home
from torca.config.load import load_config
from torca.config.resolve import ResolveError, project_for, resolved_choice
from torca.config.schema import PrefectConfig, TorcaConfig
from torca.contracts.pauses import PausesEnvelope
from torca.control import ControlError, NotFound, ViewModel
from torca.core.report import changed_files
from torca.model import ItemState, ShortText, TicketOverrides, TicketSource, Touches
from torca.paths import data_dir, installation_id, state_dir
from torca.plugins import ItemRef, TrackerError, TrackerUnavailable
from torca.promote import PROMOTED_EVENT
from torca.redact import redact, redact_model
from torca.store import Store, StoreError, Ticket, TicketEvent
from torca.trackers.tickets import TicketsTracker, tracker_name

#: Budget of one Prefect call for ``show``, which works without the server.
_SHOW_TIMEOUT_S = 5.0


class TicketError(Exception):
    """A ticket command that failed (exit 1)."""


class UnknownChoice(TicketError):
    """A tier or size the configuration does not have (exit 2)."""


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
GitRef = Annotated[str, AfterValidator(_git_ref)]


class LineInput(BaseModel):
    """One line of ``ticket add --json -``. ``repo`` is the name of a configured project."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    title: Filled
    repo: Filled
    body: str | None = None
    priority: Annotated[int, Field(ge=0, le=100)] | None = None
    model: Filled | None = None
    timeout_s: Annotated[int, Field(gt=0)] | None = None
    max_turns: Annotated[int, Field(gt=0)] | None = None
    tier: Filled | None = None
    size: Filled | None = None
    labels: list[Filled] | None = None
    touches: Touches | None = None
    external_ref: Filled | None = None
    #: Ticket ids (integers) and external refs (strings).
    after: list[int | str] | None = None
    start_ref: GitRef | None = None
    push_to: GitRef | None = None
    #: Create the ticket ``held``: it does not run until it is approved.
    held: bool | None = None
    #: Where the ticket came from; ``external_ref`` alone keeps it unique.
    source: TicketSource | None = None
    #: The named set the ticket belongs to, such as a story, and its release.
    group: ShortText | None = None
    release: ShortText | None = None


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


class AddView(ViewModel):
    """The result of ``ticket add``. ``created`` is False when ``external_ref`` already existed."""

    id: int
    created: bool


class LineResult(ViewModel):
    """The result of one input line: ``id`` and ``created``, or ``error``."""

    line: int
    id: int | None = None
    created: bool | None = None
    error: str | None = None


class TicketView(ViewModel):
    """One ticket in ``ticket list``."""

    id: int
    state: ItemState
    title: str
    project: str
    priority: int
    #: The ticket's own tier and size, not what it resolves to.
    tier: str | None
    size: str | None
    runs: int
    attempts: int
    external_ref: str | None
    source: TicketSource | None
    group: str | None
    release: str | None
    after: list[int]
    branch: str | None
    pr_url: str | None
    cost_usd: float | None
    flags: list[str]
    created_at: datetime
    updated_at: datetime


class TicketListView(ViewModel):
    tickets: list[TicketView]


class PromotionView(ViewModel):
    """One ``item.promoted`` event: who pushed the result branch to GitHub, and its PR."""

    at: datetime
    source: str
    mode: str
    branch: str | None
    pr_url: str | None


class TicketDetailView(TicketView):
    """``ticket show``. ``flags`` holds every flag line the ticket ever got."""

    body: str
    labels: list[str]
    touches: list[str]
    infra_failures: int
    start_ref: str | None
    push_to: str | None
    overrides: TicketOverrides
    created_by: str
    summary: str | None
    run_url: str | None
    run_state: str | None
    #: Why a ``ready`` ticket is held by a pause, such as ``project paused``.
    waiting: str | None
    #: Why the run could not be looked up.
    run_error: str | None
    #: The files the latest reported run changed; see ``JobResult.changed_files``.
    changed_files: list[str]
    #: ``resolved_choice`` of the ticket, or ``{"error": ...}`` when it cannot resolve.
    resolved: dict[str, Any]
    #: Every promote of the ticket's result branches, oldest first.
    promotions: list[PromotionView]


class CancelView(ViewModel):
    id: int
    state: ItemState
    cancelled_runs: list[str]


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


def _open(config_path: str | None) -> _Context:
    config = load_config(config_path)
    with _errors():
        store = Store.in_data_dir(config.bridge.data_dir)
    return _Context(config, store, TicketsTracker(tracker_name(config), store=store))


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


def _check_choice(kind: str, name: str | None, known: Collection[str]) -> None:
    if name is not None and name not in known:
        valid = ", ".join(sorted(known)) or f"none ([{kind}s] is empty)"
        raise UnknownChoice(f'unknown {kind} "{name}"; valid {kind}s: {valid}')


def _add(ctx: _Context, ticket: LineInput, *, created_by: str | None = None) -> AddView:
    """Add one ticket; all of it or nothing. ``created_by`` unset means the CLI user."""
    if ticket.repo not in ctx.config.projects:
        raise NotFound(f'no project "{ticket.repo}" in the configuration')
    route = ticket.route if isinstance(ticket, NewTicket) else None
    if route is not None and route not in ctx.config.routes:
        raise NotFound(f'no route "{route}" in the configuration')
    _check_choice("tier", ticket.tier, ctx.config.tiers)
    _check_choice("size", ticket.size, ctx.config.sizes)
    row, created = ctx.store.add_ticket(
        project=ticket.repo,
        title=ticket.title,
        created_by=created_by or _creator(),
        body=ticket.body or "",
        labels=ticket.labels or (),
        touches=ticket.touches or (),
        priority=50 if ticket.priority is None else ticket.priority,
        external_ref=ticket.external_ref,
        start_ref=ticket.start_ref,
        push_to=ticket.push_to,
        source=ticket.source,
        group=ticket.group,
        release=ticket.release,
        after=ticket.after or (),
        state=ItemState.HELD if ticket.held else ItemState.READY,
        overrides=TicketOverrides(
            model=ticket.model,
            timeout_s=ticket.timeout_s,
            max_turns=ticket.max_turns,
            route=route,
            tier=ticket.tier,
            size=ticket.size,
        ),
    )
    return AddView(id=row.id, created=created)


def add(config_path: str | None, ticket: NewTicket) -> AddView:
    """Add a ticket. An existing ``external_ref`` returns that ticket unchanged."""
    ctx = _open(config_path)
    with _errors():
        try:
            return _add(ctx, ticket)
        except ValueError as error:  # unknown prerequisite, cycle
            raise TicketError(str(error)) from error


def add_lines(config_path: str | None, lines: Iterable[bytes]) -> Iterator[LineResult]:
    """Add one ticket per JSON line, in order; blank lines are skipped.

    A line that names a failed earlier line in ``after`` fails too, so a partial chain is never
    queued.
    """
    ctx = _open(config_path)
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
            ticket = LineInput.model_validate(data)
            for wanted in ticket.after or ():
                if isinstance(wanted, str) and wanted in failed:
                    raise TicketError(f"prerequisite line {failed[wanted]} failed")
            with _errors():
                view = _add(ctx, ticket)
        except ValidationError as error:
            message = _problems(error)
        except (ControlError, TicketError, ValueError, RecursionError) as error:
            message = str(error)
        else:
            if ref is not None:
                added.add(ref)
                failed.pop(ref, None)
            yield LineResult(line=number, id=view.id, created=view.created)
            continue
        if ref is not None and ref not in added:
            failed[ref] = number
        yield LineResult(line=number, error=redact(message))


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


def _fields(ticket: Ticket, flags: list[str]) -> dict[str, Any]:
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
        "branch": ticket.branch,
        "pr_url": ticket.pr_url,
        "cost_usd": ticket.cost_usd,
        "flags": flags,
        "created_at": ticket.created_at,
        "updated_at": ticket.updated_at,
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
            tickets = ctx.store.list_tickets()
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
        views = [
            TicketView(**_fields(t, _current_flags(t.state, ctx.store.ticket_events(t.id))))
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


def _paused(ctx: _Context, project: str, runner: str | None) -> str | None:
    """What an active pause holds back of this ticket; ``None`` if nothing or unknown."""
    try:
        held = connect(ctx.config, _SHOW_TIMEOUT_S).read_pauses().pauses
    except (prefect_io.PrefectError, OSError, ValueError):
        return None
    now = datetime.now(UTC)
    scopes = {(p.scope.kind, p.scope.value) for p in held if p.active_at(now)}
    if ("project", project) in scopes:
        return "project paused"
    if any(kind == "all" for kind, _ in scopes):
        return "all work paused"
    if ("runner", runner) in scopes:
        return "runner paused"
    return None


def show(config_path: str | None, ticket_id: int) -> TicketDetailView:
    """One ticket with its history. An unreachable Prefect only leaves out the run URL."""
    ctx = _open(config_path)
    with _errors():
        ticket = _require(ctx, ticket_id)
        resolved = _resolved(ctx, ticket.id)
        events = ctx.store.ticket_events(ticket.id)
        changed = changed_files(ctx.store, ticket.id)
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
    waiting = None
    if ticket.state is ItemState.READY:
        waiting = _paused(ctx, ticket.project, resolved.get("runner"))
    return redact_model(
        TicketDetailView(
            **_fields(ticket, [e.body for e in events if e.kind == "flag"]),
            body=ticket.body,
            labels=list(ticket.labels),
            touches=list(ticket.touches),
            infra_failures=ticket.infra_failures,
            start_ref=ticket.start_ref,
            push_to=ticket.push_to,
            overrides=ticket.overrides,
            created_by=ticket.created_by,
            summary=summaries[-1] if summaries else None,
            run_url=run_url,
            run_state=run_state,
            run_error=run_error,
            waiting=waiting,
            changed_files=changed,
            resolved=resolved,
            promotions=promotions,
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
                held.append(TicketView(**_fields(ticket, [])))
    return redact_model(ApprovalPlanView(held=held, skipped=skipped))


def approve(config_path: str | None, ticket_ids: Sequence[int]) -> ApproveView:
    """Make ``held`` tickets ``ready`` (T15); the others are skipped with a reason."""
    ctx = _open(config_path)
    approved: list[int] = []
    skipped: list[SkippedView] = []
    for ticket_id in dict.fromkeys(ticket_ids):
        with _errors(), ctx.store.transaction() as db:
            ticket = _find(ctx.store, db, ticket_id)
            if reason := _not_held(ticket_id, ticket):
                skipped.append(reason)
            elif ticket is not None:
                ctx.store.move(db, ticket, ItemState.READY, body=f"approved by {_creator()}")
                approved.append(ticket_id)
    return ApproveView(approved=approved, skipped=skipped)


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
    return CancelView(id=ticket.id, state=ItemState.CANCELLED, cancelled_runs=cancelled)


def requeue(config_path: str | None, ticket_id: int, *, reset: bool) -> RequeueView:
    """Make a ``blocked`` or ``cancelled`` ticket ``ready``; ``reset`` clears its failure counts."""
    ctx = _open(config_path)
    with _errors():
        ticket = _require(ctx, ticket_id)
        ctx.tracker.requeue(_ref(ctx, ticket.id), reset=reset)
    return RequeueView(id=ticket.id, state=ItemState.READY)
