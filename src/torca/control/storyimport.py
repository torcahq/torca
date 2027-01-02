"""``torca ticket add --from``: a story file becomes tickets, all or none (SPEC §5.1b, R29, R30).

The file is read and checked by :mod:`torca.storyfile`. Its tickets are added in one store
transaction with one batch id, ``held`` until a person approves them.
"""

import contextlib
import json
import random
import secrets
import sqlite3
from collections.abc import Collection, Iterable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from torca import auto_queue, queue_store, repo_store, storyfile
from torca.config.load import load_config
from torca.config.resolve import ResolveError, project_for, resolved_choice
from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel, waits
from torca.control.tickets import QueueUse, TicketError, _creator
from torca.model import ItemState, TicketOverrides, WorkItem
from torca.plugins import ItemRef
from torca.queue_spec import NEW, QueueSpec
from torca.redact import redact, redact_model
from torca.store import BadRepeat, DependencyCycle, NotAReview, Store, StoreError
from torca.tracker_priority import tracker_value


@dataclass(frozen=True)
class ExistingTicket:
    """The ticket a story ticket's ``external_ref`` already names: it is left as it is."""

    id: int
    state: ItemState
    verdict: str | None = None


@dataclass(frozen=True)
class PlannedTicket:
    """One ticket of a checked story file, with its project resolved."""

    ref: str
    title: str
    project: str
    story: storyfile.StoryTicket
    #: The ticket's own queue, else the file's.
    queue: QueueSpec | None = None
    #: Set when the ticket's ``external_ref`` is in the store: nothing is added or changed for it.
    existing: ExistingTicket | None = None


@dataclass(frozen=True)
class ImportPlan:
    """A story file without problems, ready to be previewed or added. Tickets in file order."""

    config: TorcaConfig
    store: Store
    #: The file's name, or ``stdin``.
    name: str
    tickets: list[PlannedTicket]
    #: What is allowed but probably not meant (``push_to`` with ``touches``).
    warnings: list[storyfile.Problem] = field(default_factory=list)
    #: Where the tickets that name no queue go (QUEUE-NAME); read when the file was checked.
    placement: auto_queue.Placement = field(default_factory=auto_queue.Placement)

    @property
    def new(self) -> list[PlannedTicket]:
        """The tickets that would be added: those whose ``external_ref`` is not in the store."""
        return [t for t in self.tickets if t.existing is None]


class Note(ViewModel):
    """A warning about one ticket of the file."""

    ref: str
    field: str
    message: str


class RefResult(ViewModel):
    """What became of one ref: its ticket, whether this call made it, and its state now."""

    id: int
    created: bool
    state: ItemState


def _notes(warnings: list[storyfile.Problem]) -> list[Note]:
    return [Note(ref=w.ref, field=w.field, message=w.message) for w in warnings]


class ImportView(ViewModel):
    """What ``ticket add --from`` added: the batch id and the ticket id of each ref.

    ``tickets`` has every ref of the file, also those whose ``external_ref`` existed; ``refs``
    says per ref whether this call made the ticket. ``batch`` is ``None`` when nothing was added.
    """

    batch: str | None
    tickets: dict[str, int]
    refs: dict[str, RefResult] = Field(default_factory=dict)
    warnings: list[Note] = Field(default_factory=list)
    #: The queue of each ref that named one (its own, or the file's); left out without any.
    ticket_queues: dict[str, str] = Field(default_factory=dict)
    #: The queues the file used, once each; left out without any.
    queues: list[QueueUse] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def _terse(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out: dict[str, Any] = handler(self)
        if not self.queues:
            out.pop("queues", None)
            out.pop("ticket_queues", None)
        return out


class PreviewTicket(ViewModel):
    ref: str
    title: str
    project: str
    #: ``resolved_choice`` of the ticket, or ``{"error": ...}`` when it cannot resolve.
    resolved: dict[str, Any]
    #: The queue the ticket would be put in (made if missing), when it names one. Left ``None``
    #: for a ticket that goes into a new queue: its name is drawn when the tickets are added.
    queue: str | None = None
    #: The ticket would be put in the one new queue of the call (``queue: new``, or a file
    #: without a queue that adds two or more tickets).
    new_queue: bool = False
    #: Refs of the file and ids of existing tickets.
    after: list[int | str]
    external_ref: str | None = None
    #: The ticket's id and state when its ``external_ref`` exists (it is then not added); else
    #: ``None``, and ``created`` says that the call would make it.
    id: int | None = None
    created: bool = True
    state: ItemState | None = None
    #: What the ticket would wait for and why (``docs/writing-tickets.md``); empty for a ticket
    #: that exists. ``wait_notes`` says what the check cannot tell.
    would_wait_for: list[waits.Wait] = Field(default_factory=list)
    wait_notes: list[str] = Field(default_factory=list)


class PreviewView(ViewModel):
    """What ``ticket add --from --dry-run`` shows."""

    state: ItemState
    tickets: list[PreviewTicket]
    warnings: list[Note] = Field(default_factory=list)
    #: The refs of the tickets that would go into one new queue made by the call (it has no name
    #: yet); empty when the call makes none.
    new_queue: list[str] = Field(default_factory=list)


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except (
        StoreError,
        sqlite3.Error,
        OSError,
        queue_store.QueueConflict,
        queue_store.QueueNotFound,
    ) as error:
        raise TicketError(str(error)) from error


def _open(config_path: str | None) -> tuple[TorcaConfig, Store]:
    config = load_config(config_path)
    with _errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        repo_store.ensure_imported(store, config, actor=_creator())
        return config, store


def _item(ticket: storyfile.StoryTicket, project: str) -> WorkItem:
    now = datetime.now(UTC)
    return WorkItem(
        ref=ItemRef(tracker="storyfile", id=ticket.ref),
        repo=ticket.repo,
        project=project,
        title=ticket.title,
        created_at=now,
        updated_at=now,
        overrides=_overrides(ticket),
    )


def _overrides(ticket: storyfile.StoryTicket) -> TicketOverrides:
    return TicketOverrides(
        model=ticket.model, timeout_s=ticket.timeout_s, max_turns=ticket.max_turns
    )


def _stage_repos(
    config: TorcaConfig,
    store: Store,
    document: storyfile.StoryFile,
    default_repo: str | None,
    may_register: bool,
) -> list[storyfile.Problem]:
    """Turn the ``repo`` of each ticket into the name of its repository, as ``ticket add`` does
    (LEAN-REPOS-DB). An address that is not known yet gets the name it will have: its profile is
    put in ``config.projects`` for the checks and the preview, and :func:`create` registers it
    (without ``may_register`` it is a problem). A ticket with neither ``project`` nor ``repo``
    takes ``default_repo`` (the ``origin`` of the caller's checkout). Writes nothing."""
    problems: list[storyfile.Problem] = []
    new: dict[str, str] = {}  # the key of an address of this file -> the name it gets
    chosen: dict[str, tuple[str, str]] = {}  # that key -> (ref, publisher) of the first to give one
    with store.read() as db:
        for ticket in document.tickets:
            if ticket.project is None and ticket.repo is None and default_repo:
                ticket.repo = default_repo
            if ticket.repo is None or ticket.project is not None:
                continue
            if ticket.repo in config.projects:
                ticket.project, ticket.repo = ticket.repo, None
                continue
            try:
                name, key, profile, known = repo_store.planned(
                    db,
                    config,
                    ticket.repo,
                    taken=new.values(),
                    publisher=ticket.publisher,
                    option="the ticket's `publisher`",
                )
            except repo_store.RepoError as error:
                problems.append(storyfile.Problem(ticket.ref, "repo", str(error)))
                continue
            if not known:
                if not may_register:
                    message = "unknown repository; add it first with `torca repo add`"
                    problems.append(storyfile.Problem(ticket.ref, "repo", message))
                    continue
                if ticket.publisher:
                    first = chosen.setdefault(key, (ticket.ref, ticket.publisher))
                    if first[1] != ticket.publisher:
                        message = (
                            f'ticket "{first[0]}" gives publisher "{first[1]}" for the same new '
                            "repository: give one publisher for it"
                        )
                        problems.append(storyfile.Problem(ticket.ref, "publisher", message))
                name = new.setdefault(key, name)
                config.projects.setdefault(name, profile)
            ticket.project, ticket.repo = name, None
    return problems


def read(
    config_path: str | None,
    source: str,
    *,
    text: str | None = None,
    default_repo: str | None = None,
    may_register: bool = True,
    allowed_repos: Collection[str] | None = None,
) -> ImportPlan:
    """Read and check the story file ``source`` (``-`` is stdin). Writes no ticket.

    With ``text``, that is the file and ``source`` only names it. With ``allowed_repos`` (an
    agent token's repositories), a ticket for another repository is a problem of the file, so
    none of its tickets are added. Raises :class:`~torca.storyfile.StoryFileError` with every
    problem of the file.
    """
    config, store = _open(config_path)
    document = storyfile.load(source) if text is None else storyfile.loads(text)
    with _errors():  # a caller with limits (the MCP server) cannot make a repository
        unknown = _stage_repos(config, store, document, default_repo, may_register)
    with _errors(), store.read() as db:
        existing = {row["id"] for row in db.execute("SELECT id FROM tickets")}
        named = _external_refs(document)
        known = _known_refs(db, named)
    said = {(p.ref, p.field) for p in unknown}
    problems = unknown + [
        p
        for p in storyfile.validate(document, config, existing, set(known))
        if (p.ref, p.field) not in said
    ]
    problems += _elsewhere(document, known)
    problems += _queue_problems(store, document, known)
    problems += _new_queue_problems(document)
    if problems:
        raise storyfile.StoryFileError(problems)
    tickets = []
    for story in document.tickets:
        project = project_for(_item(story, story.project or ""), config)
        assert project is not None  # noqa: S101 - validate checked it
        if allowed_repos is not None and project not in allowed_repos:
            problems.append(storyfile.Problem(story.ref, "project", _not_allowed_text(project)))
        found = known.get(story.external_ref or "")
        tickets.append(
            PlannedTicket(
                story.ref,
                story.title,
                project,
                story,
                story.queue or document.queue,
                None if found is None else ExistingTicket(found.id, found.state, found.verdict),
            )
        )
    if problems:  # a repository the caller's token does not cover: the whole file is refused
        raise storyfile.StoryFileError(problems)
    name = source if text is not None else "stdin" if source == "-" else Path(source).name
    plan = ImportPlan(config, store, name, tickets, storyfile.warnings(document))
    with _errors(), store.read() as db:
        placement = auto_queue.implicit(db, config, _entries(plan), store.clock())
    return replace(plan, placement=placement)


@dataclass(frozen=True)
class _Known:
    id: int
    state: ItemState
    project: str
    verdict: str | None = None


def _external_refs(document: storyfile.StoryFile) -> set[str]:
    """The external refs the file gives or names in ``after`` as ``ref:<external_ref>``."""
    names = {t.external_ref for t in document.tickets if t.external_ref is not None}
    for ticket in document.tickets:
        names.update(
            a.removeprefix(storyfile.EXTERNAL)
            for a in (*ticket.after, *ticket.after_pass, ticket.repeats)
            if isinstance(a, str) and a.startswith(storyfile.EXTERNAL)
        )
    return names


def _known_refs(db: sqlite3.Connection, names: set[str]) -> dict[str, _Known]:
    """The tickets of the store that have one of the external refs ``names``."""
    if not names:
        return {}
    rows = db.execute(
        "SELECT id, state, project, external_ref, verdict FROM tickets WHERE external_ref IN"
        " (SELECT value FROM json_each(?))",
        (json.dumps(sorted(names)),),
    )
    return {
        r["external_ref"]: _Known(r["id"], ItemState(r["state"]), r["project"], r["verdict"])
        for r in rows
    }


def _elsewhere(document: storyfile.StoryFile, known: dict[str, _Known]) -> list[storyfile.Problem]:
    """An ``external_ref`` that belongs to a ticket of another repository."""
    return [
        storyfile.Problem(ticket.ref, "external_ref", _elsewhere_text(found.id))
        for ticket in document.tickets
        if (found := known.get(ticket.external_ref or "")) is not None
        and found.project != ticket.project
    ]


def _not_allowed_text(project: str) -> str:
    return (
        f"this token may not add tickets to repository {project!r}: remove the ticket from the "
        "file, or ask for a token that covers it (`torca mcp token add NAME --repo ...`); "
        "nothing was added"
    )


def _elsewhere_text(ticket_id: int) -> str:
    return (
        f"belongs to ticket {ticket_id} of another repository: give this ticket another "
        "external_ref, or name that repository"
    )


def _queue_problems(
    store: Store, document: storyfile.StoryFile, known: dict[str, _Known]
) -> list[storyfile.Problem]:
    """A queue name no queue has (a hand-over never makes one with a name). A ticket that exists
    already is not added again, so its queue is not checked. Reads the store and writes nothing,
    so ``--dry-run`` reports it like any other problem."""
    problems: list[storyfile.Problem] = []
    with _errors(), store.read() as db:
        now = store.clock()
        for story in document.tickets:
            if story.external_ref in known:
                continue
            spec = story.queue or document.queue
            why = (
                None
                if spec is None or spec.is_new
                else queue_store.queue_spec_problem(db, spec, now)
            )
            if why is not None:
                problems.append(storyfile.Problem(story.ref, "queue", why))
    return problems


def _new_queue_problems(document: storyfile.StoryFile) -> list[storyfile.Problem]:
    """``queue: new`` with different details on tickets of one file: they share one queue."""
    problems: list[storyfile.Problem] = []
    first: QueueSpec | None = None
    for story in document.tickets:
        spec = story.queue or document.queue
        if spec is None or not spec.is_new or not spec.details():
            continue
        if first is None:
            first = spec
        elif (why := auto_queue.specs_problem([first, spec])) is not None:
            problems.append(storyfile.Problem(story.ref, "queue", why))
    return problems


def _entries(plan: ImportPlan) -> list[auto_queue.Entry]:
    """The tickets of ``plan`` for :func:`torca.auto_queue.implicit`."""
    return [
        auto_queue.Entry(
            t.ref,
            t.project,
            t.queue is not None and not t.queue.is_new,
            None if t.existing is None else plan.store.get_ticket(t.existing.id),
            new=t.queue is not None and t.queue.is_new,
        )
        for t in plan.tickets
    ]


def preview(
    plan: ImportPlan, *, approve: bool, pauses: waits.PausesReader | None = None
) -> PreviewView:
    """What each ticket would run with and wait for. Reads only: ``pauses`` replaces the read of
    the Bridge's pauses."""
    views = []
    would = waits.check(plan, pauses)
    state = ItemState.READY if approve else ItemState.HELD
    for ticket in plan.tickets:
        goes_new = (
            ticket.existing is None
            and ticket.ref in plan.placement.refs
            and plan.placement.queue is None
        )
        try:
            item = _item(ticket.story, ticket.project)
            resolved = resolved_choice(item, ticket.project, plan.config)
        except ResolveError as error:
            resolved = {"error": str(error)}
        views.append(
            PreviewTicket(
                ref=ticket.ref,
                title=ticket.title,
                project=ticket.project,
                resolved=resolved,
                queue=_preview_queue(plan, ticket, goes_new),
                new_queue=goes_new,
                after=ticket.story.after,
                external_ref=ticket.story.external_ref,
                id=None if ticket.existing is None else ticket.existing.id,
                created=ticket.existing is None,
                state=state if ticket.existing is None else ticket.existing.state,
                **would[ticket.ref].model_dump(),
            )
        )
    return redact_model(
        PreviewView(
            state=state,
            tickets=views,
            warnings=_notes(plan.warnings),
            new_queue=[v.ref for v in views if v.new_queue],
        )
    )


def _preview_queue(plan: ImportPlan, ticket: PlannedTicket, goes_new: bool) -> str | None:
    if goes_new:
        return None
    if ticket.existing is None and ticket.ref in plan.placement.refs:
        return plan.placement.queue
    if ticket.queue is not None:
        return ticket.queue.name
    return None


def _file_after(ticket: PlannedTicket) -> list[str]:
    """The refs of the file that a ticket waits for (not ``ref:<external_ref>`` ones)."""
    return [
        a
        for a in (*ticket.story.after, *ticket.story.after_pass, ticket.story.repeats)
        if isinstance(a, str) and not a.startswith(storyfile.EXTERNAL)
    ]


def _prerequisites_first(
    tickets: list[PlannedTicket], done: Iterable[str] = ()
) -> Iterator[PlannedTicket]:
    """The tickets in file order, except that each comes after the refs it names; ``done`` are
    refs that are there already."""
    waiting = list(tickets)
    done = set(done)
    while waiting:
        # There is always one: validate refused cycles and unknown refs.
        ticket = next(t for t in waiting if all(a in done for a in _file_after(t)))
        waiting.remove(ticket)
        done.add(ticket.ref)
        yield ticket


def _priority(config: TorcaConfig, project: str, given: int | None, word: str | None) -> int:
    """An explicit priority stands; without one a tracker word gives the mapped one, else 50."""
    if given is not None:
        return given
    return 50 if word is None else tracker_value(config, project, word)


def create(
    plan: ImportPlan,
    *,
    approve: bool,
    created_by: str | None = None,
    rng: random.Random | None = None,
) -> ImportView:
    """Add every new ticket of ``plan`` in one transaction, ``held``, or ``ready`` with
    ``approve``. A ticket whose ``external_ref`` exists is neither added nor changed, and its id
    serves the ``after`` of the others. A plan without new tickets writes nothing.

    ``created_by`` unset means the CLI user and the file's name. ``rng`` draws the name of a new
    queue (QUEUE-NAME); without it the system's random source does.
    """
    now = plan.store.clock().astimezone(UTC)
    batch = f"b-{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(2)}"
    if created_by is None:
        created_by = f"{_creator().removeprefix('cli:')} (story file {plan.name})"
    ids: dict[str, int] = {}
    results: dict[str, RefResult] = {}
    for ticket in plan.tickets:
        if ticket.existing is not None:
            ids[ticket.ref] = ticket.existing.id
            results[ticket.ref] = RefResult(
                id=ticket.existing.id, created=False, state=ticket.existing.state
            )
    queue_names: dict[str, str] = {}
    used: dict[str, QueueUse] = {}
    made: set[str] = set()
    fresh = plan.new
    entries = _entries(plan) if fresh else []
    if fresh:
        with _errors(), plan.store.transaction() as db:
            _add_all(
                plan,
                fresh,
                db,
                ids,
                results,
                queue_names,
                used,
                made,
                entries,
                rng,
                approve=approve,
                created_by=created_by,
                batch=batch,
                now=now,
            )
    added = any(r.created for r in results.values())
    return ImportView(
        batch=batch if added else None,
        tickets={t.ref: ids[t.ref] for t in plan.tickets},
        refs={t.ref: results[t.ref] for t in plan.tickets},
        warnings=_notes(plan.warnings),
        ticket_queues={t.ref: queue_names[t.ref] for t in plan.tickets if t.ref in queue_names},
        queues=list(used.values()),
    )


def _add_all(
    plan: ImportPlan,
    fresh: list[PlannedTicket],
    db: sqlite3.Connection,
    ids: dict[str, int],
    results: dict[str, RefResult],
    queue_names: dict[str, str],
    used: dict[str, QueueUse],
    made: set[str],
    entries: list[auto_queue.Entry],
    rng: random.Random | None,
    *,
    approve: bool,
    created_by: str,
    batch: str,
    now: datetime,
) -> None:
    # A repository the file named by its address is registered with the tickets.
    names: dict[str, str] = {}
    for project in dict.fromkeys(t.project for t in fresh):
        if db.execute("SELECT 1 FROM repos WHERE name = ?", (project,)).fetchone() is None:
            found = plan.config.projects.get(project)
            if found is not None and plan.config.file_projects.get(project) is None:
                publisher = next(
                    (
                        t.story.publisher
                        for t in fresh
                        if t.project == project and t.story.publisher
                    ),
                    None,
                )
                try:
                    names[project], _ = repo_store.register_in(
                        db, plan.config, found.repo, actor=created_by, at=now, publisher=publisher
                    )
                except repo_store.RepoError as error:
                    raise TicketError(str(error)) from None
    # Tickets that name no queue may go to one of the file (QUEUE-NAME), read in this transaction.
    placement = auto_queue.implicit(db, plan.config, entries, now)
    wants_new = (
        []
        if placement.queue is not None
        else [t.queue for t in fresh if t.queue is not None and t.queue.is_new]
    )
    if placement.makes_queue:
        wants_new.append(QueueSpec(name=NEW))
    drawn = auto_queue.NewQueue(rng, wants_new)
    for ticket in _prerequisites_first(fresh, ids):
        story = ticket.story
        project = names.get(ticket.project, ticket.project)
        try:
            row, created = plan.store.add_ticket(
                db=db,
                project=project,
                title=ticket.title,
                body=story.body,
                labels=story.labels,
                touches=story.touches,
                base=story.base,
                source=story.source,
                group=story.group,
                release=story.release,
                priority=_priority(
                    plan.config, ticket.project, story.priority, story.tracker_priority
                ),
                tracker_priority=story.tracker_priority,
                follows_tracker=story.priority is None,
                external_ref=story.external_ref,
                start_ref=story.start_ref,
                push_to=story.push_to,
                delivers=story.delivers,
                from_ref=story.from_ref,
                after=[_prerequisite(a, ids) for a in story.after],
                after_pass=[_prerequisite(a, ids) for a in story.after_pass],
                repeats=None if story.repeats is None else _prerequisite(story.repeats, ids),
                state=ItemState.READY if approve else ItemState.HELD,
                overrides=_overrides(story),
                created_by=created_by,
                batch=batch,
            )
        except (NotAReview, BadRepeat, DependencyCycle) as error:
            raise TicketError(f"ticket {redact(ticket.ref)}: {error}") from None
        ids[ticket.ref] = row.id
        results[ticket.ref] = RefResult(id=row.id, created=created, state=row.state)
        if not created:
            # Another call added it between the check and now: keep it, and make no queue for it.
            if row.project != project:
                raise TicketError(
                    f"external_ref of {redact(ticket.ref)}: {_elsewhere_text(row.id)}"
                )
            continue
        spec = ticket.queue
        if ticket.ref in placement.refs and (spec is None or spec.is_new):
            # The queue a hand-over made for the tickets of this file, or a new one.
            if placement.queue is not None:
                spec = (
                    QueueSpec(name=placement.queue)
                    if spec is None
                    else spec.model_copy(update={"name": placement.queue})
                )
            else:
                spec = spec or QueueSpec(name=NEW)
        if spec is not None:
            generated = spec.is_new
            if spec.is_new:
                try:
                    spec = drawn.resolve(db, spec, now)
                except queue_store.QueueConflict as error:
                    raise TicketError(f"queue of {redact(ticket.ref)}: {error}") from None
            # In the same transaction as the tickets: a refused ticket leaves no queue.
            hand = queue_store.hand_over_in(
                db, row.id, spec, now=now, actor=created_by, made=made, generated=generated
            )
            name = hand.queue.name
            queue_names[ticket.ref] = name
            if hand.created:
                made.add(hand.queue.id)
            before = used.get(name)
            used[name] = QueueUse(
                name=name,
                created=hand.created or (before is not None and before.created),
                settings_kept=hand.settings_kept or (before is not None and before.settings_kept),
            )
        elif (kept := queue_store.queue_name_of_in(db, row, plan.config)) is not None:
            # Its repository has a queue a person gave it: the answer names that one.
            queue_names[ticket.ref] = kept
            used.setdefault(kept, QueueUse(name=kept, created=False))


def _prerequisite(wanted: int | str, ids: dict[str, int]) -> int | str:
    """A ticket id, or the external ref the store looks up; a ref of the file is its id."""
    if isinstance(wanted, int):
        return wanted
    if wanted.startswith(storyfile.EXTERNAL):
        return wanted.removeprefix(storyfile.EXTERNAL)
    return ids[wanted]


def held_in_batch(config_path: str | None, batch: str) -> list[int]:
    """The ids of the ``held`` tickets of ``batch``; :class:`NotFound` for an unknown batch."""
    _, store = _open(config_path)
    with _errors(), store.read() as db:
        rows = db.execute(
            "SELECT id, state FROM tickets WHERE batch = ? ORDER BY id", (batch,)
        ).fetchall()
    if not rows:
        raise NotFound(f"no batch {batch}")
    return [row["id"] for row in rows if row["state"] == ItemState.HELD.value]
