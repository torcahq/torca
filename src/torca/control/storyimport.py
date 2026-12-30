"""``torca ticket add --from``: a story file becomes tickets, all or none (SPEC §5.1b, R29, R30).

The file is read and checked by :mod:`torca.storyfile`. Its tickets are added in one store
transaction with one batch id, ``held`` until a person approves them.
"""

import contextlib
import secrets
import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer

from torca import queue_store, repo_store, storyfile
from torca.config.load import load_config
from torca.config.resolve import ResolveError, project_for, resolved_choice
from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control.tickets import QueueUse, TicketError, _creator
from torca.model import ItemState, TicketOverrides, WorkItem
from torca.plugins import ItemRef
from torca.queue_spec import QueueSpec
from torca.redact import redact_model
from torca.store import Store, StoreError
from torca.tracker_priority import tracker_value


@dataclass(frozen=True)
class PlannedTicket:
    """One ticket of a checked story file, with its project resolved."""

    ref: str
    title: str
    project: str
    story: storyfile.StoryTicket
    #: The ticket's own queue, else the file's.
    queue: QueueSpec | None = None


@dataclass(frozen=True)
class ImportPlan:
    """A story file without problems, ready to be previewed or added. Tickets in file order."""

    config: TorcaConfig
    store: Store
    #: The file's name, or ``stdin``.
    name: str
    tickets: list[PlannedTicket]


class ImportView(ViewModel):
    """What ``ticket add --from`` added: the batch id and the ticket id of each ref."""

    batch: str
    tickets: dict[str, int]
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
    #: The queue the ticket would be put in (made if missing), when it names one.
    queue: str | None = None
    #: Refs of the file and ids of existing tickets.
    after: list[int | str]


class PreviewView(ViewModel):
    """What ``ticket add --from --dry-run`` shows."""

    state: ItemState
    tickets: list[PreviewTicket]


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
        overrides=TicketOverrides(model=ticket.model),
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
                    db, config, ticket.repo, taken=new.values()
                )
            except repo_store.RepoError as error:
                problems.append(storyfile.Problem(ticket.ref, "repo", str(error)))
                continue
            if not known:
                if not may_register:
                    message = "unknown repository; add it first with `torca repo add`"
                    problems.append(storyfile.Problem(ticket.ref, "repo", message))
                    continue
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
) -> ImportPlan:
    """Read and check the story file ``source`` (``-`` is stdin). Writes no ticket.

    With ``text``, that is the file and ``source`` only names it. Raises
    :class:`~torca.storyfile.StoryFileError` with every problem of the file.
    """
    config, store = _open(config_path)
    document = storyfile.load(source) if text is None else storyfile.loads(text)
    with _errors():  # a caller with limits (the MCP server) cannot make a repository
        unknown = _stage_repos(config, store, document, default_repo, may_register)
    with _errors(), store.read() as db:
        existing = {row["id"] for row in db.execute("SELECT id FROM tickets")}
    said = {(p.ref, p.field) for p in unknown}
    problems = unknown + [
        p for p in storyfile.validate(document, config, existing) if (p.ref, p.field) not in said
    ]
    problems += _queue_problems(store, document)
    if problems:
        raise storyfile.StoryFileError(problems)
    tickets = []
    for story in document.tickets:
        project = project_for(_item(story, story.project or ""), config)
        assert project is not None  # noqa: S101 - validate checked it
        tickets.append(
            PlannedTicket(story.ref, story.title, project, story, story.queue or document.queue)
        )
    name = source if text is not None else "stdin" if source == "-" else Path(source).name
    return ImportPlan(config, store, name, tickets)


def _queue_problems(store: Store, document: storyfile.StoryFile) -> list[storyfile.Problem]:
    """A queue name that a deleted queue still holds, or that is the old name of another queue.
    Reads the store and writes nothing, so ``--dry-run`` reports it like any other problem."""
    problems: list[storyfile.Problem] = []
    with _errors(), store.read() as db:
        now = store.clock()
        for story in document.tickets:
            spec = story.queue or document.queue
            why = None if spec is None else queue_store.queue_spec_problem(db, spec, now)
            if why is not None:
                problems.append(storyfile.Problem(story.ref, "queue", why))
    return problems


def preview(plan: ImportPlan, *, approve: bool) -> PreviewView:
    """What each ticket would run with and wait for."""
    views = []
    for ticket in plan.tickets:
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
                queue=None if ticket.queue is None else ticket.queue.name,
                after=ticket.story.after,
            )
        )
    state = ItemState.READY if approve else ItemState.HELD
    return redact_model(PreviewView(state=state, tickets=views))


def _prerequisites_first(tickets: list[PlannedTicket]) -> Iterator[PlannedTicket]:
    """The tickets in file order, except that each comes after the refs it names."""
    waiting = list(tickets)
    done: set[str] = set()
    while waiting:
        # There is always one: validate refused cycles and unknown refs.
        ticket = next(
            t for t in waiting if all(a in done for a in t.story.after if isinstance(a, str))
        )
        waiting.remove(ticket)
        done.add(ticket.ref)
        yield ticket


def _priority(config: TorcaConfig, project: str, given: int | None, word: str | None) -> int:
    """An explicit priority stands; without one a tracker word gives the mapped one, else 50."""
    if given is not None:
        return given
    return 50 if word is None else tracker_value(config, project, word)


def create(plan: ImportPlan, *, approve: bool, created_by: str | None = None) -> ImportView:
    """Add every ticket of ``plan`` in one transaction, ``held``, or ``ready`` with ``approve``.

    ``created_by`` unset means the CLI user and the file's name.
    """
    now = plan.store.clock().astimezone(UTC)
    batch = f"b-{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(2)}"
    if created_by is None:
        created_by = f"{_creator().removeprefix('cli:')} (story file {plan.name})"
    ids: dict[str, int] = {}
    queue_names: dict[str, str] = {}
    used: dict[str, QueueUse] = {}
    made: set[str] = set()
    with _errors(), plan.store.transaction() as db:
        # A repository the file named by its address is registered with the tickets.
        names: dict[str, str] = {}
        for project in dict.fromkeys(t.project for t in plan.tickets):
            if db.execute("SELECT 1 FROM repos WHERE name = ?", (project,)).fetchone() is None:
                found = plan.config.projects.get(project)
                if found is not None and plan.config.file_projects.get(project) is None:
                    try:
                        names[project], _ = repo_store.register_in(
                            db, plan.config, found.repo, actor=created_by, at=now
                        )
                    except repo_store.RepoError as error:
                        raise TicketError(str(error)) from None
        for ticket in _prerequisites_first(plan.tickets):
            story = ticket.story
            row, _ = plan.store.add_ticket(
                db=db,
                project=names.get(ticket.project, ticket.project),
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
                after=[ids[a] if isinstance(a, str) else a for a in story.after],
                state=ItemState.READY if approve else ItemState.HELD,
                overrides=TicketOverrides(model=story.model),
                created_by=created_by,
                batch=batch,
            )
            ids[ticket.ref] = row.id
            if ticket.queue is not None:
                # In the same transaction as the tickets: a refused ticket leaves no queue.
                hand = queue_store.hand_over_in(
                    db,
                    row.id,
                    ticket.queue,
                    now=now,
                    actor=created_by,
                    made=made,
                )
                name = hand.queue.name
                queue_names[ticket.ref] = name
                if hand.created:
                    made.add(hand.queue.id)
                before = used.get(name)
                used[name] = QueueUse(
                    name=name,
                    created=hand.created or (before is not None and before.created),
                    settings_kept=hand.settings_kept
                    or (before is not None and before.settings_kept),
                )
    return ImportView(
        batch=batch,
        tickets={t.ref: ids[t.ref] for t in plan.tickets},
        ticket_queues={t.ref: queue_names[t.ref] for t in plan.tickets if t.ref in queue_names},
        queues=list(used.values()),
    )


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
