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

from torca import storyfile
from torca.config.load import load_config
from torca.config.resolve import ResolveError, project_for, resolved_choice
from torca.config.schema import TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control.tickets import TicketError, _creator
from torca.model import ItemState, TicketOverrides, WorkItem
from torca.plugins import ItemRef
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


class PreviewTicket(ViewModel):
    ref: str
    title: str
    project: str
    #: ``resolved_choice`` of the ticket, or ``{"error": ...}`` when it cannot resolve.
    resolved: dict[str, Any]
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
    except (StoreError, sqlite3.Error, OSError) as error:
        raise TicketError(str(error)) from error


def _open(config_path: str | None) -> tuple[TorcaConfig, Store]:
    config = load_config(config_path)
    with _errors():
        return config, Store.in_data_dir(config.bridge.data_dir)


def _item(ticket: storyfile.StoryTicket, project: str) -> WorkItem:
    now = datetime.now(UTC)
    return WorkItem(
        ref=ItemRef(tracker="storyfile", id=ticket.ref),
        repo=ticket.repo,
        project=project,
        title=ticket.title,
        created_at=now,
        updated_at=now,
        overrides=TicketOverrides(tier=ticket.tier, size=ticket.size),
    )


def read(config_path: str | None, source: str, *, text: str | None = None) -> ImportPlan:
    """Read and check the story file ``source`` (``-`` is stdin). Writes no ticket.

    With ``text``, that is the file and ``source`` only names it. Raises
    :class:`~torca.storyfile.StoryFileError` with every problem of the file.
    """
    config, store = _open(config_path)
    document = storyfile.load(source) if text is None else storyfile.loads(text)
    with _errors(), store.read() as db:
        existing = {row["id"] for row in db.execute("SELECT id FROM tickets")}
    if problems := storyfile.validate(document, config, existing):
        raise storyfile.StoryFileError(problems)
    tickets = []
    for story in document.tickets:
        project = project_for(_item(story, story.project or ""), config)
        assert project is not None  # noqa: S101 - validate checked it
        tickets.append(PlannedTicket(story.ref, story.title, project, story))
    name = source if text is not None else "stdin" if source == "-" else Path(source).name
    return ImportPlan(config, store, name, tickets)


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
    with _errors(), plan.store.transaction() as db:
        for ticket in _prerequisites_first(plan.tickets):
            story = ticket.story
            row, _ = plan.store.add_ticket(
                db=db,
                project=ticket.project,
                title=ticket.title,
                body=story.body,
                labels=story.labels,
                touches=story.touches,
                source=story.source,
                group=story.group,
                release=story.release,
                priority=_priority(
                    plan.config, ticket.project, story.priority, story.tracker_priority
                ),
                tracker_priority=story.tracker_priority,
                follows_tracker=story.priority is None and story.tracker_priority is not None,
                after=[ids[a] if isinstance(a, str) else a for a in story.after],
                overrides=TicketOverrides(tier=story.tier, size=story.size),
                state=ItemState.READY if approve else ItemState.HELD,
                created_by=created_by,
                batch=batch,
            )
            ids[ticket.ref] = row.id
    return ImportView(batch=batch, tickets={t.ref: ids[t.ref] for t in plan.tickets})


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
