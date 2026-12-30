"""``torca repo``: the repository profiles, read-only, and ``repo fold`` (LEAN-REPOS-CONFIG).

A profile is a ``[repos.<name>]`` table of ``torca.toml`` (also ``[projects.<name>]``, the old
name). The name stays the stored key of its tickets, tags and job keys; only what people read
says "repository". The command line calls these functions.
"""

from __future__ import annotations

import contextlib
import re
import sqlite3
from collections import Counter
from collections.abc import Iterator
from urllib.parse import urlsplit

from torca import queue_store
from torca import queues as rules
from torca.bases import check_base
from torca.config.resolve import _repo_slug
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.control import NotFound, ViewModel
from torca.control.queues import QueueError, actor_here, open_queues
from torca.model import ItemState
from torca.store import Store, StoreError

__all__ = [
    "FoldTicket",
    "FoldView",
    "RepoListView",
    "RepoShowView",
    "RepoView",
    "fold_repo",
    "list_repos",
    "read_repos",
    "show_repo",
]

_RUNNING = (ItemState.CLAIMED, ItemState.RUNNING)
#: Tickets of the old profile that ``fold`` leaves alone: they run, or may run again.
_LEFT = (
    ItemState.CLAIMED,
    ItemState.RUNNING,
    ItemState.IN_REVIEW,
    ItemState.BLOCKED,
    ItemState.RETRY,
)


class RepoView(ViewModel):
    """One repository profile, with the tickets it holds."""

    name: str
    #: The repository address (``repo`` of the profile).
    address: str
    publisher: str
    base_branch: str
    running: int
    ready: int
    held: int


class RepoListView(ViewModel):
    repos: list[RepoView]


class RepoShowView(ViewModel):
    repo: RepoView
    #: The id and name of the queue its tickets that no person moved are in; ``None`` before the
    #: store has queues.
    queue: str | None
    queue_name: str | None
    #: The profile's own settings, secrets as references.
    settings: ProjectConfig


class FoldTicket(ViewModel):
    id: int
    state: str
    title: str


class FoldView(ViewModel):
    old: str
    into: str
    queue: str
    base: str | None
    dry_run: bool
    #: The held and ready tickets that moved (``dry_run``: that would move), in line order.
    moved: list[FoldTicket]
    #: The tickets of ``old`` that were left alone because they run, or may run again.
    left: list[FoldTicket]


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except queue_store.QueueNotFound as error:
        raise NotFound(str(error)) from error
    except (rules.QueueRuleError, queue_store.QueueConflict) as error:
        raise QueueError(str(error)) from error
    except (StoreError, sqlite3.Error, OSError) as error:
        raise QueueError(str(error)) from error


def _views(config: TorcaConfig, store: Store) -> list[RepoView]:
    counts: Counter[tuple[str, str]] = Counter()
    for ticket in store.list_tickets([ItemState.HELD, ItemState.READY, *_RUNNING], bodies=False):
        kind = "running" if ticket.state in _RUNNING else ticket.state.value
        counts[(ticket.project, kind)] += 1
    return [
        RepoView(
            name=name,
            address=config.projects[name].repo,
            publisher=config.projects[name].publisher,
            base_branch=config.projects[name].base_branch,
            running=counts[(name, "running")],
            ready=counts[(name, "ready")],
            held=counts[(name, "held")],
        )
        for name in sorted(config.projects)
    ]


def list_repos(config_path: str | None = None) -> RepoListView:
    """Every repository profile, by name, with its tickets running, ready and held."""
    config, store = open_queues(config_path)
    with _errors():
        return RepoListView(repos=_views(config, store))


def read_repos(config: TorcaConfig, store: Store) -> list[RepoView]:
    """:func:`list_repos` for a caller that holds the config and store, and writes nothing (the
    web connector)."""
    with _errors():
        return _views(config, store)


def show_repo(config_path: str | None, name: str) -> RepoShowView:
    """One profile. Raises :class:`~torca.control.NotFound` for an unknown name."""
    config, store = open_queues(config_path)
    if name not in config.projects:
        raise NotFound(f"no repository profile {name!r} in the config")
    with _errors():
        view = next(v for v in _views(config, store) if v.name == name)
        try:
            queue = queue_store.queue_map(store, config).project_queue(name)
        except queue_store.QueueNotFound:
            queue = None
        return RepoShowView(
            repo=view,
            queue=None if queue is None else queue.id,
            queue_name=None if queue is None else queue.name,
            settings=config.projects[name],
        )


def _address_key(address: str) -> tuple[str, str]:
    """``(host, owner/name)`` of a repository address (a URL or an scp-style one); the host is
    empty for a bare ``owner/name``."""
    text = address.strip().rstrip("/").removesuffix(".git")
    host = ""
    if "://" in text:
        host = (urlsplit(text).hostname or "").lower()
    elif match := re.match(r"^[^/@\s]+@([^/:\s]+):", text):
        host = match.group(1).lower()
    return host, _repo_slug(address)


def _same_address(a: str, b: str) -> bool:
    return _address_key(a) == _address_key(b)


def fold_repo(
    config_path: str | None,
    old: str,
    *,
    into: str,
    queue: str,
    base: str | None = None,
    dry_run: bool = False,
    actor: str | None = None,
) -> FoldView:
    """Move the held and ready tickets of profile ``old`` into profile ``into``.

    Each one gets the stored key ``into``, goes to queue ``queue`` (which must exist) and, with
    ``base``, names that base; one ticket event says who, when, and the old and new values. The
    line order stays: it does not depend on the profile. Both profiles must have the same
    repository address. Tickets that are claimed, running, in review, blocked or waiting for a
    retry are left alone and listed; running it again moves them once they are held or ready.
    Nothing is written for ``dry_run`` or when no ticket is left to move.
    """
    config, store = open_queues(config_path)
    for name in (old, into):
        if name not in config.projects:
            raise NotFound(f"no repository profile {name!r} in the config")
    if old == into:
        raise QueueError("give another profile to fold into")
    if not _same_address(config.projects[old].repo, config.projects[into].repo):
        raise QueueError(
            f"{old!r} and {into!r} have different repository addresses: a fold only joins "
            "two profiles of one repository"
        )
    if base is not None:
        try:
            base = check_base(base)
        except ValueError as error:
            raise QueueError(f"base: {error}") from None
    who = actor or actor_here()
    with _errors(), store.transaction() as db:
        target, _ = queue_store.find_queue_in(db, queue, store.clock())
        waiting = Store.line(db, old)
        lookup = queue_store.queue_map_in(db, config)
        left = [
            FoldTicket(id=t.id, state=t.state.value, title=t.title)
            for t in Store.tickets_of(db, old, _LEFT)
        ]
        moved = [FoldTicket(id=t.id, state=t.state.value, title=t.title) for t in waiting]
        if not dry_run:
            now = store.clock()
            for ticket in waiting:
                before = lookup.of(ticket)
                Store.set_ticket_project(db, ticket.id, into)
                if base is not None:
                    Store.edit_ticket(db, ticket.id, base=base)
                queue_store.move_ticket_in(
                    db, ticket.id, target.id, now=now, actor=who, config=config
                )
                store.record(
                    db,
                    ticket.id,
                    "comment",
                    body=(
                        f"folded from {old} into {into}, queue {before.name} -> {target.name}"
                        + (f", base {ticket.base} -> {base}" if base is not None else "")
                        + f", by {who}"
                    ),
                    data={
                        "change": "fold",
                        "by": who,
                        "old_project": old,
                        "new_project": into,
                        "old_queue": before.id,
                        "new_queue": target.id,
                        **({"old_base": ticket.base, "new_base": base} if base is not None else {}),
                    },
                )
    return FoldView(
        old=old, into=into, queue=target.name, base=base, dry_run=dry_run, moved=moved, left=left
    )
