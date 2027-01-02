"""``torca repo``: the repository profiles, read-only, and ``repo fold``.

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
from datetime import UTC, datetime
from urllib.parse import urlsplit

from pydantic import JsonValue

from torca import queue_store, repo_store
from torca import queues as rules
from torca.bases import check_base, known_base
from torca.config.resolve import ResolveError, _repo_slug, required_sections, resolved_choice
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.contracts.parts import ItemRef
from torca.control import NotFound, ViewModel
from torca.control.queues import QueueError, actor_here, open_queues
from torca.model import ItemState, WorkItem
from torca.redact import redact_model
from torca.store import Store, StoreError

__all__ = [
    "FoldTicket",
    "FoldView",
    "RepoAddView",
    "RepoListView",
    "RepoSetView",
    "RepoShowView",
    "RepoSummary",
    "RepoSummaryView",
    "RepoView",
    "add_repo",
    "fold_repo",
    "list_repos",
    "read_repos",
    "remove_repo",
    "set_repo",
    "show_repo",
    "summarize_repos",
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
    #: ``None``: the repository's default branch, which the Bridge has not read yet.
    base_branch: str | None
    #: ``None``: the route of ``[defaults]``.
    route: str | None = None
    #: How it came to be: ``file`` (imported), ``ticket`` or ``cli``; ``None`` before the import.
    how: str | None = None
    created_by: str | None = None
    created_at: str | None = None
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
    with store.read() as db:
        made = {e.name: e for e in repo_store.rows(db)} if repo_store.imported(db) else {}
    return [
        RepoView(
            name=name,
            address=config.projects[name].repo,
            publisher=config.projects[name].publisher,
            base_branch=known_base(config.projects[name]),
            route=config.projects[name].route,
            how=made[name].how if name in made else None,
            created_by=made[name].created_by if name in made else None,
            created_at=made[name].created_at if name in made else None,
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


class RepoSummary(ViewModel):
    """What a planning agent needs of a repository before it writes a ticket for it. Every
    field is always present; ``None`` is unknown or not set (never a guess). No token, secret
    name or local path."""

    name: str
    #: The network address without a user name or token; ``None`` for a repository on the
    #: Bridge's own disk (a path or ``file:``), which is not shown.
    address: str | None
    #: ``None``: the repository's default branch, which the Bridge has not read yet.
    base_branch: str | None
    #: The name of the queue its tickets that no person moved are in; ``None`` before the store
    #: has queues.
    queue: str | None
    #: What a ticket of this repository runs with when it names nothing: the repository's own
    #: value, else ``[defaults]``.
    #: ``None`` for the four values when the repository cannot resolve (an unknown runner).
    model: str | None
    timeout_s: float | None
    max_turns: int | None
    #: ``None``: no cap, or the runner does not enforce budgets (the job runs without one).
    budget_usd: float | None
    #: The headings its tickets need: its own list, else the Bridge's.
    required_sections: list[str]
    #: A pause of the repository, or of everything, is in force; ``None``: the pauses could not
    #: be read.
    paused: bool | None
    running: int
    ready: int
    held: int


_NETWORK_SCHEMES = ("http", "https", "ssh", "git", "git+ssh", "ssh+git")
_SCP_FORM = re.compile(r"(?:[^@/\s:]+@)?([^@/\s:.][^@/\s:]+):(?!//)(\S*)")


def public_address(address: str) -> str | None:
    """The address as an agent may see it: no user name or token, and ``None`` for a local
    repository (an absolute or relative path, ``file:``), whose path is the Bridge's."""
    if "://" in address:
        parts = urlsplit(address)
        if parts.scheme.lower() not in _NETWORK_SCHEMES or not parts.hostname:
            return None
        host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
        netloc = host if parts.port is None else f"{host}:{parts.port}"
        return parts._replace(netloc=netloc).geturl()
    if address.startswith(("/", ".", "~", "file:")):
        return None
    scp = _SCP_FORM.fullmatch(address)
    if scp is None:
        return None
    return f"{scp.group(1)}:{scp.group(2)}"


class RepoSummaryView(ViewModel):
    repos: list[RepoSummary]
    #: The sections every ticket body needs (one list for the installation).
    required_sections: list[str]


def summarize_repos(config_path: str | None = None) -> RepoSummaryView:
    """:func:`list_repos` with the defaults a ticket gets, its queue and whether it is paused."""
    from torca.control import pauses

    config, store = open_queues(config_path)
    with _errors():
        views = _views(config, store)
        try:
            lookup: queue_store.QueueMap | None = queue_store.queue_map(store, config)
        except queue_store.QueueNotFound:
            lookup = None
    scopes = pauses.active_scopes(config)
    now = datetime.now(UTC)
    out = []
    for view in views:
        # The resolver is the one source of what a ticket that names nothing runs with.
        blank = WorkItem(
            ref=ItemRef(tracker="lookup", id="-"),
            project=view.name,
            title="-",
            created_at=now,
            updated_at=now,
        )
        try:
            chosen = resolved_choice(blank, view.name, config)
        except ResolveError:
            chosen = {"model": None, "limits": {}}
        limits = chosen["limits"]
        out.append(
            RepoSummary(
                name=view.name,
                address=public_address(view.address),
                base_branch=view.base_branch,
                queue=None if lookup is None else lookup.project_queue(view.name).name,
                model=chosen["model"],
                timeout_s=limits.get("timeout_s"),
                max_turns=limits.get("max_turns"),
                budget_usd=limits.get("budget_usd"),
                required_sections=required_sections(config, view.name),
                paused=None if scopes is None else bool({"all", f"repo:{view.name}"} & scopes),
                running=view.running,
                ready=view.ready,
                held=view.held,
            )
        )
    return redact_model(
        RepoSummaryView(repos=out, required_sections=list(config.tickets.required_sections))
    )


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


class RepoAddView(ViewModel):
    """The result of ``repo add``: the repository, and whether this call made it."""

    repo: RepoView
    created: bool


class RepoSetView(ViewModel):
    """The result of ``repo set``: per changed setting its ``old`` and ``new`` value; empty (and
    nothing written) when the repository had every value already."""

    name: str
    changed: dict[str, dict[str, JsonValue]]


def _store_of(config_path: str | None) -> tuple[TorcaConfig, Store]:
    config, store = open_queues(config_path)
    if store.read_only:
        raise QueueError("the store is open read-only here; run this on the Bridge")
    return config, store


def add_repo(
    config_path: str | None,
    address: str,
    *,
    name: str | None = None,
    values: dict[str, JsonValue] | None = None,
) -> RepoAddView:
    """``repo add``: register a repository (an address; any setting may be given). An address
    that is a repository already returns it with ``created`` False."""
    config, store = _store_of(config_path)
    with _errors():
        try:
            entry, created = repo_store.add(
                store, config, address, name=name, actor=actor_here(), values=values
            )
        except repo_store.RepoError as error:
            raise QueueError(str(error)) from None
        with store.read() as db:
            repo_store.apply(config, db)
        view = next(v for v in _views(config, store) if v.name == entry.name)
    return RepoAddView(repo=view, created=created)


def set_repo(
    config_path: str | None,
    name: str,
    values: dict[str, JsonValue],
    *,
    unset: tuple[str, ...] = (),
    operator: bool = True,
) -> RepoSetView:
    """``repo set``: change settings of ``name``. Settings that run a command or name a path need
    ``operator`` (the command line on the Bridge, not a web request)."""
    config, store = _store_of(config_path)
    with _errors():
        try:
            changed = repo_store.set_values(
                store, config, name, values, unset=unset, actor=actor_here(), operator=operator
            )
        except repo_store.RepoError as error:
            raise QueueError(str(error)) from None
    return RepoSetView(name=name, changed=changed)


def remove_repo(config_path: str | None, name: str) -> None:
    """``repo remove``; refused while the repository has an open ticket."""
    _config, store = _store_of(config_path)
    with _errors():
        try:
            repo_store.remove(store, name, actor=actor_here())
        except repo_store.RepoError as error:
            raise QueueError(str(error)) from None
