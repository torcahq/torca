"""``torca promote``: push waiting results from torca repos to GitHub and open their pull requests.

:func:`promote_target` builds where one project's result branches go, from ``torca.toml``; the
reconciler's ``on_pass`` hook uses it too, so it knows nothing of the command line.
:func:`promote_tickets` promotes a list of tickets (or every waiting one) with
:func:`torca.promote.promote` and returns one row per ticket. :func:`promote_batch_tickets`
promotes a story-file batch as one pull request (:mod:`torca.core.batch_promote`). Both run on the
Bridge.
"""

import contextlib
import sqlite3
from collections.abc import Iterator, Sequence
from typing import Literal, cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca import plugins
from torca.codestore import CodeStore, CodeStoreError
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.control import ChecksFailed, PolicyRefused, ViewModel
from torca.control.tickets import _creator
from torca.core.batch_promote import BatchError, batch_tickets, promote_batch
from torca.forges import Forge, is_forge
from torca.paths import data_dir, installation_id, repos_dir
from torca.plugins import PublisherAuthError, PublisherError, TrackerError, TrackerUnavailable
from torca.promote import PromoteError, PromoteTarget, candidates, promote
from torca.publishers.github import _AUTH_GIT
from torca.publishers.github_app import app_kwargs
from torca.redact import redact, redact_model
from torca.store import Store, StoreError, Ticket
from torca.trackers.tickets import TicketsTracker, tracker_name

__all__ = [
    "BatchPromoteView",
    "BatchRefused",
    "NotPromotable",
    "PromoteFailed",
    "PromoteRow",
    "PromoteView",
    "TokenRejected",
    "cli_source",
    "promote_batch_tickets",
    "promote_target",
    "promote_tickets",
]

#: Shown with a token that GitHub rejected.
TOKEN_HINT = "check the token, or replace it with: torca connect github --force"  # noqa: S105

RowStatus = Literal["promoted", "reused", "dry_run", "skipped", "failed"]


class PromoteFailed(Exception):
    """The store could not be read (exit 1)."""


class NotPromotable(PolicyRefused):
    """The project does not promote: its publisher is not ``type = "repos"`` or it has no
    ``promote_via`` (exit 5)."""


class TokenRejected(ChecksFailed):
    """GitHub rejected the forge token (exit 4)."""


class PromoteRow(ViewModel):
    """What happened to one ticket.

    ``promoted``: pushed and its pull request opened (or found on GitHub) now. ``reused``: the
    ticket already had its pull request; nothing was done. ``dry_run``: ``reason`` says what would
    be done. ``skipped`` and ``failed`` give the ``reason``.
    """

    id: int
    project: str | None
    status: RowStatus
    branch: str | None = None
    pr_url: str | None = None
    commit: str | None = None
    reason: str | None = None


class PromoteView(ViewModel):
    source: str
    dry_run: bool
    tickets: list[PromoteRow]
    #: True when GitHub rejected a forge token (the affected rows are ``failed``).
    token_rejected: bool = False


class BatchRefused(PolicyRefused):
    """The batch cannot be promoted: unknown, not ready, or a conflict (exit 5)."""


class BatchPromoteView(ViewModel):
    """What ``torca promote --batch`` did: one pull request for every ticket of the batch.

    ``reason`` says, for a dry run, what would be done.
    """

    source: str
    dry_run: bool
    batch: str
    project: str
    tickets: list[int]
    branch: str | None = None
    pr_url: str | None = None
    commit: str | None = None
    reason: str | None = None


# -------------------------------------------------------------------------------------- target


def promote_target(config: TorcaConfig, project: str) -> PromoteTarget:
    """Where the result branches of ``project`` go: its torca repos entry, pushed to its forge
    repository with the token of ``[publishers.<promote_via>]``.

    The forge is the publisher plug-in of ``promote_via``'s ``type``. Raises
    :class:`NotPromotable` for an unknown project, a project whose publisher is not
    ``type = "repos"``, one without ``promote_via``, or one whose ``promote_via`` is not a forge.
    """
    proj = config.projects.get(project)
    if proj is None:
        raise NotPromotable(f'no project "{project}" in the configuration')
    own = config.publishers.get(proj.publisher)
    if own is None or own.type != "repos":
        raise NotPromotable(
            f'project "{project}" does not use torca repos: its publisher must have type = "repos"'
        )
    if proj.promote_via is None:
        raise NotPromotable(f'project "{project}" has no promote_via publisher')
    via = config.publishers.get(proj.promote_via)
    if via is None:
        raise NotPromotable(f'project "{project}": no publisher "{proj.promote_via}" (promote_via)')
    try:
        cls = plugins.load("publisher", via.type)
    except (plugins.UnknownPluginError, plugins.PluginLoadError) as error:
        raise NotPromotable(
            f'project "{project}": promote_via "{proj.promote_via}": {error}'
        ) from error
    if not _can_promote(cls):
        raise NotPromotable(
            f'project "{project}": promote_via "{proj.promote_via}" has type "{via.type}",'
            " which is not a forge (it cannot open pull requests)"
        )
    kwargs = app_kwargs(via)
    if via.api_url:
        kwargs["api_url"] = via.api_url
    forge = cast(Forge, cls(**kwargs))
    installation = config.bridge.installation or installation_id(data_dir(config.bridge.data_dir))
    return PromoteTarget(
        project=project,
        entry=project,
        forge_repo=RepoRef(url=proj.repo, base_branch=proj.base_branch),
        branch_prefix=proj.branch_prefix,
        labels=tuple(proj.pr_labels),
        forge=forge,
        pusher=CodeStore(
            repos_dir(config.bridge.data_dir, config.repos.path), installation=installation
        ),
        has_verify=bool(proj.verify.commands),
        pr_title=proj.pr_title,
    )


def _can_promote(cls: object) -> bool:
    """A full :class:`~torca.forges.Forge`, or one with the two methods promote calls."""
    return is_forge(cls) or all(
        callable(getattr(cls, name, None)) for name in ("git_auth", "open_pull_request")
    )


# ------------------------------------------------------------------------------------- promote


def cli_source() -> str:
    """Who promotes from the command line: ``cli:<user>@<host>``."""
    return _creator()


@contextlib.contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except (StoreError, sqlite3.Error, OSError) as error:
        raise PromoteFailed(str(error)) from error


def _promotable_projects(config: TorcaConfig) -> list[str]:
    return sorted(
        name
        for name, proj in config.projects.items()
        if proj.promote_via is not None
        and (own := config.publishers.get(proj.publisher)) is not None
        and own.type == "repos"
    )


def _select(
    store: Store, config: TorcaConfig, ids: Sequence[int], project: str | None
) -> list[tuple[int, Ticket | None]]:
    """The tickets to promote, by id; ``None`` for an id that names no ticket."""
    if ids:
        found = {i: (store.get_ticket(i) if 0 < i < 2**63 else None) for i in sorted(set(ids))}
        return sorted(found.items())
    projects = [project] if project is not None else _promotable_projects(config)
    return [(t.id, t) for t in sorted(candidates(store, projects), key=lambda t: t.id)]


def _is_auth(error: Exception) -> bool:
    if isinstance(error, PublisherAuthError):
        return True
    return isinstance(error, CodeStoreError) and bool(_AUTH_GIT.search(str(error)))


def promote_tickets(
    config_path: str | None,
    ids: Sequence[int] = (),
    *,
    all_waiting: bool = False,
    project: str | None = None,
    dry_run: bool = False,
    source: str,
) -> PromoteView:
    """Promote the tickets ``ids``, or with ``all_waiting`` every ``in_review`` ticket that has a
    result branch and no pull request (of ``project``, else of every project that promotes).

    Rows are ordered by ticket id. A failed ticket does not stop the others, except that after a
    rejected token the other tickets of that project fail without a call. Raises
    :class:`NotPromotable` when ``project`` does not promote.
    """
    if bool(ids) == all_waiting:
        raise ValueError("give ticket ids or all_waiting, not both or neither")
    config = load_config(config_path)
    if project is not None:
        promote_target(config, project)  # refuse a project that does not promote, up front
    with _store_errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        selected = _select(store, config, ids, project)
    tracker = TicketsTracker(tracker_name(config), store=store, torca_config=config)
    targets: dict[str, PromoteTarget | str] = {}  # project -> target, or why it has none
    rejected: dict[str, str] = {}  # project -> the auth error
    rows: list[PromoteRow] = []
    for ticket_id, ticket in selected:
        if ticket is None:
            missing = PromoteRow(id=ticket_id, project=None, status="failed", reason="no ticket")
            rows.append(missing)
            continue
        rows.append(
            _promote_one(
                ticket, config, project, targets, rejected, store, tracker, source, dry_run
            )
        )
    view = PromoteView(source=source, dry_run=dry_run, tickets=rows, token_rejected=bool(rejected))
    return redact_model(view)


def _promote_one(
    ticket: Ticket,
    config: TorcaConfig,
    project: str | None,
    targets: dict[str, PromoteTarget | str],
    rejected: dict[str, str],
    store: Store,
    tracker: TicketsTracker,
    source: str,
    dry_run: bool,
) -> PromoteRow:
    base = {"id": ticket.id, "project": ticket.project, "branch": ticket.branch}
    if project is not None and ticket.project != project:
        return PromoteRow(**base, status="skipped", reason=f'not in project "{project}"')
    if ticket.project not in targets:
        try:
            targets[ticket.project] = promote_target(config, ticket.project)
        except NotPromotable as error:
            targets[ticket.project] = str(error)
    target = targets[ticket.project]
    if isinstance(target, str):
        return PromoteRow(**base, status="skipped", reason=target)
    if ticket.project in rejected:
        return PromoteRow(**base, status="failed", reason=rejected[ticket.project])
    try:
        result = promote(
            ticket,
            target,
            store=store,
            tracker=tracker,
            source=source,
            mode="manual",
            dry_run=dry_run,
        )
    except PromoteError as error:
        return PromoteRow(**base, status="skipped", reason=str(error))
    except (
        PublisherError,
        CodeStoreError,
        TrackerError,
        TrackerUnavailable,
        StoreError,
        sqlite3.Error,
        OSError,
    ) as error:
        reason = redact(str(error))
        if _is_auth(error):
            rejected[ticket.project] = reason
        return PromoteRow(**base, status="failed", reason=reason)
    if result.skipped_reason is None:
        status: RowStatus = "promoted"
    elif result.pr_url is not None:
        status = "reused"
    else:
        status = "dry_run"
    return PromoteRow(
        **base,
        status=status,
        pr_url=result.pr_url,
        commit=result.pushed_commit,
        reason=result.skipped_reason,
    )


# --------------------------------------------------------------------------------------- batch


def promote_batch_tickets(
    config_path: str | None,
    batch: str,
    *,
    project: str | None = None,
    dry_run: bool = False,
    source: str,
) -> BatchPromoteView:
    """Promote every ticket of the story-file ``batch`` as one pull request.

    Without ``project`` the batch's tickets must all belong to one project. Raises
    :class:`NotPromotable` when the project does not promote, :class:`BatchRefused` for an unknown
    batch, a ticket that is not ready, or a conflict, and :class:`PromoteFailed` when the store,
    the code store or the forge fails.
    """
    config = load_config(config_path)
    with _store_errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        if project is None:
            projects = sorted({t.project for t in batch_tickets(store, batch)})
            if not projects:
                raise BatchRefused(f"no tickets in batch {batch}")
            if len(projects) > 1:
                raise BatchRefused(
                    f"batch {batch} spans projects {', '.join(projects)}; choose one with --project"
                )
            project = projects[0]
    target = promote_target(config, project)
    if not isinstance(target.pusher, CodeStore):  # pragma: no cover - promote_target builds one
        raise PromoteFailed("the promote target has no torca repos code store")
    tracker = TicketsTracker(tracker_name(config), store=store, torca_config=config)
    try:
        result = promote_batch(
            store,
            target,
            batch,
            entry=target.pusher.entry_path(target.entry),
            tracker=tracker,
            source=source,
            dry_run=dry_run,
        )
    except BatchError as error:
        raise BatchRefused(redact(str(error))) from error
    except PublisherAuthError as error:
        raise TokenRejected(
            f"GitHub rejected the token: {redact(str(error))}; {TOKEN_HINT}"
        ) from error
    except (
        PublisherError,
        CodeStoreError,
        TrackerError,
        TrackerUnavailable,
        StoreError,
        sqlite3.Error,
        OSError,
    ) as error:
        raise PromoteFailed(redact(str(error))) from error
    view = BatchPromoteView(
        source=source,
        dry_run=dry_run,
        batch=batch,
        project=project,
        tickets=result.tickets,
        branch=result.branch,
        pr_url=result.pr_url,
        commit=result.pushed_commit,
        reason=result.skipped_reason,
    )
    return redact_model(view)
