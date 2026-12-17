"""``torca review``: the results waiting in torca repos, and closing them (SPEC §5.3 R17, §8.2a).

A finished ticket of a ``repos`` project is ``in_review`` with a branch in torca repos. These
functions run on the Bridge: they list those tickets, show one with its diff and summary, and move
it to ``done`` (merged by hand) or ``blocked`` (rejected). Nothing here merges or pushes.

Only :func:`mark_merged` with a commit talks to the network: it refreshes the base branch first.
The other functions use the entry as it is.
"""

import contextlib
import re
import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Literal

from torca import paths
from torca.codestore import CodeStore, CodeStoreError
from torca.config.load import load_config
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.config.secrets import SecretError, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control import NotFound, PolicyRefused, ViewModel
from torca.model import ItemState
from torca.plugins import ItemRef, PublisherError, TrackerError, TrackerUnavailable
from torca.promote import last_finished
from torca.publishers.github import GithubPublisher
from torca.publishers.github_app import app_kwargs
from torca.redact import redact_model
from torca.store import Store, StoreError, Ticket
from torca.trackers.tickets import TicketsTracker, tracker_name

# A commit is named by (part of) its object id only, never by a ref or a revision expression.
_COMMIT = re.compile(r"[0-9a-fA-F]{7,64}")

Verify = Literal["passed", "failed", "none"]


class ReviewError(Exception):
    """A review command that failed (exit 1)."""


# --------------------------------------------------------------------------------------- views


class ReviewItem(ViewModel):
    """One waiting result. ``behind`` is None when the entry cannot tell (see ``problem``)."""

    id: int
    title: str
    project: str
    branch: str | None
    base_branch: str
    pr_url: str | None
    behind: int | None
    verify: Verify
    problem: str | None


class ReviewListView(ViewModel):
    tickets: list[ReviewItem]


class ReviewDetailView(ReviewItem):
    """``torca review ID``. ``summary`` is text written by the agent: do not trust it."""

    diff_stat: str | None
    summary: str | None
    flags: list[str]


class ReviewActionView(ViewModel):
    id: int
    state: ItemState


# ------------------------------------------------------------------------------------- context


class _ReviewStore(CodeStore):
    """The code store plus the one question only a review asks."""

    def merged_commit(self, name: str, branch: str, base: str, commit: str) -> str:
        """The full id of ``commit`` if it is on ``base`` and holds what ``branch`` changed.

        Raises :class:`PolicyRefused` otherwise.
        """
        sha = self._commit(name, commit) if _COMMIT.fullmatch(commit) else None
        if sha is None:
            raise PolicyRefused(f"no commit {commit!r} in torca repos entry {name!r}")
        tip = self._commit(name, self._full_ref(branch))
        if tip is None:
            raise PolicyRefused(f"branch {branch} is not in torca repos entry {name!r}")
        # Without this, the branch tip itself would pass for a merge of the branch.
        if not self._is_ancestor(name, sha, self._full_ref(base)):
            raise PolicyRefused(f"commit {commit} is not on the base branch {base}")
        if not self._is_ancestor(name, tip, sha):
            cherry = self._stdout(name, "cherry", sha, tip)
            if any(line.startswith("+") for line in cherry.splitlines()):
                raise PolicyRefused(f"commit {commit} does not contain the changes of {branch}")
        return sha

    def _is_ancestor(self, name: str, ancestor: str, of: str) -> bool:
        result = self._git(name, "merge-base", "--is-ancestor", ancestor, of, check=False)
        if result.exit_code not in (0, 1):
            raise self._failed("git merge-base", result)
        return result.exit_code == 0


@dataclass(frozen=True)
class _Context:
    config: TorcaConfig
    store: Store
    tracker: TicketsTracker
    repos: _ReviewStore


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except (
        CodeStoreError,
        PublisherError,
        SecretError,
        TrackerError,
        TrackerUnavailable,
        StoreError,
        sqlite3.Error,
        OSError,
        ValueError,
    ) as error:
        raise ReviewError(str(error)) from error


def _open(config_path: str | None) -> _Context:
    config = load_config(config_path)
    with _errors():
        store = Store.in_data_dir(config.bridge.data_dir)
        installation = config.bridge.installation or paths.installation_id(
            paths.data_dir(config.bridge.data_dir)
        )
    root = paths.repos_dir(config.bridge.data_dir, config.repos.path)
    return _Context(
        config,
        store,
        TicketsTracker(tracker_name(config), store=store),
        _ReviewStore(root, installation=installation),
    )


def _repos_project(config: TorcaConfig, name: str) -> ProjectConfig | None:
    """The project ``name`` if its publisher has ``type = "repos"``."""
    project = config.projects.get(name)
    if project is None:
        return None
    publisher = config.publishers.get(project.publisher)
    return project if publisher is not None and publisher.type == "repos" else None


def _waiting(ctx: _Context, ticket_id: int) -> tuple[Ticket, ProjectConfig]:
    """The ticket, if it is ``in_review`` on a ``repos`` project."""
    with _errors():
        ticket = ctx.store.get_ticket(ticket_id) if 0 < ticket_id < 2**63 else None
    if ticket is None:
        raise NotFound(f"no ticket {ticket_id}")
    if ticket.state is not ItemState.IN_REVIEW:
        raise PolicyRefused(f"ticket {ticket.id} is {ticket.state.value}, not in_review")
    project = _repos_project(ctx.config, ticket.project)
    if project is None:
        raise PolicyRefused(
            f'ticket {ticket.id}: project "{ticket.project}" does not use torca repos'
        )
    return ticket, project


# ------------------------------------------------------------------------------- list and show


def _item(ctx: _Context, ticket: Ticket, project: ProjectConfig) -> ReviewItem:
    with _errors():
        data = last_finished(ctx.store, ticket)
    verify: Verify = "none"
    if data and data.get("verify_ran"):
        verify = "passed" if data.get("verify_passed") is True else "failed"
    behind, problem = None, None
    if not ticket.branch:
        problem = "the ticket has no result branch"
    else:
        try:
            behind = ctx.repos.behind(ticket.project, ticket.branch, project.base_branch)
        except CodeStoreError as error:  # one broken entry must not hide the other results
            problem = str(error)
    return ReviewItem(
        id=ticket.id,
        title=ticket.title,
        project=ticket.project,
        branch=ticket.branch,
        base_branch=project.base_branch,
        pr_url=ticket.pr_url,
        behind=behind,
        verify=verify,
        problem=problem,
    )


def list_waiting(config_path: str | None, project: str | None = None) -> ReviewListView:
    """The ``in_review`` tickets of the ``repos`` projects, or of ``project`` only."""
    ctx = _open(config_path)
    if project is not None:
        if project not in ctx.config.projects:
            raise NotFound(f'no project "{project}" in the configuration')
        if _repos_project(ctx.config, project) is None:
            raise PolicyRefused(f'project "{project}" does not use torca repos')
    with _errors():
        tickets = ctx.store.list_tickets([ItemState.IN_REVIEW])
    items = []
    for ticket in tickets:
        found = _repos_project(ctx.config, ticket.project)
        if found is not None and project in (None, ticket.project):
            items.append(_item(ctx, ticket, found))
    return redact_model(ReviewListView(tickets=items))


def show(config_path: str | None, ticket_id: int) -> ReviewDetailView:
    """One waiting result with its diffstat, the agent's summary and its flag lines."""
    ctx = _open(config_path)
    ticket, project = _waiting(ctx, ticket_id)
    item = _item(ctx, ticket, project)
    diff_stat, problem = None, item.problem
    if ticket.branch:
        try:
            diff_stat = ctx.repos.diff_stat(ticket.project, ticket.branch, project.base_branch)
        except CodeStoreError as error:
            problem = problem or str(error)
    with _errors():
        data = last_finished(ctx.store, ticket)
        flags = [e.body for e in ctx.store.ticket_events(ticket.id) if e.kind == "flag"]
    return redact_model(
        ReviewDetailView(
            **item.model_dump(exclude={"problem"}),
            problem=problem,
            diff_stat=diff_stat,
            summary=str((data or {}).get("summary_md") or "").strip() or None,
            flags=flags,
        )
    )


# ------------------------------------------------------------------------------------- actions


def _ref(ctx: _Context, ticket: Ticket) -> ItemRef:
    return ItemRef(tracker=ctx.tracker.name, id=str(ticket.id))


def _base_token(ctx: _Context, project: ProjectConfig) -> SecretValue | None:
    """The token of the ``promote_via`` publisher for fetching the base, if it has one.

    Its read token is preferred. Without one, git uses the Bridge user's own set-up.
    """
    publisher = ctx.config.publishers.get(project.promote_via or "")
    repo = RepoRef(url=project.repo, base_branch=project.base_branch)
    if publisher is not None and publisher.auth == "app":
        return GithubPublisher(**app_kwargs(publisher), **_api(publisher.api_url)).git_auth(repo)
    secret = (publisher.read_token or publisher.token) if publisher else ""
    if not secret:
        return None
    return GithubPublisher(token=secret).git_auth(repo)


def _api(api_url: str | None) -> dict[str, Any]:
    return {} if api_url is None else {"api_url": api_url}


def mark_merged(
    config_path: str | None, ticket_id: int, *, commit: str | None = None
) -> ReviewActionView:
    """Move a waiting ticket to ``done`` (T9) after a merge by hand.

    With ``commit``, the base branch is refreshed and the commit must be on it and contain the
    result branch (its tip, or an equivalent of each of its commits).
    """
    ctx = _open(config_path)
    ticket, project = _waiting(ctx, ticket_id)
    note = "marked as merged with torca review"
    with _errors():
        if commit is not None:
            if not ticket.branch:
                raise PolicyRefused(f"ticket {ticket.id} has no result branch")
            ctx.repos.refresh_base(ticket.project, project.base_branch, _base_token(ctx, project))
            sha = ctx.repos.merged_commit(
                ticket.project, ticket.branch, project.base_branch, commit
            )
            note = f"{note}: merged in {sha}"
        ctx.tracker.set_state(_ref(ctx, ticket), ItemState.DONE, note)
    return ReviewActionView(id=ticket.id, state=ItemState.DONE)


def reject(
    config_path: str | None, ticket_id: int, note: str, *, requeue: bool = False
) -> ReviewActionView:
    """Comment ``note`` and move a waiting ticket to ``blocked`` (T10).

    With ``requeue`` it is then made ``ready`` again, like ``torca ticket requeue``. The result
    branch stays in torca repos.
    """
    ctx = _open(config_path)
    ticket, _ = _waiting(ctx, ticket_id)
    ref = _ref(ctx, ticket)
    state = ItemState.BLOCKED
    with _errors():
        ctx.tracker.comment(ref, note, f"review_reject:{ticket.id}:{ticket.branch or ''}")
        ctx.tracker.set_state(ref, state, "rejected with torca review")
        if requeue:
            ctx.tracker.requeue(ref)
            state = ItemState.READY
    return ReviewActionView(id=ticket.id, state=state)
