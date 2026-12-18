"""Promote: push one result branch from torca repos to GitHub and open (or reuse) its pull request.

Workers hold no forge token. A finished result waits in torca repos on the Bridge as a ``torca/…``
branch, and its ticket is ``in_review`` without a pull request. A promote, run on the Bridge with
the forge's write token:

1. pushes exactly that one branch to GitHub (through a :class:`BranchPusher`; never forced, never
   another ref);
2. finds the open pull request of the branch or opens it, as a draft when verify did not pass;
3. records one ``item.promoted`` event per ticket and branch, and stores the pull request's link on
   the ticket, which stays ``in_review``.

Every step is safe to repeat: the push of an unchanged branch changes nothing, the pull request is
found again by its head, the event has a dedup key and the link is only set once. A ticket that
already has its link returns it without any call.

This module is the library; the ``torca promote`` command and the reconciler's ``on_pass`` hook
call it. :class:`~torca.plugins.PublisherAuthError` and :class:`~torca.plugins.PublisherError`
pass through unchanged, so the caller decides what a failed promote means.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.core.report import FINISHED_EVENT
from torca.forges import Forge
from torca.model import ItemState, ticket_title
from torca.plugins import ItemRef, PublishRequest, TrackerAdapter
from torca.store import Store, Ticket

__all__ = [
    "PROMOTED_EVENT",
    "BranchPusher",
    "PromoteError",
    "PromoteMode",
    "PromoteResult",
    "PromoteTarget",
    "candidates",
    "last_finished",
    "promote",
    "verify_ok",
]

PROMOTED_EVENT = "item.promoted"
"""Recorded once per ticket and branch (dedup key ``item.promoted:<ticket id>:<branch>``)."""

PromoteMode = Literal["manual", "on_pass"]


class PromoteError(Exception):
    """The ticket cannot be promoted (wrong state, no branch, branch outside the prefix)."""


class BranchPusher(Protocol):
    """Pushes one branch of a torca repos entry to a forge (implemented by the code store)."""

    def push_branch(
        self,
        name: str,
        url: str,
        branch: str,
        token: SecretValue | None,
        *,
        branch_prefix: str,
    ) -> str:
        """Push ``branch`` of entry ``name`` to ``url`` without force; return the pushed commit.

        Must refuse a branch outside ``<branch_prefix>/``.
        """
        ...


@dataclass(frozen=True)
class PromoteTarget:
    """Where the result branches of one project go."""

    project: str
    entry: str
    """The project's entry in torca repos (the repository the branch is pushed from)."""
    forge_repo: RepoRef
    """The project's GitHub repository (``url``) and the pull requests' ``base_branch``."""
    branch_prefix: str
    labels: tuple[str, ...]
    """The project's ``pr_labels``."""
    forge: Forge
    pusher: BranchPusher
    has_verify: bool
    """The project has verify commands; without them a result counts as verified."""
    pr_title: str = "{title}"
    """The project's ``pr_title``."""


@dataclass(frozen=True)
class PromoteResult:
    """What one promote did. ``skipped_reason`` says why nothing was written (or, for a dry run,
    what would be done)."""

    ticket_id: int
    branch: str
    pr_url: str | None = None
    pushed_commit: str | None = None
    skipped_reason: str | None = None


def candidates(store: Store, projects: Collection[str]) -> list[Ticket]:
    """``in_review`` tickets of ``projects`` that have a branch and no pull request yet."""
    wanted = set(projects)
    return [
        t
        for t in store.list_tickets([ItemState.IN_REVIEW])
        if t.project in wanted and t.branch and not t.pr_url
    ]


def last_finished(store: Store, ticket: Ticket) -> Mapping[str, Any] | None:
    """The data of the ticket's newest ``job.finished`` event for its current branch."""
    if not ticket.branch:
        return None
    found = [
        e
        for e in store.list_events(ticket.id)
        if e.type == FINISHED_EVENT and e.data.get("branch") == ticket.branch
    ]
    return found[-1].data if found else None


def verify_ok(data: Mapping[str, Any] | None, has_verify: bool) -> bool:
    """True when verify passed, or the project has no verify commands."""
    if not has_verify:
        return True
    return bool(data and data.get("verify_passed") is True)


def _in_prefix(branch: str, prefix: str) -> bool:
    p = prefix.strip("/")
    return bool(p) and branch.startswith(p + "/") and len(branch) > len(p) + 1


def _body(ticket: Ticket, data: Mapping[str, Any] | None, has_verify: bool) -> str:
    parts = []
    summary = str((data or {}).get("summary_md") or "").strip()
    if summary:
        parts.append(summary)
    if has_verify:
        parts.append(f"Verify {'passed' if verify_ok(data, has_verify) else 'failed'}.")
    else:
        parts.append("Verify: none configured.")
    parts.append(f"Ticket: tickets:{ticket.id}")
    return "\n\n".join(parts)


def promote(
    ticket: Ticket,
    target: PromoteTarget,
    *,
    store: Store,
    tracker: TrackerAdapter,
    source: str,
    mode: PromoteMode,
    dry_run: bool = False,
) -> PromoteResult:
    """Push the ticket's result branch to GitHub and open (or reuse) its pull request.

    Raises :class:`PromoteError` for a ticket that is not ``in_review``, has no branch, or has a
    branch outside ``target.branch_prefix``. A ticket that already has a pull request returns it
    and writes nothing. ``source`` (who asked, for example ``cli:<user>``) and ``mode`` go into the
    ``item.promoted`` event. ``dry_run`` checks the same, then writes nothing and pushes nothing;
    its result says what would be done.
    """
    branch = ticket.branch or ""
    if ticket.state is not ItemState.IN_REVIEW:
        raise PromoteError(f"ticket {ticket.id} is {ticket.state.value}, not in_review")
    if not branch:
        raise PromoteError(f"ticket {ticket.id} has no result branch")
    if not _in_prefix(branch, target.branch_prefix):
        raise PromoteError(
            f"ticket {ticket.id}: branch {branch!r} is not under {target.branch_prefix!r}"
        )
    if ticket.pr_url:
        return PromoteResult(
            ticket.id, branch, pr_url=ticket.pr_url, skipped_reason="already promoted"
        )

    data = last_finished(store, ticket)
    draft = not verify_ok(data, target.has_verify)
    if dry_run:
        kind = "a draft pull request" if draft else "a pull request"
        return PromoteResult(
            ticket.id,
            branch,
            skipped_reason=(
                f"dry run: would push {branch} from {target.entry} to {target.forge_repo.url}"
                f" and open {kind} into {target.forge_repo.base_branch}"
            ),
        )

    token = target.forge.git_auth(target.forge_repo)
    commit = target.pusher.push_branch(
        target.entry, target.forge_repo.url, branch, token, branch_prefix=target.branch_prefix
    )
    pr_url = target.forge.open_pull_request(
        PublishRequest(
            repo=target.forge_repo,
            branch=branch,
            base=target.forge_repo.base_branch,
            title=ticket_title(target.pr_title, ticket.title, ticket.source),
            body_md=_body(ticket, data, target.has_verify),
            draft=draft,
            labels=list(target.labels),
        )
    )
    # The event comes before the link: a ticket with a link is never promoted again, so a crash
    # between the two must leave the link missing (the next promote finds the same pull request
    # and the event's dedup key keeps it to one).
    store.append_event(
        PROMOTED_EVENT,
        dedup_key=f"{PROMOTED_EVENT}:{ticket.id}:{branch}",
        ticket_id=ticket.id,
        data={"branch": branch, "pr_url": pr_url, "mode": mode, "source": source, "commit": commit},
    )
    ref = ItemRef(tracker=tracker.name, id=str(ticket.id), external_ref=ticket.external_ref)
    tracker.link_pr(ref, pr_url)
    return PromoteResult(ticket.id, branch, pr_url=pr_url, pushed_commit=commit)
