"""Promote a story-file batch: one integration branch and one pull request for all its tickets.

A story file adds its tickets as one batch (``torca ticket add --from``; :attr:`Ticket.batch`).
When every ticket of the batch is ``in_review`` with a result branch, :func:`promote_batch`:

1. merges the result branches, in ticket id order, onto the base branch into the batch branch
   ``<prefix>/batch/<name>`` of the project's torca repos entry
   (:func:`torca.codestore_batch.build_batch`);
2. pushes that one branch to the forge through the same
   :class:`~torca.promote.BranchPusher` as a single promote;
3. opens (or finds) one pull request, ``batch <name>: N tickets``, whose body lists every ticket
   and the first line of its result summary;
4. records ``item.promoted`` (``mode = "batch"``) for each ticket and stores the pull request's
   link on each ticket; the tickets stay ``in_review``.

A conflict stops at step 1: nothing is pushed and no ticket changes. Repeating a promote that
stopped half-way finishes it: the rebuilt branch is unchanged, the pull request is found by its
head and the events have dedup keys.

The reconcile step :mod:`torca.core.steps.batch_done` closes the loop with :func:`batch_prs` and
:func:`clear_links`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from torca.codestore_batch import build_batch
from torca.model import ItemState
from torca.plugins import ItemRef, PublishRequest, TrackerAdapter
from torca.promote import PROMOTED_EVENT, PromoteTarget, last_finished, verify_ok
from torca.store import Store, Ticket

__all__ = [
    "BATCH_MODE",
    "BatchError",
    "BatchPR",
    "BatchPromoteResult",
    "batch_prs",
    "batch_tickets",
    "clear_links",
    "promote_batch",
]

BATCH_MODE = "batch"
"""The ``mode`` of the ``item.promoted`` events of a batch promote."""


class BatchError(Exception):
    """The batch cannot be promoted: unknown, not ready, or its branches conflict."""


@dataclass(frozen=True)
class BatchPromoteResult:
    """What one batch promote did. ``skipped_reason`` is set for a dry run (what would be done)."""

    batch: str
    tickets: list[int]
    branch: str | None = None
    pr_url: str | None = None
    pushed_commit: str | None = None
    skipped_reason: str | None = None


def batch_tickets(store: Store, batch: str, project: str | None = None) -> list[Ticket]:
    """The tickets of ``batch`` (of ``project``, if given), by id."""
    found = [t for t in store.list_tickets() if t.batch == batch]
    if project is not None:
        found = [t for t in found if t.project == project]
    return sorted(found, key=lambda t: t.id)


def _batch_event(store: Store, ticket: Ticket) -> Mapping[str, Any] | None:
    """The newest batch ``item.promoted`` event of ``ticket`` for its current pull request."""
    if not ticket.pr_url:
        return None
    found = [
        e.data
        for e in store.list_events(ticket.id)
        if e.type == PROMOTED_EVENT
        and e.data.get("mode") == BATCH_MODE
        and e.data.get("pr_url") == ticket.pr_url
    ]
    return found[-1] if found else None


def _summary_line(data: Mapping[str, Any] | None) -> str:
    text = str((data or {}).get("summary_md") or "")
    for line in text.splitlines():
        if line.strip():
            return line.strip()
    return ""


def _body(name: str, rows: Sequence[tuple[Ticket, Mapping[str, Any] | None]], verify: str) -> str:
    lines = [f"Batch `{name}`: {len(rows)} tickets, merged in this order."]
    lines.append("")
    for ticket, data in rows:
        summary = _summary_line(data)
        lines.append(f"- tickets:{ticket.id} {ticket.title}" + (f": {summary}" if summary else ""))
    lines += ["", verify]
    return "\n".join(lines)


def _check(tickets: Sequence[Ticket], batch: str, store: Store) -> None:
    """Every ticket is ``in_review`` with a result branch and no pull request but this batch's."""
    others: list[str] = []
    for t in tickets:
        if t.state is not ItemState.IN_REVIEW:
            others.append(f"{t.id} is {t.state.value}")
        elif not t.branch:
            others.append(f"{t.id} has no result branch")
        elif t.pr_url:
            event = _batch_event(store, t)
            if event is None or event.get("batch") != batch:
                others.append(f"{t.id} has its own pull request {t.pr_url}")
    if others:
        raise BatchError(f"batch {batch} is not ready: " + "; ".join(others))


def promote_batch(
    store: Store,
    target: PromoteTarget,
    batch: str,
    *,
    entry: Path,
    tracker: TrackerAdapter,
    source: str,
    dry_run: bool = False,
) -> BatchPromoteResult:
    """Promote every ticket of ``batch`` in ``target.project`` as one pull request.

    ``entry`` is the path of the project's torca repos entry (``target.entry``). Raises
    :class:`BatchError` for a batch without tickets in the project, a ticket that is not
    ``in_review``, has no result branch or has a pull request of its own (all of them listed), and
    for a conflict (the ticket and its files; nothing pushed, no ticket changed).
    :class:`~torca.codestore.CodeStoreError` and the forge's errors pass through.
    """
    tickets = batch_tickets(store, batch, target.project)
    if not tickets:
        raise BatchError(f"no tickets of batch {batch} in project {target.project}")
    _check(tickets, batch, store)
    ids = [t.id for t in tickets]
    rows = [(t, last_finished(store, t)) for t in tickets]
    failed = [t.id for t, data in rows if not verify_ok(data, target.has_verify)]
    if dry_run:
        kind = "a draft pull request" if failed else "a pull request"
        return BatchPromoteResult(
            batch,
            ids,
            skipped_reason=(
                f"dry run: would merge tickets {', '.join(map(str, ids))} into"
                f" {target.branch_prefix}/batch/{batch}, push it from {target.entry} to"
                f" {target.forge_repo.url} and open {kind} into {target.forge_repo.base_branch}"
            ),
        )

    built = build_batch(
        entry, target.forge_repo.base_branch, batch, [(t.id, t.branch or "") for t in tickets]
    )
    if not built.ok or built.branch is None:
        raise BatchError(
            f"batch {batch}: ticket {built.conflict_ticket} conflicts with the tickets before it"
            f" in {', '.join(built.files)}; nothing was pushed"
        )
    branch = built.branch
    token = target.forge.git_auth(target.forge_repo)
    commit = target.pusher.push_branch(
        target.entry, target.forge_repo.url, branch, token, branch_prefix=target.branch_prefix
    )
    if not target.has_verify:
        verify = "Verify: none configured."
    elif failed:
        verify = f"Verify failed for tickets {', '.join(map(str, failed))}."
    else:
        verify = "Verify passed for every ticket."
    pr_url = target.forge.open_pull_request(
        PublishRequest(
            repo=target.forge_repo,
            branch=branch,
            base=target.forge_repo.base_branch,
            title=f"batch {batch}: {len(tickets)} tickets",
            body_md=_body(batch, rows, verify),
            draft=bool(failed),
            labels=list(target.labels),
        )
    )
    # As in a single promote: the event before the link, so a crash in between is repaired by
    # promoting again (the dedup key keeps the event to one per ticket and pull request).
    for t in tickets:
        store.append_event(
            PROMOTED_EVENT,
            dedup_key=f"{PROMOTED_EVENT}:{t.id}:{branch}:{pr_url}",
            ticket_id=t.id,
            data={
                "branch": t.branch,
                "batch": batch,
                "batch_branch": branch,
                "pr_url": pr_url,
                "mode": BATCH_MODE,
                "source": source,
                "commit": commit,
            },
        )
    for t in tickets:
        tracker.link_pr(
            ItemRef(tracker=tracker.name, id=str(t.id), external_ref=t.external_ref), pr_url
        )
    return BatchPromoteResult(batch, ids, branch=branch, pr_url=pr_url, pushed_commit=commit)


# ----------------------------------------------------------------------- reconcile helpers


@dataclass
class BatchPR:
    """One open batch pull request as the store knows it: its tickets, all ``in_review``."""

    project: str
    pr_url: str
    branch: str
    """The batch branch (the pull request's head)."""
    tickets: list[Ticket] = field(default_factory=list)


def batch_prs(store: Store) -> list[BatchPR]:
    """The batch pull requests of ``in_review`` tickets, by project and link."""
    found: dict[tuple[str, str], BatchPR] = {}
    for t in sorted(store.list_tickets([ItemState.IN_REVIEW]), key=lambda t: t.id):
        event = _batch_event(store, t)
        if event is None or not t.pr_url or not event.get("batch_branch"):
            continue
        key = (t.project, t.pr_url)
        if key not in found:
            found[key] = BatchPR(t.project, t.pr_url, str(event["batch_branch"]))
        found[key].tickets.append(t)
    return list(found.values())


def clear_links(store: Store, pr: BatchPR) -> list[int]:
    """Remove the link to the closed ``pr`` from its tickets, with a comment on each; return the
    tickets that still had it. The tickets stay ``in_review``."""
    note = (
        f"The batch pull request {pr.pr_url} was closed without a merge, so its link was removed."
        " The ticket stays in_review: promote it again, alone or in a batch."
    )
    cleared: list[int] = []
    with store.transaction() as db:
        for t in pr.tickets:
            cursor = db.execute(
                "UPDATE tickets SET pr_url = NULL WHERE id = ? AND pr_url = ? AND state = ?",
                (t.id, pr.pr_url, ItemState.IN_REVIEW.value),
            )
            if cursor.rowcount != 1:
                continue
            store.record(
                db, t.id, "comment", body=note, dedup_key=f"comment:{t.id}:batch_closed:{pr.pr_url}"
            )
            store.record(db, t.id, "link", body="", data={"cleared": pr.pr_url})
            cleared.append(t.id)
    return cleared
