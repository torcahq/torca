"""Batch pull requests that an earlier version promoted from torca repos, as the store knows them.

``torca promote --batch`` was removed with torca repos. The reconcile step
:mod:`torca.core.steps.batch_done` still closes the loop for batches that were promoted before:
:func:`batch_prs` finds them, :func:`clear_links` removes the link of a pull request that was
closed without a merge.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from torca.model import ItemState
from torca.promote import PROMOTED_EVENT
from torca.store import Store, Ticket

__all__ = ["BATCH_MODE", "BatchPR", "batch_prs", "clear_links"]

BATCH_MODE = "batch"
"""The ``mode`` of the ``item.promoted`` events of a batch promote."""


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
