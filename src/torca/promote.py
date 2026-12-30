"""What is left of promote: the ``item.promoted`` event and the newest finished-job record.

``torca promote`` (pushing a result branch from torca repos to a forge) was removed with torca
repos: workers push to the forge themselves. Old ``item.promoted`` events stay in the store and are
still shown; :func:`last_finished` is read by ``torca review``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.core.report import FINISHED_EVENT
from torca.store import Store, Ticket

__all__ = ["PROMOTED_EVENT", "last_finished"]

PROMOTED_EVENT = "item.promoted"
"""Recorded once per ticket and branch (dedup key ``item.promoted:<ticket id>:<branch>``)."""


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
