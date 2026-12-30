"""The base branch of a job (LEAN-TICKET-BASE, ``docs/ticket-queues.md``).

A ticket's base is the branch its job clones from and its pull request targets. It is the ticket's
own ``base``, else its queue's, else the project's ``base_branch``. :func:`resolve_base` is the one
place that works it out: the job spec, the pull request, ``ticket show``, the forecast and the
landing watch all use it, through :attr:`torca.model.WorkItem.base` (the ticket's part, read by the
tracker) and :func:`item_base`.

A ticket keeps the base it resolved to from its own value or its queue's when it was first claimed
(:attr:`torca.store.Ticket.base_pin`), so a later change of the queue does not move it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from torca.model import WorkItem
    from torca.store import Ticket

__all__ = ["Base", "check_base", "item_base", "resolve_base", "ticket_base"]

#: What ``git check-ref-format --branch`` refuses, as :mod:`torca.codestore` has it.
_BAD = re.compile(r"(^[-/.+])|/\.|\.\.|//|@\{|^@$|[~^:?*\[\\]|(\.lock|/|\.)$")

#: Where a base came from, as ``ticket show`` and the web records say it.
FROM_TICKET = "ticket"
FROM_QUEUE = "queue"  # stored as ``queue:<name>``
FROM_PROJECT = "project"


def check_base(value: str) -> str:
    """``value`` as a branch name. It reaches git on a worker, so never something git reads as an
    option or as a revision (``main~5`` would clone, and fail only when the pull request opens)."""
    if (
        not value
        or value.startswith("refs/")
        or _BAD.search(value)
        or any(c.isspace() or not c.isprintable() for c in value)
    ):
        raise ValueError(
            "expected a branch name as git accepts it, such as release/2: no spaces, no '-' at "
            "the start, none of ~ ^ : ? * [ \\ @{ or '..', and no 'refs/'"
        )
    return value


@dataclass(frozen=True, slots=True)
class Base:
    """The base branch of a job and where it came from: ``ticket``, ``queue:<name>`` or
    ``project``. ``kept``: the ticket resolved it when it was first claimed and keeps it."""

    name: str
    source: str
    kept: bool = False

    def describe(self) -> str:
        """``release/2 (queue ml)`` for people."""
        where = (
            self.source.replace(":", " ", 1) if self.source.startswith("queue:") else self.source
        )
        return f"{self.name} ({where}{', kept from the first claim' if self.kept else ''})"


def resolve_base(
    *,
    own: str | None,
    queue_base: str | None,
    queue_name: str | None,
    project_base: str,
    kept: str | None = None,
    kept_from: str | None = None,
) -> Base:
    """The ticket's ``own`` base, else its queue's, else the project's; ``kept`` (with
    ``kept_from``) is what the ticket resolved to when it was first claimed and beats the live
    values."""
    if kept:
        return Base(kept, kept_from or FROM_TICKET, kept=True)
    if own:
        return Base(own, FROM_TICKET)
    if queue_base:
        return Base(queue_base, f"{FROM_QUEUE}:{queue_name}" if queue_name else FROM_QUEUE)
    return Base(project_base, FROM_PROJECT)


def ticket_base(
    ticket: Ticket, queue_name: str | None, queue_base: str | None, project_base: str
) -> Base:
    """The base of a stored ticket now (for ``ticket show`` and the web records), by the rules the
    tracker reads it with: what it kept from its first claim (``""``: the project's base), else its
    own, else its queue's, else the project's."""
    if ticket.base_pin is not None:
        if ticket.base_pin:
            return Base(ticket.base_pin, ticket.base_pin_from or FROM_TICKET, kept=True)
        return Base(project_base, FROM_PROJECT, kept=True)
    return resolve_base(
        own=ticket.base, queue_base=queue_base, queue_name=queue_name, project_base=project_base
    )


def item_base(item: WorkItem, project_base: str) -> Base:
    """:func:`resolve_base` of a work item, whose ``base`` and ``base_source`` the tracker filled
    with the ticket's part."""
    if item.base:
        source = item.base_source or FROM_TICKET
        return Base(item.base, source, kept=bool(item.base_kept))
    return Base(project_base, FROM_PROJECT)
