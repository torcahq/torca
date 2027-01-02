"""Collector for ``ticket``: the state of every ticket; title, branch and PR only if shared."""

from __future__ import annotations

from collections.abc import Collection, Iterable

from torca.bases import FROM_TICKET, UNKNOWN_BASE, shown_base, ticket_base
from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store, queue_lookup
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.ticket import TicketData
from torca.control.tickets import band
from torca.model import ItemState, TicketSource
from torca.plan import REASON_CODES
from torca.queue_store import QueueMap
from torca.store import Ticket, WaitReasonRow

_PLAIN_CODES = frozenset(REASON_CODES) - {"overlap", "push_to", "other"}
"""Codes whose text holds only what the ``state`` section shares (names, limits, times)."""


def waiting_text(row: WaitReasonRow, shared: Collection[str]) -> str:
    """The text of ``row`` for the service. Without the ``tickets`` section an overlap goes
    without its path, a ``push_to`` without its branch and an error text (or a code this does not
    know) without its details."""
    if "tickets" in shared or row.code in _PLAIN_CODES:
        return row.text
    if row.code == "overlap":
        return f"overlaps ticket {row.args.get('ticket')}"
    if row.code == "push_to":
        return f"waits for ticket {row.args.get('ticket')}"
    return "not started"


def _base(ticket: Ticket, queues: QueueMap | None) -> tuple[str | None, str | None]:
    """The base branch the ticket's job uses and where it came from (`ticket`, `queue:<name>` or
    `project`); just its own where the queues are not known."""
    own = (ticket.base, FROM_TICKET if ticket.base else None)
    if queues is None:
        return own
    project = queues.config.projects.get(ticket.project)
    if project is None:
        return own
    queue = queues.of(ticket)
    found = ticket_base(ticket, queue.name, queue.base, shown_base(project))
    return None if found.name == UNKNOWN_BASE else found.name, found.source


def ticket_data(
    ticket: Ticket,
    key: bytes,
    waiting: str | None = None,
    *,
    queues: QueueMap | None = None,
    urgent_priority: int | None = None,
) -> TicketData:
    """The record of ``ticket``; ``waiting`` is why it waits (the text of the last intake pass),
    kept only while the ticket is ``ready``. Only the text goes, so a record is sent again when
    the reason changes, not at every pass. ``touches`` stays empty. ``queues`` (read once for
    every ticket) gives the ticket's queue, ``urgent_priority`` its band."""
    source = ticket.source or TicketSource()
    base, base_source = _base(ticket, queues)
    return TicketData(
        id=ticket.id,
        project=ticket.project,
        repo=ticket.project,
        state=ticket.state.value,
        priority=ticket.priority,
        after=list(ticket.after),
        batch=ticket.batch,
        runs=ticket.runs,
        attempts=ticket.attempts,
        cost_usd=ticket.cost_usd,
        author=ticket.created_by,
        digest=digest(ticket, key),
        created_at=ticket.created_at,
        updated_at=ticket.updated_at,
        title=ticket.title,
        branch=ticket.branch,
        pr_url=ticket.pr_url,
        source_system=source.system,
        source_type=source.type,
        source_id=source.id,
        source_key=source.key,
        source_parent=source.parent,
        source_url=source.url,
        source_rev=source.rev,
        group=ticket.group,
        release=ticket.release,
        delivers=ticket.delivers,
        verdict=ticket.verdict,
        repeats=ticket.repeats,
        waiting_reason=waiting if ticket.state is ItemState.READY else None,
        queue=None if queues is None else queues.of(ticket).id,
        base=base,
        base_source=base_source,
        band=None if urgent_priority is None else band(ticket.priority, urgent_priority),
        priority_set_by=ticket.priority_set_by,
        priority_set_at=ticket.priority_set_at,
        tracker_priority=ticket.tracker_priority,
        follows_tracker=ticket.following,
    )


class TicketCollector(Collector):
    KIND = "ticket"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        store = open_store(config)
        key = digest_key(config)
        waiting = {i: waiting_text(row, ctx.shared) for i, row in store.wait_reasons().items()}
        queues = queue_lookup(store, config)  # once, not once per ticket
        urgent = config.intake.urgent_priority
        return [
            restrict(
                ticket_data(t, key, waiting.get(t.id), queues=queues, urgent_priority=urgent),
                ctx.shared,
            )
            for t in store.list_tickets()
        ]
