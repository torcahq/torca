"""Collector for ``ticket``: the state of every ticket; title, branch and PR only if shared."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.ticket import TicketData
from torca.model import TicketSource
from torca.store import Ticket


def ticket_data(ticket: Ticket, key: bytes) -> TicketData:
    source = ticket.source or TicketSource()
    # `waiting_reason` and `touches` stay empty: the store keeps neither yet.
    return TicketData(
        id=ticket.id,
        project=ticket.project,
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
    )


class TicketCollector(Collector):
    KIND = "ticket"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        store = open_store(config)
        key = digest_key(config)
        return [restrict(ticket_data(t, key), ctx.shared) for t in store.list_tickets()]
