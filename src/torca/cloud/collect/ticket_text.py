"""Collector for ``ticket_text``: bodies and agent summaries, only when ``tickets`` is shared."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.ticket_text import TicketTextData
from torca.core.report import FINISHED_EVENT


class TicketTextCollector(Collector):
    KIND = "ticket_text"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        if TicketTextData.SHARE not in ctx.shared:
            return []
        config = config_of(ctx)
        store = open_store(config)
        key = digest_key(config)
        summaries: dict[int, str] = {}
        for event in store.list_events():  # oldest first: the last summary of a ticket wins
            summary = event.data.get("summary_md")
            if event.type == FINISHED_EVENT and event.ticket_id is not None and summary:
                summaries[event.ticket_id] = str(summary)
        return [
            restrict(
                TicketTextData(
                    ticket_id=t.id,
                    body=t.body,
                    summary_md=summaries.get(t.id),
                    digest=digest(t, key),
                ),
                ctx.shared,
            )
            for t in store.list_tickets()
        ]
