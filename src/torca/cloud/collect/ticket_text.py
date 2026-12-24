"""Collector for ``ticket_text``: bodies and agent summaries, only when ``tickets`` is shared."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store
from torca.cloud.collect._event_tail import EventTail
from torca.cloud.collect._tickets import digest, digest_key
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.ticket_text import TicketTextData
from torca.core.report import FINISHED_EVENT
from torca.redact import get_redactor
from torca.store import Event


@dataclass(frozen=True)
class _Kept:
    """A ticket's redacted record and everything it was made from."""

    digest: str
    summary: str | None
    shared: frozenset[str]
    pattern: re.Pattern[str]
    record: KindData


class TicketTextCollector(Collector):
    """Redacting every body takes seconds with thousands of tickets, and a pass runs every half
    minute, so a record is kept until its text, its summary, what is shared or the redactor's
    pattern changes. A newly registered secret makes a new pattern: every text is redacted again.

    The last summary of each ticket is kept too, and only the events after the last one seen are
    read (:class:`EventTail`).
    """

    KIND = "ticket_text"

    def __init__(self) -> None:
        self._kept: dict[int, _Kept] = {}
        self._summaries: dict[int, str] = {}
        self._tail = EventTail()

    def _take(self, event: Event) -> None:
        summary = event.data.get("summary_md")  # oldest first: the last summary of a ticket wins
        if event.type == FINISHED_EVENT and event.ticket_id is not None and summary:
            self._summaries[event.ticket_id] = str(summary)

    def _reset(self) -> None:
        self._summaries = {}

    def collect(self, ctx: Context) -> Iterable[KindData]:
        if TicketTextData.SHARE not in ctx.shared:
            self._kept, self._summaries = {}, {}
            self._tail.forget()
            return []
        config = config_of(ctx)
        store = open_store(config)
        key = digest_key(config)
        self._tail.read(store, ctx.epoch, take=self._take, reset=self._reset)
        summaries = self._summaries
        shared = frozenset(ctx.shared)
        pattern = get_redactor().pattern
        kept: dict[int, _Kept] = {}
        for t in store.list_tickets():
            mark, summary = digest(t, key), summaries.get(t.id)
            old = self._kept.get(t.id)
            if (
                old is not None
                and old.pattern is pattern
                and (old.digest, old.summary, old.shared) == (mark, summary, shared)
            ):
                kept[t.id] = old
                continue
            data = TicketTextData(ticket_id=t.id, body=t.body, summary_md=summary, digest=mark)
            kept[t.id] = _Kept(mark, summary, shared, pattern, restrict(data, shared))
        self._kept = kept
        return [k.record for k in kept.values()]
