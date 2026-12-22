"""Collector for ``plan``: the forecast the last intake passes stored (QUEUES-FORECAST).

The store keeps the record as of the last pass whose picture changed, so an idle Bridge sends
nothing. Reason texts are shared as in the ticket records (:func:`waiting_text`).
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store
from torca.cloud.collect.ticket import waiting_text
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.plan import PlanData, PlanTicket
from torca.store import WaitReasonRow


class PlanCollector(Collector):
    KIND = "plan"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        found = open_store(config_of(ctx)).forecast_record()
        if found is None:
            return []
        at = datetime.fromisoformat(found["at"])
        tickets: list[PlanTicket] = []
        for t in found.get("tickets", ()):
            reason = None
            if t.get("code"):
                row = WaitReasonRow(t["ticket_id"], t["code"], t.get("args") or {}, t["reason"], at)
                reason = waiting_text(row, ctx.shared)
            tickets.append(
                PlanTicket.model_validate(
                    {**{k: v for k, v in t.items() if k != "args"}, "reason": reason}
                )
            )
        data = PlanData(
            at=at,
            horizon_s=found.get("horizon_s", 0),
            lookahead=found.get("lookahead", 0),
            placed=found.get("placed", 0),
            cut=bool(found.get("cut")),
            old=bool(found.get("old")),
            tickets=tickets,
        )
        return [restrict(data, ctx.shared)]
