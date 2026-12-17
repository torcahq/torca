"""Collector for ``budget``: none yet.

The store keeps no spending per period, and the only limits in the configuration are per run
(``budget_usd``), which do not fit ``scope/period`` with what was spent. Sending a limit with
``spent_usd = 0`` would be false, so this collector returns nothing until the store has the
numbers; the kind exists so the service and the registry already know it (SPEC-R3-UI §5.2).
"""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData


class BudgetCollector(Collector):
    KIND = "budget"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        return []
