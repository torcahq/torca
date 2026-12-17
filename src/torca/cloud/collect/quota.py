"""Collector for ``quota``: the usage windows the runners reported (R3-COLPOOL)."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.quota import QuotaData

NEAR = 0.8
"""Used fraction from which a window is ``near`` when ``[quota] reserve`` is not set."""


class QuotaCollector(Collector):
    KIND = "quota"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        near = config.quota.reserve if config.quota.reserve is not None else NEAR
        now = ctx.now()
        out: list[KindData] = []
        for w in open_store(config).list_quota_windows():
            # Like the planner: a window whose reset has passed no longer counts.
            over = w.resets_at is None or w.resets_at > now
            status = "ok"
            if over and w.utilization >= 1:
                status = "exhausted"
            elif over and w.utilization >= near:
                status = "near"
            data = QuotaData(
                runner=w.account,
                window=w.window,
                used_pct=round(w.utilization * 100, 1),
                status=status,
                resets_at=w.resets_at,
                observed_at=w.seen_at,
            )
            out.append(restrict(data, ctx.shared))
        return out
