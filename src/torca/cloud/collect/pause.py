"""Collector for ``pause``: the pauses ``torca status`` shows (R3-COLPOOL)."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, prefect_errors, prefect_for
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.pause import PauseData
from torca.control.pauses import PauseView, pause_view


def pause_data(view: PauseView) -> PauseData:
    return PauseData(**view.model_dump(), changed_at=view.changed_at)


class PauseCollector(Collector):
    KIND = "pause"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        prefect = prefect_for(config)
        with prefect_errors():
            held = prefect.read_pauses().pauses
        now = ctx.now()
        return [restrict(pause_data(pause_view(p, now)), ctx.shared) for p in held]
