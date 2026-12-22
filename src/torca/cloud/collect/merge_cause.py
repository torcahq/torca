"""Collector for ``merge_cause``: what broke the merger's lanes (``docs/merger.md``)."""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._merger import shown_lanes
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.merge_cause import MergeCauseData
from torca.merger_store import Cause


def merge_cause_data(cause: Cause) -> MergeCauseData:
    return MergeCauseData(
        id=cause.id or 0,
        project=cause.project,
        signature=cause.signature,
        state=cause.state.value,
        closed_as=None if cause.closed_as is None else cause.closed_as.value,
        first_run_id=cause.first_run_id,
        red_sha=cause.red_sha,
        green_sha=cause.green_sha,
        culprit_entry_id=cause.culprit_entry_id,
        culprit_sha=cause.culprit_sha,
        fix_attempts=cause.fix_attempts,
        fix_ticket_id=cause.fix_ticket_id,
        opened_at=cause.opened_at,
        closed_at=cause.closed_at,
        needs_you_reason=cause.needs_you_reason,
        updated_at=cause.updated_at,
    )


class MergeCauseCollector(Collector):
    KIND = "merge_cause"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        return [
            restrict(merge_cause_data(cause), ctx.shared)
            for shown in shown_lanes(ctx)
            for cause in shown.rows.causes
        ]
