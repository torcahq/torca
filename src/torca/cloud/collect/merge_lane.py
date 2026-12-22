"""Collector for ``merge_lane``: one record per project that has the merger on
(``docs/merger.md``), with the settings in effect, counts by entry state and the numbers of the
last 24 hours.

A project with the merger on whose first pass has not run yet is sent as ``untested`` with no
commit. The numbers come from the rows the other merger collectors send, so they need no read of
their own.
"""

from __future__ import annotations

import statistics
from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timedelta

from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of
from torca.cloud.collect._merger import Shown, shown_actor, shown_lanes
from torca.cloud.registry import Collector, Context
from torca.config.schema import MergerConfig
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.merge_lane import MergeLaneData, MergeLaneNumbers
from torca.merger_model import EntryState, LaneState, RunState

PERIOD = timedelta(hours=24)
"""The period of the numbers on the screen."""
RED_STEP = 60
"""Red time is sent in whole minutes, so an open cause does not change the record every sync."""

SETTINGS = (
    "policy",
    "batch_size",
    "interval",
    "test_delay",
    "max_untested",
    "method",
    "test_timeout",
    "require",
    "while_red",
    "on_red",
    "retest_red",
    "max_fix_attempts",
    "on_draft",
    "delete_branch",
    "dry_run",
    "api_reserve",
)
"""The settings in effect that are sent. Branch names (``retarget_from``,
``never_merge_into``) and the names of the test commands are not."""


def lane_settings(config: MergerConfig) -> dict[str, str | int | bool | list[str]]:
    dumped = config.model_dump(mode="json")
    return {name: dumped[name] for name in SETTINGS if dumped.get(name) is not None}


def lane_numbers(shown: Shown, now: datetime, period: timedelta = PERIOD) -> MergeLaneNumbers:
    start = now - period
    merged = [e for e in shown.rows.entries if e.merged_at is not None and e.merged_at >= start]
    waits = [
        (e.merged_at - e.ready_at).total_seconds()
        for e in merged
        if e.merged_at is not None and e.ready_at is not None and e.ready_at <= e.merged_at
    ]
    red_s = 0.0
    red_n = 0
    for cause in shown.rows.causes:
        if cause.opened_at > now or (cause.closed_at is not None and cause.closed_at < start):
            continue
        red_n += 1
        end = min(cause.closed_at or now, now)
        red_s += max(0.0, (end - max(cause.opened_at, start)).total_seconds())
    finished = [r for r in shown.rows.runs if r.finished_at is not None and r.finished_at >= start]
    return MergeLaneNumbers(
        period_s=int(period.total_seconds()),
        wait_median_s=int(statistics.median(waits)) if waits else None,
        wait_n=len(waits),
        red_s=int(red_s) // RED_STEP * RED_STEP,
        red_n=red_n,
        runs_n=len(finished),
        runs_failed=sum(r.state is RunState.FAILED for r in finished),
        runs_flaky=sum(r.state is RunState.FLAKY for r in finished),
        merged_n=len(merged),
        merged_with_proof=sum(e.proof is not None for e in merged),
    )


def merge_lane_data(shown: Shown, config: MergerConfig, now: datetime) -> MergeLaneData:
    lane = shown.lane
    ready = [e.ready_at for e in shown.rows.entries if e.state is EntryState.READY and e.ready_at]
    common = {
        "project": shown.project,
        "settings": lane_settings(config),
        "entries": dict(sorted(Counter(e.state.value for e in shown.rows.entries).items())),
        "oldest_ready_at": min(ready, default=None),
        "numbers": lane_numbers(shown, now),
    }
    if lane is None:
        return MergeLaneData(state=LaneState.UNTESTED.value, **common)
    return MergeLaneData(
        state=lane.state.value,
        paused=lane.paused,
        paused_by=shown_actor(lane.paused_by),
        paused_at=lane.paused_at,
        pause_reason=lane.pause_reason,
        head_sha=lane.head_sha,
        head_seen_at=lane.head_seen_at,
        green_sha=lane.green_sha,
        green_at=lane.green_at,
        api_remaining=lane.api_remaining,
        api_limit=lane.api_limit,
        api_resets_at=lane.api_resets_at,
        last_round_at=lane.last_round_at,
        updated_at=lane.updated_at,
        **common,
    )


class MergeLaneCollector(Collector):
    KIND = "merge_lane"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        now = ctx.now()
        return [
            restrict(merge_lane_data(shown, config.merger_of(shown.project), now), ctx.shared)
            for shown in shown_lanes(ctx)
        ]
