"""Collector for ``merge_run``: the merger's test runs (``docs/merger.md``).

``signature``, ``failing`` and ``output_tail`` are sent only when the Bridge shares ``logs``.
"""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._merger import shown_lanes
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.merge_run import MergeRunData
from torca.merger_store import Run


def merge_run_data(run: Run) -> MergeRunData:
    return MergeRunData(
        id=run.id or 0,
        project=run.project,
        kind=run.kind.value,
        sha=run.sha,
        green_sha=run.green_sha,
        covers=run.covers,
        state=run.state.value,
        job_key=run.job_key,
        host=run.host,
        tries=run.tries,
        signature=run.signature,
        failing=None if run.failing is None else list(run.failing),
        output_tail=run.output_tail,
        cause_id=run.cause_id,
        queued_at=run.queued_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        updated_at=run.updated_at,
    )


class MergeRunCollector(Collector):
    KIND = "merge_run"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        return [
            restrict(merge_run_data(run), ctx.shared)
            for shown in shown_lanes(ctx)
            for run in shown.rows.runs
        ]
