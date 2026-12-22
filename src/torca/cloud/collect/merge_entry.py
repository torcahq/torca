"""Collector for ``merge_entry``: the pull requests of the merger's lanes (``docs/merger.md``).

A proof's host is left out; the texts (title, branch names, link, author, reason) are sent only
with ``tickets`` (:mod:`torca.cloud.allowlist`).
"""

from __future__ import annotations

from collections.abc import Iterable

from torca.cloud.allowlist import restrict
from torca.cloud.collect._merger import shown_actor, shown_lanes
from torca.cloud.registry import Collector, Context
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.merge_entry import MergeEntryData, MergeProof
from torca.merger_store import Entry


def merge_entry_data(entry: Entry) -> MergeEntryData:
    proof = entry.proof
    return MergeEntryData(
        id=entry.id or 0,
        project=entry.project,
        pr_number=entry.pr_number,
        pr_url=entry.pr_url,
        title=entry.title,
        author=entry.author,
        ticket_id=entry.ticket_id,
        kind=entry.kind.value,
        head_branch=entry.head_branch,
        head_sha=entry.head_sha,
        base=entry.base,
        state=entry.state.value,
        reason=entry.reason or None,
        proof=None
        if proof is None
        else MergeProof(
            job_key=proof.job_key,
            commit=proof.commit,
            commands_digest=proof.commands_digest,
            passed=proof.passed,
            at=proof.at,
        ),
        first_seen_at=entry.first_seen_at,
        ready_at=entry.ready_at,
        merged_at=entry.merged_at,
        merge_sha=entry.merge_sha,
        landed_at=entry.landed_at,
        held_by=shown_actor(entry.held_by),
        held_at=entry.held_at,
        cause_id=entry.cause_id,
        updated_at=entry.updated_at,
    )


class MergeEntryCollector(Collector):
    KIND = "merge_entry"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        return [
            restrict(merge_entry_data(entry), ctx.shared)
            for shown in shown_lanes(ctx)
            for entry in shown.rows.entries
        ]
