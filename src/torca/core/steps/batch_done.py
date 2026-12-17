"""Reconcile step ``batch_done``: finish batch pull requests (``torca promote --batch``).

The ``in_review`` tickets whose pull request link comes from a batch promote are grouped by pull
request (:func:`torca.core.batch_promote.batch_prs`), and the forge (the project's
``promote_via`` publisher, read token) is asked ``pr_state`` once per pull request, by its batch
branch:

- ``merged``: every ticket becomes ``done``, as a single pull request does in the built-in check
  (f) (T9); recorded as the repair ``pr_merged`` with ref ``<ticket ref>:<pr url>``, the same dedup
  key as (f);
- ``closed`` (without a merge): the tickets stay ``in_review``; their link is removed with a
  comment, so they can be promoted again (repair ``batch_pr_closed``);
- ``open`` and ``none`` change nothing.

A forge call that fails skips that pull request this pass; the step raises at the end so the
pass names it in ``skipped``.
"""

from __future__ import annotations

from torca import plugins
from torca.contracts.jobspec import RepoRef
from torca.core.batch_promote import BatchPR, batch_prs, clear_links
from torca.core.reconcile import bridge_publisher
from torca.core.reconcile_steps import StepContext
from torca.model import ItemState
from torca.plugins import ItemRef, Publisher, PublisherError, TrackerError, TrackerUnavailable
from torca.redact import redact


class BatchStepError(Exception):
    """One or more batch pull requests could not be checked this pass."""


def _merged(ctx: StepContext, pr: BatchPR) -> None:
    tracker = ctx.deps.tracker
    note = f"pull request merged: {pr.pr_url}"
    for t in pr.tickets:
        ref = ItemRef(tracker=tracker.name, id=str(t.id), external_ref=t.external_ref)
        tracker.set_state(ref, ItemState.DONE, note)
        ctx.repair("pr_merged", f"{tracker.name}:{t.id}:{pr.pr_url}", note)


def _closed(ctx: StepContext, pr: BatchPR) -> None:
    tracker = ctx.deps.tracker.name
    for tid in clear_links(ctx.deps.store, pr):
        ctx.repair(
            "batch_pr_closed",
            f"{tracker}:{tid}:{pr.pr_url}",
            f"batch pull request closed without a merge, link removed: {pr.pr_url}",
        )


def step(ctx: StepContext) -> None:
    deps = ctx.deps
    prs = batch_prs(deps.store)
    if not prs:
        return
    build = deps.publisher or (lambda name: bridge_publisher(deps.config, name))
    publishers: dict[str, Publisher | None] = {}
    failed: list[str] = []
    for pr in prs:
        proj = deps.config.projects.get(pr.project)
        if proj is None or proj.promote_via is None:
            continue
        if proj.promote_via not in publishers:
            try:
                publishers[proj.promote_via] = build(proj.promote_via)
            except (plugins.UnknownPluginError, plugins.PluginLoadError) as error:
                failed.append(f"{pr.pr_url}: {error}")
                publishers[proj.promote_via] = None
        publisher = publishers[proj.promote_via]
        if publisher is None:
            continue
        repo = RepoRef(url=proj.repo, base_branch=proj.base_branch)
        try:
            state = publisher.pr_state(repo, pr.branch)
            if state == "merged":
                _merged(ctx, pr)
            elif state == "closed":
                _closed(ctx, pr)
        except (PublisherError, TrackerError, TrackerUnavailable) as error:
            failed.append(f"{pr.pr_url}: {redact(str(error))}")
    if failed:
        raise BatchStepError("; ".join(failed))
