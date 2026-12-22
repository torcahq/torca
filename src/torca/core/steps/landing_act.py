"""Reconcile step ``landing_act``: act on a detected conflict (R2-LAND-ACT, ``docs/landing.md``).

For each ``in_review`` ticket of the torca tickets tracker whose project has
``[projects.<p>.landing] auto_resolve`` on, and whose latest ``landing.conflict`` event
(R2-LAND-DETECT) is newer than its latest landing action:

1. no ``merge`` run yet for that result branch and base commit: the ticket is requeued for one
   run with the overrides ``runner = <the first [runners.*] of type "merge">`` and
   ``start_ref = push_to = <result branch>``; event ``landing.merge_queued``. The policy never
   counts a ``merge`` run as an attempt and puts the result back in review whatever it ends with.
2. the ``merge`` run ended without success (``merge_conflict: <paths>``, a verify failure, a
   timeout), or no ``merge`` runner is configured: while the ticket has had fewer than
   ``max_rebuilds`` rebuilds, it is requeued for a normal run on the current base (a new run
   number, so a new branch and pull request) whose task text names the old branch, the paths and
   the base (events ``landing.rebuild`` and ``landing.superseded``, notice ``merge_rebuilt``).
   Otherwise the ticket is ``blocked`` with the note ``merge_conflict: <paths>``
   (event ``landing.blocked``). Only rebuilds since the last ``landing.blocked`` count, so a
   ticket the operator requeued after a block gets ``max_rebuilds`` new rebuilds. A ``merge``
   run that did not get to merge (declined, infra failure) is queued again, at most
   :data:`MERGE_TRIES` times per branch and base.

Once the rebuild's new pull request is linked, the superseded one is closed with a comment by the
publisher's optional ``close_superseded`` method (``github``); the old branch is kept. The
reconcile pass does not block a ticket whose superseded pull request was closed.

Each action is recorded as an event before the ticket is requeued, and a pass that finds the
event without the requeue (a crash in between) requeues again, so the step is idempotent.
"""

from __future__ import annotations

import logging
from typing import Any, Protocol, runtime_checkable

from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.config.schema import ProjectConfig
from torca.contracts.cause import CONFLICT_PREFIX, Cause, cause_of
from torca.contracts.jobspec import RepoRef
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps.landing_detect import COMMENT_PATHS, CONFLICT
from torca.model import ItemState, WorkItem, job_key
from torca.plugins import (
    ItemRef,
    Notification,
    PluginLoadError,
    PublisherError,
    TrackerError,
    TrackerUnavailable,
    UnknownPluginError,
)
from torca.policy import MERGE_RUNNER_TYPE
from torca.redact import redact
from torca.store import Event, Store
from torca.trackers.tickets import NextRun, TicketsTracker

_log = logging.getLogger(__name__)

MERGE_QUEUED = "landing.merge_queued"
"""A ``merge`` run was queued for a result branch and base commit."""
REBUILD = "landing.rebuild"
"""A rebuild of the ticket on the current base was queued."""
BLOCKED = "landing.blocked"
"""The ticket was blocked after ``max_rebuilds`` rebuilds."""
SUPERSEDED = "landing.superseded"
"""A result branch (and its pull request) was replaced by a rebuild."""
SUPERSEDED_CLOSED = "landing.superseded_closed"
"""The superseded pull request was closed."""
REBUILD_WANTED = "landing.rebuild_wanted"
"""The merger asks for a rebuild of a draft pull request whose verify failed (``data``: ``branch``,
``base``, ``pr_url``); handled like a conflict, without a ``merge`` run and whatever
``auto_resolve`` says (the merger's ``on_draft`` decided it)."""
MERGE_TRIES = 3
"""At most this many ``merge`` runs per result branch and base commit that did not get to merge."""

_ACTIONS = (MERGE_QUEUED, REBUILD, BLOCKED)
_VERDICTS = frozenset({"success", "task_failed", "timeout", "no_changes"})
"""Outcomes of a ``merge`` run that say whether the merge worked; the others did not merge."""


@runtime_checkable
class SupersedeCloser(Protocol):
    """The optional publisher method that closes a pull request a rebuild replaced."""

    def close_superseded(self, repo: RepoRef, pr_url: str, new_pr_url: str) -> None: ...


def superseded(store: Store, pr_url: str) -> bool:
    """Whether ``pr_url`` is a pull request a rebuild replaced (event ``landing.superseded``)."""
    with store.read() as db:
        row = db.execute(
            "SELECT 1 FROM events WHERE type = ? AND json_extract(data_json, '$.pr_url') = ?",
            (SUPERSEDED, pr_url),
        ).fetchone()
    return row is not None


def _last(events: list[Event], *types: str) -> Event | None:
    found = [e for e in events if e.type in types]
    return found[-1] if found else None


def _paths(data: dict[str, Any]) -> list[str]:
    """The conflicting files of a merge run's finished event; none unless it was a conflict.

    The cause and paths the result carried, else (an event of an older worker's result) worked out
    from its detail.
    """
    raw = data.get("cause")
    paths = [str(p) for p in data.get("cause_paths") or []]
    cause, paths = cause_of(Cause.read(raw), paths, str(data.get("detail") or ""))
    return paths if cause is Cause.MERGE_CONFLICT else []


def _named(paths: list[str]) -> str:
    named = ", ".join(paths[:COMMENT_PATHS])
    if len(paths) > COMMENT_PATHS:
        named += f" and {len(paths) - COMMENT_PATHS} more"
    return named or "see PR"


class _Act:
    def __init__(self, ctx: StepContext, tracker: TicketsTracker) -> None:
        self.ctx = ctx
        self.deps = ctx.deps
        self.tracker = tracker
        self.store: Store = ctx.deps.store
        self.failed: list[str] = []

    def merge_runner(self) -> str | None:
        """The first ``[runners.<name>]`` (by name) of type ``merge``."""
        names = sorted(
            n for n, r in self.deps.config.runners.items() if r.type == MERGE_RUNNER_TYPE
        )
        return names[0] if names else None

    # ------------------------------------------------------------------------------- per ticket

    def ticket(self, item: WorkItem) -> None:
        tid = item.ref.id
        if item.state is not ItemState.IN_REVIEW or not (tid.isascii() and tid.isdigit()):
            return
        project = project_for(item, self.deps.config)
        proj = self.deps.config.projects.get(project) if project is not None else None
        if proj is None:
            return
        events = self.store.list_events(int(tid))
        self._close_superseded(item, proj, events)
        conflict = _last(events, CONFLICT, REBUILD_WANTED)
        if conflict is None:
            return
        if conflict.type == CONFLICT and not proj.landing.auto_resolve:
            return
        last = _last(events, *_ACTIONS)
        if last is None or last.id < conflict.id:
            self._new_conflict(item, proj, conflict, events)
        elif last.type == MERGE_QUEUED:
            self._after_merge(item, proj, last, conflict, events)
        elif last.type == REBUILD and item.runs < int(last.data["run"]):
            self._requeue(item, NextRun(run=int(last.data["run"]), **_prev(last.data)))
        elif last.type == BLOCKED and item.runs == int(last.data.get("run", -1)):
            # Recorded, but the ticket was not blocked. Once the operator requeued it, a new run
            # was claimed (``runs`` grew), and the block must not be applied again.
            ref = ItemRef(tracker=item.ref.tracker, id=tid)
            paths = [str(p) for p in last.data.get("paths") or []]
            self.tracker.set_state(ref, ItemState.BLOCKED, f"{CONFLICT_PREFIX}{_named(paths)}")

    def _new_conflict(
        self, item: WorkItem, proj: ProjectConfig, conflict: Event, events: list[Event]
    ) -> None:
        branch, base = str(conflict.data.get("branch")), str(conflict.data.get("base"))
        paths = [str(p) for p in conflict.data.get("paths") or []]
        if conflict.type == REBUILD_WANTED:
            self._rebuild_or_block(item, proj, branch, base, paths, events, why="verify_failed")
            return
        runner = self.merge_runner()
        if runner is not None and not self._merges(events, branch, base):
            self._queue_merge(item, runner, branch, base)
        else:
            self._rebuild_or_block(item, proj, branch, base, paths, events)

    def _after_merge(
        self,
        item: WorkItem,
        proj: ProjectConfig,
        queued: Event,
        conflict: Event,
        events: list[Event],
    ) -> None:
        run = int(queued.data["run"])
        branch, base = str(queued.data["branch"]), str(queued.data["base"])
        if item.runs < run:  # recorded, but the requeue did not happen
            self._requeue(item, NextRun(run=run, **_merge_overrides(queued.data)))
            return
        key = job_key(self.deps.installation_id(), item.ref.tracker, item.ref.id, run)
        finished = next((e for e in events if e.type == FINISHED_EVENT and e.job_key == key), None)
        if finished is None:
            return
        outcome = str(finished.data.get("outcome"))
        if outcome == "success":
            return
        runner = self.merge_runner()
        if (
            outcome not in _VERDICTS
            and runner
            and len(self._merges(events, branch, base)) < (MERGE_TRIES)
        ):
            self._queue_merge(item, runner, branch, base)
            return
        paths = _paths(finished.data) or [str(p) for p in conflict.data.get("paths") or []]
        self._rebuild_or_block(item, proj, branch, base, paths, events)

    @staticmethod
    def _merges(events: list[Event], branch: str, base: str) -> list[Event]:
        return [
            e
            for e in events
            if e.type == MERGE_QUEUED
            and e.data.get("branch") == branch
            and e.data.get("base") == base
        ]

    # ---------------------------------------------------------------------------------- actions

    def _requeue(self, item: WorkItem, once: NextRun) -> None:
        ref = ItemRef(tracker=item.ref.tracker, id=item.ref.id)
        what = "merge run" if once.runner else "rebuild"
        self.tracker.requeue(ref, note=f"landing: {what} as run r{once.run}", once=once)

    def _queue_merge(self, item: WorkItem, runner: str, branch: str, base: str) -> None:
        run = item.runs + 1
        data = {"run": run, "runner": runner, "branch": branch, "base": base}
        self.store.append_event(
            MERGE_QUEUED,
            dedup_key=f"{MERGE_QUEUED}:{item.ref.id}:{run}",
            ticket_id=int(item.ref.id),
            data=data,
        )
        self._requeue(item, NextRun(run=run, **_merge_overrides(data)))
        _log.info("landing: ticket %s: merge run r%d queued for %s", item.ref, run, branch)

    def _rebuild_or_block(
        self,
        item: WorkItem,
        proj: ProjectConfig,
        branch: str,
        base: str,
        paths: list[str],
        events: list[Event],
        why: str | None = None,
    ) -> None:
        tid = item.ref.id
        blocked = _last(events, BLOCKED)
        since = blocked.id if blocked is not None else 0
        rebuilds = sum(1 for e in events if e.type == REBUILD and e.id > since)
        pr_url = item.extra.get("pr_url")
        if rebuilds >= proj.landing.max_rebuilds:
            self._block(item, branch, base, paths, rebuilds)
            return
        run = item.runs + 1
        prev: dict[str, Any] = {"branch": branch, "base": base, "paths": paths}
        if why is not None:
            prev["why"] = why
        new = self.store.append_event(
            REBUILD,
            dedup_key=f"{REBUILD}:{tid}:{run}",
            ticket_id=int(tid),
            data={"run": run, "pr_url": pr_url, "previous_attempt": prev},
        )
        self.store.append_event(
            SUPERSEDED,
            dedup_key=f"{SUPERSEDED}:{tid}:{branch}",
            ticket_id=int(tid),
            data={"branch": branch, "pr_url": pr_url},
        )
        if new:
            links = {"old pull request": str(pr_url)} if pr_url else {}
            self.ctx.notice(
                Notification(
                    kind="merge_rebuilt",
                    severity="info",
                    title=f"ticket {tid}: rebuilt on the new base (rebuild {rebuilds + 1})",
                    body_md=(
                        f"The result `{branch}` of ticket {tid} conflicts with the base at "
                        f"{base[:12]} ({_named(paths)}). torca runs the ticket again as run "
                        f"r{run} on the current base; `{branch}` is superseded."
                    ),
                    links=links,
                    dedup_key=f"merge_rebuilt:{tid}:{run}",
                    facts={"ticket": tid, "run": str(run), "base": base},
                )
            )
        self._requeue(item, NextRun(run=run, previous_attempt=prev))
        _log.info("landing: ticket %s: rebuild queued as run r%d", item.ref, run)

    def _block(
        self, item: WorkItem, branch: str, base: str, paths: list[str], rebuilds: int
    ) -> None:
        tid = item.ref.id
        detail = f"{CONFLICT_PREFIX}{_named(paths)}"
        new = self.store.append_event(
            BLOCKED,
            dedup_key=f"{BLOCKED}:{tid}:{branch}:{base}",
            ticket_id=int(tid),
            data={
                "run": item.runs,
                "branch": branch,
                "base": base,
                "paths": paths,
                "rebuilds": rebuilds,
            },
        )
        ref = ItemRef(tracker=item.ref.tracker, id=tid)
        self.tracker.comment(
            ref,
            f"The result `{branch}` still conflicts with the base after {rebuilds} rebuild(s): "
            f"{detail}. The ticket is blocked; resolve the conflict, then "
            f"`torca ticket requeue {tid}`.",
            f"{BLOCKED}:{branch}:{base}",
        )
        self.tracker.set_state(ref, ItemState.BLOCKED, detail)
        if new:
            self.ctx.notice(
                Notification(
                    kind="blocked",
                    severity="warning",
                    title=f"ticket {tid}: blocked, its result does not merge",
                    body_md=f"Ticket {tid} was rebuilt {rebuilds} time(s); blocked: {detail}.",
                    dedup_key=f"{BLOCKED}:{tid}:{branch}:{base}",
                    facts={"ticket": tid, "base": base},
                )
            )

    # ------------------------------------------------------------------------------- supersede

    def _close_superseded(self, item: WorkItem, proj: ProjectConfig, events: list[Event]) -> None:
        """Close the pull requests this ticket's rebuilds replaced, once a new one is linked."""
        current = item.extra.get("pr_url")
        if not current:
            return
        closed = {e.data.get("pr_url") for e in events if e.type == SUPERSEDED_CLOSED}
        old = [
            str(e.data["pr_url"])
            for e in events
            if e.type == SUPERSEDED
            and e.data.get("pr_url")
            and e.data["pr_url"] != current
            and e.data["pr_url"] not in closed
        ]
        if not old:
            return
        found = self._closer(item, proj)
        if found is None:
            return
        closer, repo = found
        for pr_url in old:
            try:
                closer.close_superseded(repo, pr_url, str(current))
            except PublisherError as exc:
                self.failed.append(f"close {pr_url}: {redact(str(exc))}")
                continue
            self.store.append_event(
                SUPERSEDED_CLOSED,
                dedup_key=f"{SUPERSEDED_CLOSED}:{pr_url}",
                ticket_id=int(item.ref.id),
                data={"pr_url": pr_url, "superseded_by": str(current)},
            )

    def _closer(
        self, item: WorkItem, proj: ProjectConfig
    ) -> tuple[SupersedeCloser, RepoRef] | None:
        from torca.core.reconcile import bridge_publisher  # the pass imports this step

        publishers = self.deps.config.publishers
        cfg = publishers.get(proj.publisher)
        is_repos = cfg is not None and cfg.type == "repos"
        name = proj.promote_via if is_repos else proj.publisher
        if name is None:
            return None
        build = self.deps.publisher or (lambda n: bridge_publisher(self.deps.config, n))
        try:
            publisher = build(name)
        except (UnknownPluginError, PluginLoadError) as exc:
            _log.warning("landing: cannot build publisher %s: %s", name, exc)
            return None
        if not isinstance(publisher, SupersedeCloser):
            return None
        if is_repos:
            return publisher, RepoRef(url=proj.repo, base_branch=proj.base_branch)
        project = project_for(item, self.deps.config)
        if project is None:
            return None
        try:
            spec = resolve_job(
                item, project, self.deps.config, item.runs, self.deps.installation_id()
            )
        except ResolveError as exc:
            _log.warning("landing: cannot resolve ticket %s: %s", item.ref, exc)
            return None
        return publisher, spec.repo


def _merge_overrides(data: dict[str, Any]) -> dict[str, Any]:
    branch = str(data["branch"])
    return {"runner": str(data["runner"]), "start_ref": branch, "push_to": branch}


def _prev(data: dict[str, Any]) -> dict[str, Any]:
    prev = data.get("previous_attempt")
    return {"previous_attempt": dict(prev)} if isinstance(prev, dict) else {}


def step(ctx: StepContext) -> None:
    """Act on each waiting result whose latest conflict has not been acted on."""
    tracker = ctx.deps.tracker
    if not isinstance(tracker, TicketsTracker):
        return  # requeueing with a one-run override needs torca tickets
    with ctx.deps.store.read() as db:
        started = db.execute(
            "SELECT 1 FROM events WHERE type IN (?, ?, ?) LIMIT 1",
            (CONFLICT, SUPERSEDED, REBUILD_WANTED),
        ).fetchone()
    if started is None:
        return  # no conflict was ever detected: nothing to act on
    act = _Act(ctx, tracker)
    for item in tracker.list_claimed():
        try:
            act.ticket(item)
        except (PublisherError, TrackerError, TrackerUnavailable) as exc:
            act.failed.append(f"ticket {item.ref}: {redact(str(exc))}")
    if act.failed:
        raise RuntimeError("; ".join(act.failed))
