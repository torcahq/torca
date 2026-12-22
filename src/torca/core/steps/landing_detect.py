"""Reconcile step ``landing_detect``: notice when a waiting result stops merging (R2-LAND-DETECT).

For each ``in_review`` ticket with a result branch, the step reads its project's base head once
per pass and, when that differs from the base the ticket was last checked against, asks whether
the result still merges (``docs/landing.md``):

- ``repos`` projects: the base branch of the torca repos entry is fetched (once per pass) and
  :meth:`~torca.codestore.CodeStore.merge_check` runs ``git merge-tree`` in the bare entry;
- other projects: the publisher's optional :class:`~torca.plugins.MergeChecker` methods. A
  publisher that also reads :class:`~torca.plugins.OpenPulls` (``github``) answers from the pass's
  one snapshot of the repository (:mod:`torca.core.pull_snapshots`): the base head and
  ``mergeable`` come from it, a pull request not in it is not checked, and a failed snapshot
  skips the project this pass. Without a snapshot (or when it cannot tell ``mergeable``, as the
  REST fallback) ``merge_check`` is asked per ticket. A publisher without them is skipped.

``clean`` and ``conflict`` record the event ``landing.checked`` (dedup key
``landing.checked:<ticket>:<branch>:<base sha>``), so the same base is checked once per result.
A ``conflict`` also records ``landing.conflict`` (``base``, ``paths``), comments
``CONFLICT: <paths or "see PR">`` once per base and sends the notice ``merge_conflict`` once per
ticket and base. ``unknown`` records nothing: the next pass asks again. Acting on a conflict is
R2-LAND-ACT's job.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from torca.codestore import CodeStore, CodeStoreError
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.contracts.jobspec import RepoRef
from torca.core.code_refresh import BaseRefresher
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.model import ItemState, WorkItem, job_key
from torca.plugins import (
    ItemRef,
    Landed,
    LandedChecker,
    MergeCheck,
    MergeChecker,
    Notification,
    OpenPull,
    OpenPulls,
    OpenPullsReader,
    PluginLoadError,
    Publisher,
    PublisherError,
    TrackerError,
    TrackerUnavailable,
    UnknownPluginError,
)
from torca.redact import redact
from torca.store import Event, Store

_log = logging.getLogger(__name__)

CHECKED = "landing.checked"
"""The event that records the base a result was checked against."""
CONFLICT = "landing.conflict"
"""The event that records a conflict of a result with a base."""
LANDED = "landing.landed"
"""The event that records proof that a result's work is already in the base (dedup key
``landing.landed:<ticket>:<branch>``)."""
LANDED_CHECKED = "landing.landed_checked"
"""A rebuild was settled: its old result was checked once after a ``no_changes`` run, or it
needs no check (dedup key ``landing.landed_checked:<ticket>:<run>``)."""
REBUILD = "landing.rebuild"  # the same event as landing_act.REBUILD (not imported: it imports us)
COMMENT_PATHS = 20
"""At most this many paths are named in the ticket comment."""
EVENT_PATHS = 500
"""At most this many paths are kept in the ``landing.conflict`` event."""


@runtime_checkable
class LandedFinisher(Protocol):
    """The optional tracker method that finishes a ticket only if it is still as it was seen."""

    def finish_landed(self, seen: WorkItem, note: str, body_md: str, dedup_key: str) -> bool: ...


@dataclass
class _Project:
    """What the pass knows about one project's base: its head, and how to check a result."""

    base: str
    head: str | None
    store: CodeStore | None = None
    checker: MergeChecker | None = None
    repo: RepoRef | None = None
    snapshot: OpenPulls | None = None


def _seen(store: Store, dedup_key: str) -> bool:
    with store.read() as db:
        row = db.execute("SELECT 1 FROM events WHERE dedup_key = ?", (dedup_key,)).fetchone()
    return row is not None


def _open_pull(snapshot: OpenPulls, branch: str, base: str, pr_url: object) -> OpenPull | None:
    """The result's open pull request in the snapshot: by its URL, else by branch and base."""
    found = snapshot.with_url(str(pr_url)) if pr_url else None
    return found or snapshot.with_head(branch, base)


def _from_snapshot(pull: OpenPull) -> MergeCheck:
    if pull.mergeable == "clean":
        return MergeCheck.clean()
    if pull.mergeable == "conflict":
        return MergeCheck.conflict()  # GitHub names no paths
    return MergeCheck.unknown("GitHub has not computed mergeability yet")


def _ticket_id(item: WorkItem) -> int | None:
    value = item.ref.id
    return int(value) if value.isascii() and value.isdigit() else None


class _Detect:
    def __init__(self, ctx: StepContext) -> None:
        self.ctx = ctx
        self.deps = ctx.deps
        self.projects: dict[str, _Project | None] = {}
        self.publishers: dict[str, Publisher | None] = {}
        self.refresher: BaseRefresher | None = None
        self.failed: list[str] = []
        self.warned: set[str] = set()
        self.broken: set[str] = set()
        """Projects whose base could not be read this pass."""
        self.pulls = ctx.pulls

    # ---------------------------------------------------------------------------- per project

    def _is_repos(self, publisher: str) -> bool:
        cfg = self.deps.config.publishers.get(publisher)
        return cfg is not None and cfg.type == "repos"

    def _publisher(self, name: str) -> Publisher | None:
        if self.pulls is not None:
            return self.pulls.publisher(name)
        if name not in self.publishers:
            from torca.core.reconcile import bridge_publisher  # the pass imports this step

            build = self.deps.publisher or (lambda n: bridge_publisher(self.deps.config, n))
            try:
                self.publishers[name] = build(name)
            except (UnknownPluginError, PluginLoadError) as exc:
                _log.warning("landing: cannot build publisher %s: %s", name, exc)
                self.publishers[name] = None
        return self.publishers[name]

    def checkable(self, name: str) -> bool:
        """Whether results of project ``name`` can be checked at all (no I/O)."""
        proj = self.deps.config.projects[name]
        if self._is_repos(proj.publisher):
            return self.deps.code_store is not None
        return isinstance(self._publisher(proj.publisher), MergeChecker)

    def project(self, name: str, repo: RepoRef) -> _Project | None:
        """The project's base head, read once per pass; ``None`` when it cannot be checked."""
        if name not in self.projects:
            try:
                self.projects[name] = self._project(name, repo)
            except (CodeStoreError, PublisherError) as exc:
                self.failed.append(f"base of {name}: {redact(str(exc))}")
                self.broken.add(name)
                self.projects[name] = None
        return self.projects[name]

    def _project(self, name: str, repo: RepoRef) -> _Project | None:
        proj = self.deps.config.projects[name]
        if self._is_repos(proj.publisher):
            code_store = self.deps.code_store
            if code_store is None:
                return None
            if self.refresher is None:
                self.refresher = BaseRefresher(self.deps.config, code_store)
            refreshed = self.refresher.refresh(name)
            if not refreshed.ok:
                raise CodeStoreError(refreshed.reason)
            head = refreshed.commit or code_store.commit(name, proj.base_branch)
            return _Project(base=proj.base_branch, head=head, store=code_store, repo=repo)
        publisher = self._publisher(proj.publisher)
        if not isinstance(publisher, MergeChecker):
            return None  # this publisher cannot tell: skipped
        snapshot = None
        if self.pulls is not None and isinstance(publisher, OpenPullsReader):
            snapshot = self.pulls.snapshot(proj.publisher, repo)
            if snapshot is None:  # failed or put off (logged by the pass): next pass
                self.broken.add(name)
                return None
        head = snapshot.base_heads.get(proj.base_branch) if snapshot is not None else None
        if head is None:
            head = publisher.base_head(repo, proj.base_branch)
        return _Project(
            base=proj.base_branch, head=head, checker=publisher, repo=repo, snapshot=snapshot
        )

    # ----------------------------------------------------------------------------- per ticket

    def repo(self, item: WorkItem, project: str) -> RepoRef | None:
        proj = self.deps.config.projects[project]
        if self._is_repos(proj.publisher):
            return RepoRef(url=proj.repo, base_branch=proj.base_branch)
        try:  # the repository exactly as the job saw it
            return resolve_job(
                item, project, self.deps.config, item.runs, self.deps.installation_id()
            ).repo
        except ResolveError as exc:
            _log.warning("landing: cannot check ticket %s: %s", item.ref, exc)
            return None

    def ticket(self, item: WorkItem, checkable: set[str]) -> None:
        branch = item.extra.get("branch")
        if item.state is not ItemState.IN_REVIEW or not branch:
            return
        project = project_for(item, self.deps.config)
        landed = self._landed_event(item.ref.id, str(branch))
        if landed is not None and project is not None:  # a crash left the ticket in review
            self._finish(item, project, str(branch), landed.data, item.extra.get("pr_url"))
            return
        if project not in checkable:
            return
        repo = self.repo(item, project)
        if repo is None:
            return
        state = self.project(project, repo)
        if state is None or state.head is None:
            return
        tid = item.ref.id
        checked_key = f"{CHECKED}:{tid}:{branch}:{state.head}"
        if _seen(self.deps.store, checked_key):
            return
        pr_url = item.extra.get("pr_url")
        if state.store is not None:
            result: MergeCheck | None = state.store.merge_check(project, str(branch), state.base)
        elif state.snapshot is not None and state.snapshot.mergeable_known:
            pull = _open_pull(state.snapshot, str(branch), state.base, pr_url)
            if pull is None:
                return  # not open: the pass's pull request check handles it
            result = _from_snapshot(pull)
        elif state.checker is not None:
            if (
                state.snapshot is not None
                and _open_pull(state.snapshot, str(branch), state.base, pr_url) is None
            ):
                return
            result = state.checker.merge_check(
                repo, str(branch), state.base, pr_url=str(pr_url) if pr_url else None
            )
        else:
            return
        if result is None:
            return
        if result.status == "unknown":
            self._unknown(item, result, warn=state.store is not None)
            return
        if result.status == "conflict":
            proof = self._prove(item, project, state, str(branch), pr_url)
            if proof is not None:  # already in the base: nothing to merge or rebuild
                self._record_landed(item, project, str(branch), state, proof, pr_url)
                return
            self._conflict(item, project, str(branch), state.base, state.head, result, pr_url)
        self.deps.store.append_event(
            CHECKED,
            dedup_key=checked_key,
            ticket_id=_ticket_id(item),
            data={"branch": str(branch), "base": state.head, "result": result.status},
        )

    def _unknown(self, item: WorkItem, result: MergeCheck, *, warn: bool) -> None:
        if warn and result.detail not in self.warned:
            self.warned.add(result.detail)
            _log.warning("landing: merge check refused: %s", result.detail)
        else:
            _log.info("landing: ticket %s not checked yet: %s", item.ref, result.detail)

    def _conflict(
        self,
        item: WorkItem,
        project: str,
        branch: str,
        base: str,
        base_sha: str,
        result: MergeCheck,
        pr_url: object,
    ) -> None:
        tid = item.ref.id
        paths = result.paths
        new = self.deps.store.append_event(
            CONFLICT,
            dedup_key=f"{CONFLICT}:{tid}:{branch}:{base_sha}",
            ticket_id=_ticket_id(item),
            data={"branch": branch, "base": base_sha, "paths": paths[:EVENT_PATHS]},
        )
        named = ", ".join(paths[:COMMENT_PATHS])
        if len(paths) > COMMENT_PATHS:
            named += f" and {len(paths) - COMMENT_PATHS} more"
        if new:
            links = {"pull request": str(pr_url)} if pr_url else {}
            self.ctx.notice(
                Notification(
                    kind="merge_conflict",
                    severity="warning",
                    title=f"ticket {tid}: result no longer merges into {base}",
                    body_md=(
                        f"The result `{branch}` of ticket {tid} ({project}) conflicts with "
                        f"`{base}` at {base_sha[:12]}: {named or 'see the pull request'}."
                    ),
                    links=links,
                    dedup_key=f"merge_conflict:{tid}:{base_sha}",
                    facts={"ticket": tid, "project": project, "base": base_sha},
                )
            )
        ref = ItemRef(tracker=item.ref.tracker, id=tid)
        self.deps.tracker.comment(
            ref, f"CONFLICT: {named or 'see PR'}", f"{CONFLICT}:{tid}:{base_sha}"
        )

    # ------------------------------------------------------------------------------- landed

    def _landed_event(self, tid: str, branch: str) -> Event | None:
        with self.deps.store.read() as db:
            row = db.execute(
                "SELECT id FROM events WHERE dedup_key = ?", (f"{LANDED}:{tid}:{branch}",)
            ).fetchone()
        if row is None:
            return None
        return next((e for e in self.deps.store.list_events(int(tid)) if e.id == row[0]), None)

    def _prove(
        self, item: WorkItem, project: str, state: _Project, branch: str, pr_url: object
    ) -> Landed | None:
        """Proof that the work of ``branch`` is in the base, else ``None`` (never a guess)."""
        proj = self.deps.config.projects[project]
        try:
            if state.store is not None:
                found = state.store.landed(project, branch, state.base)
                if found.status != "landed":
                    found = self._merged_elsewhere(project, branch, state.store) or found
            else:
                checker = state.checker
                if not isinstance(checker, LandedChecker) or state.repo is None:
                    return None
                found = checker.landed(
                    state.repo, branch, proj.base_branch, pr_url=str(pr_url) if pr_url else None
                )
        except (CodeStoreError, PublisherError) as exc:
            _log.warning("landing: ticket %s: landed check failed: %s", item.ref, redact(str(exc)))
            return None
        if found.status == "landed" and found.ref:
            return found
        _log.info("landing: ticket %s: not proven in the base: %s", item.ref, found.detail)
        return None

    def _merged_elsewhere(self, project: str, branch: str, store: CodeStore) -> Landed | None:
        """For a ``repos`` project: is the head of ``branch`` in a pull request that the
        ``promote_via`` forge merged into the base (a batch pull request, also squashed)?"""
        proj = self.deps.config.projects[project]
        if proj.promote_via is None:
            return None
        publisher = self._publisher(proj.promote_via)
        if not isinstance(publisher, LandedChecker):
            return None
        head = store.commit(project, branch)
        if head is None:
            return None
        repo = RepoRef(url=proj.repo, base_branch=proj.base_branch)
        return publisher.landed_commit(repo, head, proj.base_branch)

    def _record_landed(
        self,
        item: WorkItem,
        project: str,
        branch: str,
        state: _Project,
        proof: Landed,
        pr_url: object,
    ) -> None:
        tid = item.ref.id
        data = {
            "branch": branch,
            "base": state.head,
            "ref": proof.ref,
            "how": proof.detail,
            "pr_url": str(pr_url) if pr_url else None,
        }
        # The event comes first: a crash before the state change is repaired by the next pass.
        self.deps.store.append_event(
            LANDED,
            dedup_key=f"{LANDED}:{tid}:{branch}",
            ticket_id=_ticket_id(item),
            data=data,
        )
        self._finish(item, project, branch, data, pr_url)

    def _finish(
        self, item: WorkItem, project: str, branch: str, data: Mapping[str, object], pr_url: object
    ) -> None:
        """Close the old pull request where the publisher can, then make the ticket done."""
        tid = item.ref.id
        ref = str(data.get("ref"))
        if pr_url:
            self._close(project, str(pr_url), ref, tid)
        note = f"landed elsewhere: {ref}"
        body = (
            f"Already in the base branch: `{branch}` landed as {ref} ({data.get('how')}). "
            "The ticket is done and torca does not run it again."
        )
        tracker, key = self.deps.tracker, f"{LANDED}:{branch}"
        if isinstance(tracker, LandedFinisher):
            if not tracker.finish_landed(item, note, body, key):
                _log.info("landing: ticket %s moved on while its proof was read", item.ref)
            return
        itemref = ItemRef(tracker=item.ref.tracker, id=tid)
        tracker.set_state(itemref, ItemState.DONE, note)
        tracker.comment(itemref, body, key)

    def _close(self, project: str, pr_url: str, ref: str, tid: str) -> None:
        """Best effort: a pull request that cannot be closed does not keep the ticket open."""
        proj = self.deps.config.projects[project]
        if self._is_repos(proj.publisher):
            name, repo = proj.promote_via, RepoRef(url=proj.repo, base_branch=proj.base_branch)
        else:
            name, repo = proj.publisher, None
        if name is None:
            return
        publisher = self._publisher(name)
        if not isinstance(publisher, LandedChecker):
            return
        try:
            if repo is None:
                repo = RepoRef(url=proj.repo, base_branch=proj.base_branch)
            publisher.close_landed(repo, pr_url, ref)
        except PublisherError as exc:
            _log.warning("landing: ticket %s: cannot close %s: %s", tid, pr_url, redact(str(exc)))

    def blocked_rebuilds(self) -> None:
        """A rebuild that found nothing to do (``no_changes``) left its ticket blocked: check the
        old result again, once per rebuild. Proof: done. Otherwise the block stays, with a note.

        Only rebuilds not yet settled are read: a ``landing.landed_checked`` event after the
        ticket's last ``landing.rebuild`` settles it (written once the ticket is done, kept
        blocked with a note, or needs no check). A rebuild whose run has not finished costs no
        tracker call.
        """
        with self.deps.store.read() as db:
            rows = db.execute(
                "SELECT r.ticket_id FROM events r WHERE r.type = ? AND r.ticket_id IS NOT NULL"
                " GROUP BY r.ticket_id HAVING MAX(r.id) > COALESCE((SELECT MAX(d.id) FROM events d"
                " WHERE d.ticket_id = r.ticket_id AND d.type = ?), 0)",
                (REBUILD, LANDED_CHECKED),
            ).fetchall()
        for (tid,) in rows:
            try:
                self._blocked(str(tid))
            except (CodeStoreError, PublisherError, TrackerError, TrackerUnavailable) as exc:
                self.failed.append(f"ticket {tid}: {redact(str(exc))}")

    def _settle(self, tid: str, run: int, data: Mapping[str, object]) -> None:
        """Record that the rebuild ``run`` of ticket ``tid`` needs no more checks."""
        self.deps.store.append_event(
            LANDED_CHECKED,
            dedup_key=f"{LANDED_CHECKED}:{tid}:{run}",
            ticket_id=int(tid),
            data={"run": run, **data},
        )

    def _blocked(self, tid: str) -> None:
        events = self.deps.store.list_events(int(tid))
        rebuild = next((e for e in reversed(events) if e.type == REBUILD), None)
        if rebuild is None:
            return
        run = int(rebuild.data.get("run", -1))
        tracker = self.deps.tracker.name
        key = job_key(self.deps.installation_id(), tracker, tid, run)
        finished = next((e for e in events if e.type == FINISHED_EVENT and e.job_key == key), None)
        if finished is None:
            return  # the rebuild has not finished yet
        if finished.data.get("outcome") != "no_changes":
            self._settle(tid, run, {"skipped": "the rebuild did not end with no_changes"})
            return
        item = self.deps.tracker.get(ItemRef(tracker=tracker, id=tid))
        if item is not None and item.state is ItemState.RUNNING and item.runs == run:
            return  # the outcome is recorded, the state change not yet
        if item is None or item.state is not ItemState.BLOCKED or item.runs != run:
            self._settle(tid, run, {"skipped": "the ticket moved on"})
            return
        prev = rebuild.data.get("previous_attempt") or {}
        branch = str(prev.get("branch") or "") if isinstance(prev, Mapping) else ""
        project = project_for(item, self.deps.config)
        if not branch or project is None:
            self._settle(tid, run, {"skipped": "no old result to check"})
            return
        pr_url = rebuild.data.get("pr_url")
        done = self._landed_event(tid, branch)
        if done is not None:  # recorded, but the ticket is still blocked
            self._finish(item, project, branch, done.data, pr_url)
            self._settle(tid, run, {"branch": branch, "landed": done.data.get("ref")})
            return
        state = None
        if self.checkable(project):
            repo = self.repo(item, project)
            state = self.project(project, repo) if repo is not None else None
            if project in self.broken:
                return  # the base could not be read this pass: asked again next pass
        if state is not None and state.head is not None:
            proof = self._prove(item, project, state, branch, pr_url)
            if proof is not None:
                self._record_landed(item, project, branch, state, proof, pr_url)
                self._settle(tid, run, {"branch": branch, "landed": proof.ref})
                return
        self.deps.tracker.comment(
            ItemRef(tracker=item.ref.tracker, id=tid),
            f"Run r{item.runs} found nothing to change, so the work of `{branch}` may already be "
            "in the base branch; torca could not prove it. Check the base, then close the ticket "
            f"or `torca ticket requeue {tid}`.",
            f"{LANDED_CHECKED}:{branch}",
        )
        self._settle(tid, run, {"branch": branch, "base": state.head if state else None})


def step(ctx: StepContext) -> None:
    """Check each waiting result whose base moved since its last check."""
    deps = ctx.deps
    detect = _Detect(ctx)
    checkable = {name for name in deps.config.projects if detect.checkable(name)}
    if not checkable:
        return
    for item in deps.tracker.list_claimed():
        try:
            detect.ticket(item, checkable)
        except (CodeStoreError, PublisherError, TrackerError, TrackerUnavailable) as exc:
            detect.failed.append(f"ticket {item.ref}: {redact(str(exc))}")
    detect.blocked_rebuilds()
    if detect.failed:
        raise RuntimeError("; ".join(detect.failed))
