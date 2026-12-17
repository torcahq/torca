"""Reconcile step ``landing_detect``: notice when a waiting result stops merging (R2-LAND-DETECT).

For each ``in_review`` ticket with a result branch, the step reads its project's base head once
per pass and, when that differs from the base the ticket was last checked against, asks whether
the result still merges (``docs/landing.md``):

- ``repos`` projects: the base branch of the torca repos entry is fetched (once per pass) and
  :meth:`~torca.codestore.CodeStore.merge_check` runs ``git merge-tree`` in the bare entry;
- other projects: the publisher's optional :class:`~torca.plugins.MergeChecker` methods
  (``github``: one ``GET /pulls/<n>`` per ticket, with the read token). A publisher without them
  is skipped.

``clean`` and ``conflict`` record the event ``landing.checked`` (dedup key
``landing.checked:<ticket>:<branch>:<base sha>``), so the same base is checked once per result.
A ``conflict`` also records ``landing.conflict`` (``base``, ``paths``), comments
``CONFLICT: <paths or "see PR">`` once per base and sends the notice ``merge_conflict`` once per
ticket and base. ``unknown`` records nothing: the next pass asks again. Acting on a conflict is
R2-LAND-ACT's job.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from torca.codestore import CodeStore, CodeStoreError
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.contracts.jobspec import RepoRef
from torca.core.code_refresh import BaseRefresher
from torca.core.reconcile_steps import StepContext
from torca.model import ItemState, WorkItem
from torca.plugins import (
    ItemRef,
    MergeCheck,
    MergeChecker,
    Notification,
    PluginLoadError,
    Publisher,
    PublisherError,
    TrackerError,
    TrackerUnavailable,
    UnknownPluginError,
)
from torca.redact import redact
from torca.store import Store

_log = logging.getLogger(__name__)

CHECKED = "landing.checked"
"""The event that records the base a result was checked against."""
CONFLICT = "landing.conflict"
"""The event that records a conflict of a result with a base."""
COMMENT_PATHS = 20
"""At most this many paths are named in the ticket comment."""
EVENT_PATHS = 500
"""At most this many paths are kept in the ``landing.conflict`` event."""


@dataclass
class _Project:
    """What the pass knows about one project's base: its head, and how to check a result."""

    base: str
    head: str | None
    store: CodeStore | None = None
    checker: MergeChecker | None = None


def _seen(store: Store, dedup_key: str) -> bool:
    with store.read() as db:
        row = db.execute("SELECT 1 FROM events WHERE dedup_key = ?", (dedup_key,)).fetchone()
    return row is not None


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

    # ---------------------------------------------------------------------------- per project

    def _is_repos(self, publisher: str) -> bool:
        cfg = self.deps.config.publishers.get(publisher)
        return cfg is not None and cfg.type == "repos"

    def _publisher(self, name: str) -> Publisher | None:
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
            return _Project(base=proj.base_branch, head=head, store=code_store)
        publisher = self._publisher(proj.publisher)
        if not isinstance(publisher, MergeChecker):
            return None  # this publisher cannot tell: skipped
        head = publisher.base_head(repo, proj.base_branch)
        return _Project(base=proj.base_branch, head=head, checker=publisher)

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
        elif state.checker is not None:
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
    if detect.failed:
        raise RuntimeError("; ".join(detect.failed))
