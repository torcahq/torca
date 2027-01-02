"""Reconcile step ``landing_detect``: notice when a waiting result stops merging.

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

A ticket that a conflict sent back to ``ready`` for a rebuild (``landing.rebuild`` with the old
``pr_url``) is watched until its rebuild run is claimed (LANDED-WHILE-READY): once the old pull
request has left the pass's open-pull snapshot and its work is proven in the base, the ticket is
done without the run (:meth:`_Detect.waiting_rebuilds`).

A ticket whose newest run torca queued by itself (a rebuild, a ``merge`` run, a requeue of its own
report) has earlier pull requests, superseded ones included (LANDED-OLDER-PR). Before a conflict
of its newest result is recorded, and while its rebuild waits ``ready``, each of them that is not
open is asked about (``merged_pull``, one read): merged into the base branch, the ticket is done
with that pull request as the proof (``landing.landed`` with ``older``). Earlier runs are only
those since the last run that torca did not queue by itself (:meth:`_Detect._origin`), so a run
a person asked for is never cut short by a pull request merged before they asked.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from torca.bases import shown_base
from torca.codestore import CodeStore, CodeStoreError
from torca.config.resolve import ResolveError, project_for, resolve_job
from torca.contracts.jobspec import RepoRef
from torca.core import pull_snapshots
from torca.core.code_refresh import BaseRefresher
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT, requeue_claim_id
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
    PublisherUnavailable,
    TrackerError,
    TrackerUnavailable,
    UnknownPluginError,
)
from torca.redact import redact
from torca.store import Event, Store, TicketEvent

if TYPE_CHECKING:
    from torca.forges import MergedPull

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
needs no check (dedup key ``landing.landed_checked:<ticket>:<run>``; a recheck or repair appends
``:after:<event id>``). With ``recheck`` it is checked again once a pull request in ``watch``
is no longer open."""
VERSION = 2
"""The ``v`` of ``landing.landed_checked`` events written by this version (an older version's
events have none and are checked again once, see :meth:`_Detect.blocked_rebuilds`)."""
REPAIRS_PER_PASS = 5
"""At most this many rebuilds settled by an older version are repaired per pass; one that is put
off (nothing written) does not count."""
REPAIR_LOOKAHEAD = 40
"""At most this many of them are looked at per pass, those put off included: bounds the calls."""
EVENT_CLAIMED = "item.claimed"  # intake.EVENT_CLAIMED (not imported: intake is heavy)
REBUILD = "landing.rebuild"  # the same event as landing_act.REBUILD (not imported: it imports us)
MERGE_QUEUED = "landing.merge_queued"  # landing_act.MERGE_QUEUED
LANDING_BLOCKED = "landing.blocked"  # landing_act.BLOCKED
READY_CHECKED = "landing.ready_checked"
"""A rebuild queued with an old pull request was settled before its run started: the old pull
request was closed (proven in the base or not), or the ticket moved on (dedup key
``landing.ready_checked:<ticket>:<run>``). A settled rebuild is not read again."""
_RUN_EVENTS = (REBUILD, MERGE_QUEUED, LANDING_BLOCKED, EVENT_CLAIMED, FINISHED_EVENT)
"""The events that change which run a ticket waits for."""
_PERSON_KINDS = ("state", "reset", "claim", "release")
"""Ticket history kinds that, after the rebuild's own requeue, mean the ticket moved on."""
COMMENT_PATHS = 20
"""At most this many paths are named in the ticket comment."""
EVENT_PATHS = 500
"""At most this many paths are kept in the ``landing.conflict`` event."""


@runtime_checkable
class MergedPullReader(Protocol):
    """The optional forge method that tells whether a pull request is merged, and into which
    branch (``github``: one ``GET /pulls/<n>``, read token)."""

    def merged_pull(self, repo: RepoRef, pr_url: str) -> MergedPull | None: ...


@runtime_checkable
class PullTouchReader(Protocol):
    """The optional forge method that tells whether a person reviewed a pull request or pushed
    to it (``github``: two read calls)."""

    def pull_touched(self, repo: RepoRef, pr_url: str, head_sha: str) -> bool: ...


@dataclass(frozen=True)
class _Older:
    """A pull request of an earlier run of the ticket."""

    run: int
    branch: str | None
    pr_url: str


_TORCA_NOTES = ("landing: rebuild as run r{run}", "landing: merge run as run r{run}")
"""The notes of torca's own requeues for run ``run`` (``landing_act._requeue``)."""


@runtime_checkable
class LandedFinisher(Protocol):
    """The optional tracker method that finishes a ticket only if it is still as it was seen."""

    def finish_landed(
        self, seen: WorkItem, note: str, body_md: str, dedup_key: str, *, exact: bool = False
    ) -> bool: ...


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
        self.projects: dict[tuple[str, str], _Project | None] = {}
        self.publishers: dict[str, Publisher | None] = {}
        self.refresher: BaseRefresher | None = None
        self.failed: list[str] = []
        self.warned: set[str] = set()
        self.broken: set[tuple[str, str]] = set()
        """The ``(project, base branch)`` pairs whose base could not be read this pass. Two bases
        of one repository are read, and fail, apart."""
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
        key = (name, repo.base_branch)
        if key not in self.projects:
            try:
                self.projects[key] = self._project(name, repo)
            except (CodeStoreError, PublisherError) as exc:
                other = repo.base_branch != shown_base(self.deps.config.projects[name])
                which = f"{repo.base_branch}: " if other else ""
                self.failed.append(f"base of {name}: {which}{redact(str(exc))}")
                self.broken.add(key)
                self.projects[key] = None
        return self.projects[key]

    def is_broken(self, name: str, repo: RepoRef | None) -> bool:
        """Whether the base ``repo`` names could not be read this pass."""
        return repo is not None and (name, repo.base_branch) in self.broken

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
            head = refreshed.commit or code_store.commit(name, shown_base(proj))
            return _Project(base=shown_base(proj), head=head, store=code_store, repo=repo)
        publisher = self._publisher(proj.publisher)
        if not isinstance(publisher, MergeChecker):
            return None  # this publisher cannot tell: skipped
        snapshot = None
        if self.pulls is not None and isinstance(publisher, OpenPullsReader):
            snapshot = self.pulls.snapshot(proj.publisher, repo)
            if snapshot is None:  # failed or put off (logged by the pass): next pass
                self.broken.add((name, repo.base_branch))
                return None
        head = snapshot.base_heads.get(repo.base_branch) if snapshot is not None else None
        if head is None:
            head = publisher.base_head(repo, repo.base_branch)
        return _Project(
            base=repo.base_branch, head=head, checker=publisher, repo=repo, snapshot=snapshot
        )

    # ----------------------------------------------------------------------------- per ticket

    def repo(self, item: WorkItem, project: str) -> RepoRef | None:
        proj = self.deps.config.projects[project]
        if self._is_repos(proj.publisher):
            return RepoRef(url=proj.repo, base_branch=shown_base(proj))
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
            events = self.deps.store.list_events(int(tid)) if _ticket_id(item) else []
            first = self._origin(tid, events, item.runs) if events else item.runs
            older = self._older_merged(
                item, project, repo, events, first, item.runs, exclude={str(pr_url or "")}
            )
            if older is not None:  # an earlier pull request is merged: the ticket is done
                found, earlier = older
                self._record_landed(item, project, str(branch), state, found, pr_url, older=earlier)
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
        """Proof that the work of ``branch`` is in the base, else ``None`` (never a guess).

        Raises :class:`PublisherUnavailable` when the forge cannot answer now: nothing is recorded
        for the ticket and the next pass asks again."""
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
                    state.repo, branch, state.base, pr_url=str(pr_url) if pr_url else None
                )
        except PublisherUnavailable:
            raise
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
        repo = RepoRef(url=proj.repo, base_branch=shown_base(proj))
        return publisher.landed_commit(repo, head, shown_base(proj))

    def _record_landed(
        self,
        item: WorkItem,
        project: str,
        branch: str,
        state: _Project,
        proof: Landed,
        pr_url: object,
        *,
        older: _Older | None = None,
    ) -> None:
        tid = item.ref.id
        data: dict[str, object] = {
            "branch": branch,
            "base": state.head,
            "ref": proof.ref,
            "how": proof.detail,
            "pr_url": str(pr_url) if pr_url else None,
        }
        if older is not None:
            data["older"] = {"run": older.run, "branch": older.branch, "pr_url": older.pr_url}
        # The event comes first: a crash before the state change is repaired by the next pass.
        self.deps.store.append_event(
            LANDED,
            dedup_key=f"{LANDED}:{tid}:{branch}",
            ticket_id=_ticket_id(item),
            data=data,
        )
        self._finish(item, project, branch, data, pr_url)

    def _finish(
        self,
        item: WorkItem,
        project: str,
        branch: str,
        data: Mapping[str, object],
        pr_url: object,
        *,
        exact: bool = False,
    ) -> bool:
        """Close the old pull request where the publisher can, then make the ticket done.

        ``exact``: only if the ticket is unchanged since ``item`` was read (a ``ready`` ticket),
        which needs a :class:`LandedFinisher`. ``False`` when the ticket was left as it is."""
        tid = item.ref.id
        ref = str(data.get("ref"))
        if exact and not isinstance(self.deps.tracker, LandedFinisher):
            return False
        if pr_url:
            self._close(project, str(pr_url), ref, tid)
        note = f"landed elsewhere: {ref}"
        body = (
            f"Already in the base branch: `{branch}` landed as {ref} ({data.get('how')}). "
            "The ticket is done and torca does not run it again."
        )
        tracker, key = self.deps.tracker, f"{LANDED}:{branch}"
        if isinstance(tracker, LandedFinisher):
            done = (
                tracker.finish_landed(item, note, body, key, exact=True)
                if exact
                else tracker.finish_landed(item, note, body, key)
            )
            if not done:
                _log.info("landing: ticket %s moved on while its proof was read", item.ref)
            return done
        itemref = ItemRef(tracker=item.ref.tracker, id=tid)
        tracker.set_state(itemref, ItemState.DONE, note)
        tracker.comment(itemref, body, key)
        return True

    def _close(self, project: str, pr_url: str, ref: str, tid: str) -> None:
        """Best effort: a pull request that cannot be closed does not keep the ticket open."""
        proj = self.deps.config.projects[project]
        if self._is_repos(proj.publisher):
            name, repo = proj.promote_via, RepoRef(url=proj.repo, base_branch=shown_base(proj))
        else:
            name, repo = proj.publisher, None
        if name is None:
            return
        publisher = self._publisher(name)
        if not isinstance(publisher, LandedChecker):
            return
        try:
            if repo is None:
                repo = RepoRef(url=proj.repo, base_branch=shown_base(proj))
            publisher.close_landed(repo, pr_url, ref)
        except PublisherError as exc:
            _log.warning("landing: ticket %s: cannot close %s: %s", tid, pr_url, redact(str(exc)))

    # ------------------------------------------------------------- earlier pull requests (older)

    def _origin(self, tid: str, events: list[Event], run: int) -> int:
        """The first run of the chain that ends with ``run`` in which torca queued each next run
        by itself; ``run`` itself when a person (or intake for another reason) started it."""
        history = self.deps.store.ticket_events(int(tid))
        queued = {
            int(e.data.get("run", -1) or -1) for e in events if e.type in (REBUILD, MERGE_QUEUED)
        }
        while run > 1 and self._queued_by_torca(tid, history, queued, run):
            run -= 1
        return run

    def _queued_by_torca(
        self, tid: str, history: list[TicketEvent], queued: set[int], run: int
    ) -> bool:
        """Whether torca queued run ``run`` by itself: its claim is the requeue of run
        ``run - 1`` by its own report, or it follows torca's own requeue to ``ready`` for that
        run (``landing.rebuild``, ``landing.merge_queued``) with no change by a person between."""
        at = next(
            (
                i
                for i in range(len(history) - 1, -1, -1)
                if history[i].kind == "claim" and history[i].data.get("run") == run
            ),
            None,
        )
        if at is None:
            return False
        prev = job_key(self.deps.installation_id(), self.deps.tracker.name, tid, run - 1)
        if history[at].data.get("claim_id") == requeue_claim_id(prev):
            return True
        if run not in queued:
            return False
        notes = {n.format(run=run) for n in _TORCA_NOTES}
        for event in reversed(history[:at]):
            if (
                event.kind == "state"
                and event.body in notes
                and event.data.get("to") == ItemState.READY.value
            ):
                return True
            if event.kind in ("state", "reset", "release", "claim"):
                return False  # a person changed the ticket after torca's requeue
        return False

    def _older_pulls(
        self, tid: str, events: list[Event], first: int, last: int, exclude: set[str]
    ) -> list[_Older]:
        """The pull requests of runs ``first`` to ``last``, newest first, without ``exclude``:
        those of the runs' reports and those the rebuilds of these runs superseded."""
        inst, tracker = self.deps.installation_id(), self.deps.tracker.name
        finished = {e.job_key: e for e in events if e.type == FINISHED_EVENT}
        found: dict[str, _Older] = {}

        def add(run: int, branch: object, pr_url: object) -> None:
            url = str(pr_url) if pr_url else ""
            if url and url not in exclude and url not in found:
                found[url] = _Older(run=run, branch=str(branch) if branch else None, pr_url=url)

        # A rebuild queued as run ``n`` names the pull request it superseded, of run ``n - 1``.
        rebuilds = {int(e.data.get("run", -1) or -1): e for e in events if e.type == REBUILD}
        for run in range(last, first - 1, -1):
            done = finished.get(job_key(inst, tracker, tid, run))
            if done is not None:
                add(run, done.data.get("branch"), done.data.get("pr_url"))
            rebuilt = rebuilds.get(run + 1)
            if rebuilt is not None:
                prev = rebuilt.data.get("previous_attempt") or {}
                branch = prev.get("branch") if isinstance(prev, Mapping) else None
                add(run, branch, rebuilt.data.get("pr_url"))
        return list(found.values())

    def _merge_reader(
        self, project: str, repo: RepoRef | None
    ) -> tuple[MergedPullReader, RepoRef] | None:
        """The forge that has the project's pull requests, if it can tell a merge."""
        proj = self.deps.config.projects[project]
        if self._is_repos(proj.publisher):
            name, repo = proj.promote_via, RepoRef(url=proj.repo, base_branch=shown_base(proj))
        else:
            name = proj.publisher
        if name is None or repo is None:
            return None
        publisher = self._publisher(name)
        if not isinstance(publisher, MergedPullReader):
            return None
        return publisher, repo

    def _older_merged(
        self,
        item: WorkItem,
        project: str,
        repo: RepoRef | None,
        events: list[Event],
        first: int,
        last: int,
        *,
        exclude: set[str],
        skip_settled: bool = False,
    ) -> tuple[Landed, _Older] | None:
        """An earlier pull request of runs ``first`` to ``last`` that the forge says is merged
        into the project's base branch, else ``None``. A pull request in the pass's open-pull
        snapshot costs no call; one found closed and not merged into the base is settled
        (:func:`~torca.core.pull_snapshots.settle`), and with ``skip_settled`` a settled one is
        not asked about again for now.

        Raises :class:`PublisherUnavailable` when the open pull requests or a pull request cannot
        be read now: nothing is decided for the ticket this pass."""
        tid = item.ref.id
        pulls = self._older_pulls(tid, events, first, last, exclude) if first < last else []
        if not pulls:
            return None
        reader = self._merge_reader(project, repo)
        if reader is None:
            return None
        forge, forge_repo = reader
        has, snapshot = self._watch(project, repo)
        if has and snapshot is None:
            raise PublisherUnavailable("the open pull requests could not be read this pass")
        base = (
            repo.base_branch
            if repo is not None and not self._is_repos(self.deps.config.projects[project].publisher)
            else shown_base(self.deps.config.projects[project])
        )
        tid_int = _ticket_id(item)
        for pull in pulls:
            if snapshot is not None and snapshot.with_url(pull.pr_url) is not None:
                pull_snapshots.reopen(self.deps.store, pull.pr_url, tid_int)
                continue  # open: not merged
            if skip_settled and pull_snapshots.settled(self.deps.store, pull.pr_url):
                continue
            try:
                merged = forge.merged_pull(forge_repo, pull.pr_url)
            except PublisherUnavailable:
                raise
            except PublisherError as exc:
                _log.warning(
                    "landing: ticket %s: cannot read %s: %s",
                    item.ref,
                    pull.pr_url,
                    redact(str(exc)),
                )
                if snapshot is not None:  # do not ask again every pass while a rebuild waits
                    pull_snapshots.settle(self.deps.store, pull.pr_url, tid_int, "unreadable")
                continue
            if merged is not None and merged.base == base:
                how = f"pull request {pull.pr_url} of run r{pull.run} was merged into {base}"
                return Landed.yes(pull.pr_url, f"{how} ({merged.sha[:12]})"), pull
            if snapshot is not None:  # not open, and not merged into the base: closed for good
                why = "merged into another branch" if merged is not None else "closed unmerged"
                pull_snapshots.settle(self.deps.store, pull.pr_url, tid_int, why)
        return None

    def blocked_rebuilds(self) -> None:
        """A rebuild that found nothing to do (``no_changes``) left its ticket blocked: check the
        old results again. Proof: done. Otherwise the block stays, with a note.

        Three kinds of tickets are read, each at most once per pass:

        - a rebuild not settled yet (no ``landing.landed_checked`` after the ticket's last
          ``landing.rebuild``). A rebuild whose run has not finished costs no tracker call, and
          one whose run torca requeued by itself waits for the run that continues it;
        - a rebuild settled without proof while an old pull request was open (``recheck``): it
          is checked again once such a pull request has left the pass's open-pull snapshot. No
          call is made while they are all open;
        - a rebuild that an older version settled (no ``v``), at most :data:`REPAIRS_PER_PASS`
          per pass: it is checked again once with today's rules. One that is put off does not
          count; at most :data:`REPAIR_LOOKAHEAD` are looked at.
        """
        with self.deps.store.read() as db:
            pending = db.execute(
                "SELECT r.ticket_id FROM events r WHERE r.type = ? AND r.ticket_id IS NOT NULL"
                " GROUP BY r.ticket_id HAVING MAX(r.id) > COALESCE((SELECT MAX(d.id) FROM events d"
                " WHERE d.ticket_id = r.ticket_id AND d.type = ?), 0)",
                (REBUILD, LANDED_CHECKED),
            ).fetchall()
            latest = (
                "SELECT d.ticket_id, d.id FROM events d WHERE d.type = ? AND d.ticket_id IS NOT"
                " NULL AND d.id = (SELECT MAX(x.id) FROM events x WHERE x.ticket_id = d.ticket_id"
                " AND x.type = ?) AND d.id > COALESCE((SELECT MAX(r.id) FROM events r"
                " WHERE r.ticket_id = d.ticket_id AND r.type = ?), 0) AND "
            )
            args = (LANDED_CHECKED, LANDED_CHECKED, REBUILD)
            watched = db.execute(
                latest + "json_extract(d.data_json, '$.recheck') = 1 ORDER BY d.ticket_id", args
            ).fetchall()
            old = db.execute(
                latest + "json_extract(d.data_json, '$.v') IS NULL"
                " AND json_extract(d.data_json, '$.landed') IS NULL ORDER BY d.ticket_id LIMIT ?",
                (*args, REPAIR_LOOKAHEAD),
            ).fetchall()
        work: list[tuple[str, int | None, str]] = [(str(t), None, "new") for (t,) in pending]
        work += [(str(t), int(e), "recheck") for t, e in watched]
        work += [(str(t), int(e), "repair") for t, e in old]
        repaired = 0
        for tid, prev, mode in work:
            if mode == "repair" and repaired >= REPAIRS_PER_PASS:
                break
            try:
                if mode == "recheck":
                    self._recheck(tid, prev or 0)
                elif self._blocked(tid, mode=mode, prev=prev) and mode == "repair":
                    repaired += 1
            except (CodeStoreError, PublisherError, TrackerError, TrackerUnavailable) as exc:
                self.failed.append(f"ticket {tid}: {redact(str(exc))}")

    def _settle(
        self, tid: str, run: int, data: Mapping[str, object], prev: int | None = None
    ) -> None:
        """Record that the rebuild ``run`` of ticket ``tid`` is checked. ``prev``: the
        ``landing.landed_checked`` event this one follows (a recheck or a repair)."""
        key = f"{LANDED_CHECKED}:{tid}:{run}" + ("" if prev is None else f":after:{prev}")
        self.deps.store.append_event(
            LANDED_CHECKED,
            dedup_key=key,
            ticket_id=int(tid),
            data={"run": run, "v": VERSION, **data},
        )

    def _last_run(
        self, tid: str, events: list[Event], start: int
    ) -> tuple[int, Event | None, bool]:
        """The last run that continues the rebuild run ``start``, its ``job.finished`` (None:
        not finished yet) and whether to wait for it.

        A run continues the rebuild only when torca requeued it by itself: the report of run
        ``n`` decided ``requeue`` and claimed run ``n + 1`` with the claim id
        :func:`~torca.core.report.requeue_claim_id` of run ``n``. A claim made by intake (after
        a person's ``torca ticket requeue``) has another id and ends the chain.

        The ticket's own ``claim`` marker is read first: it is written with the claim. The
        ``item.claimed`` event follows only after the job was submitted, and never when that
        failed and the orphan repair submitted the job.
        """
        inst, tracker = self.deps.installation_id(), self.deps.tracker.name
        finished = {e.job_key: e for e in events if e.type == FINISHED_EVENT}
        claimed = {e.job_key: e for e in events if e.type == EVENT_CLAIMED}
        markers = {
            e.data.get("claim_id")
            for e in self.deps.store.ticket_events(int(tid))
            if e.kind == "claim"
        }
        run = start
        while True:
            key = job_key(inst, tracker, tid, run)
            done = finished.get(key)
            if done is None:
                return run, None, True
            if not done.data.get("requeue"):
                return run, done, False
            if requeue_claim_id(key) in markers:
                run += 1
                continue
            nxt = claimed.get(job_key(inst, tracker, tid, run + 1))
            if nxt is None:
                return run, done, True  # torca's next run is not claimed yet
            if nxt.data.get("claim_id") != requeue_claim_id(key):
                return run, done, False  # claimed for another reason: not this rebuild's
            run += 1

    def _branches(
        self, tid: str, events: list[Event], rebuild: Event, start: int
    ) -> list[tuple[str, str | None]]:
        """The result branches of the runs before the rebuild, newest first, each with its pull
        request: the rebuilt one first, then those of the earlier runs' reports."""
        found: dict[str, str | None] = {}

        def add(branch: object, pr_url: object) -> None:
            if not branch:
                return
            name = str(branch)
            if found.get(name) is None:
                found[name] = str(pr_url) if pr_url else None

        prev = rebuild.data.get("previous_attempt") or {}
        if isinstance(prev, Mapping):
            add(prev.get("branch"), rebuild.data.get("pr_url"))
        inst, tracker = self.deps.installation_id(), self.deps.tracker.name
        finished = {e.job_key: e for e in events if e.type == FINISHED_EVENT}
        for run in range(start - 1, 0, -1):
            done = finished.get(job_key(inst, tracker, tid, run))
            if done is not None:
                add(done.data.get("branch"), done.data.get("pr_url"))
        for event in reversed(events):  # older rebuilds name their old branches too
            if event.type == REBUILD and int(event.data.get("run", 0) or 0) <= start:
                older = event.data.get("previous_attempt") or {}
                if isinstance(older, Mapping):
                    add(older.get("branch"), event.data.get("pr_url"))
        return list(found.items())

    def _watch(self, project: str, repo: RepoRef | None) -> tuple[bool, OpenPulls | None]:
        """The pass's open-pull snapshot of the project's forge: ``(False, None)`` when the
        project has none (no pull request can be watched), ``(True, None)`` when it failed."""
        proj = self.deps.config.projects[project]
        name = proj.promote_via if self._is_repos(proj.publisher) else proj.publisher
        if name is None or self.pulls is None or not self.pulls.reads_snapshots(name):
            return False, None
        if repo is None or self._is_repos(proj.publisher):
            repo = RepoRef(url=proj.repo, base_branch=shown_base(proj))
        return True, self.pulls.snapshot(name, repo)

    def _recheck(self, tid: str, prev: int) -> None:
        """A rebuild settled without proof: check again once a watched pull request closed."""
        event = next((e for e in self.deps.store.list_events(int(tid)) if e.id == prev), None)
        if event is None:
            return
        project = str(event.data.get("project") or "")
        listed = event.data.get("watch")
        watch = [str(u) for u in listed] if isinstance(listed, list) else []
        if project not in self.deps.config.projects or not watch:
            self._settle(tid, int(event.data.get("run", -1)), {"skipped": "nothing to watch"}, prev)
            return
        url = event.data.get("repo")
        proj = self.deps.config.projects[project]
        repo = RepoRef(url=str(url), base_branch=shown_base(proj)) if url else None
        has, snapshot = self._watch(project, repo)
        if not has:
            self._settle(tid, int(event.data.get("run", -1)), {"skipped": "nothing to watch"}, prev)
            return
        if snapshot is None or all(snapshot.with_url(u) is not None for u in watch):
            return  # all still open (or not read this pass): no call, no event
        self._blocked(tid, mode="recheck", prev=prev, watch=watch)

    def _duplicate(
        self,
        tid: str,
        rebuild: Event,
        start: int,
        run: int,
        finished: Event,
        prev: int | None,
        last: Mapping[str, object],
    ) -> bool:
        """A rebuild ended with ``success`` and opened a new pull request: if the old one (named
        by ``landing.rebuild``) is merged, the work has landed and the new one is a duplicate.
        Proof: the old pull request is merged into the base, nothing else. Same return as
        :meth:`_blocked`. An old one still open is watched in the open-pull snapshot
        (``recheck``)."""
        old, new = rebuild.data.get("pr_url"), finished.data.get("pr_url")
        new_branch = finished.data.get("branch")
        if not (isinstance(old, str) and isinstance(new, str) and new_branch) or old == new:
            self._settle(tid, start, {"skipped": "no old pull request to compare", **last}, prev)
            return True
        ref = ItemRef(tracker=self.deps.tracker.name, id=tid)
        item = self.deps.tracker.get(ref)
        if item is not None and item.state is ItemState.RUNNING and item.runs == run:
            return False  # the outcome is recorded, the state change not yet
        if (
            item is None
            or item.state is not ItemState.IN_REVIEW
            or item.runs != run
            or item.extra.get("pr_url") != new
        ):
            self._settle(tid, start, {"skipped": "the ticket moved on", **last}, prev)
            return True
        project = project_for(item, self.deps.config)
        if project is None or not self.checkable(project):
            self._settle(tid, start, {"skipped": "no base to check", **last}, prev)
            return True
        repo = self.repo(item, project)
        state = self.project(project, repo) if repo is not None else None
        if self.is_broken(project, repo):
            return False  # the base could not be read this pass: asked again next pass
        if state is None or state.head is None:
            self._settle(tid, start, {"skipped": "no base to check", **last}, prev)
            return True
        has, snapshot = self._watch(project, repo)
        if not has:
            self._settle(tid, start, {"skipped": "nothing to watch", **last}, prev)
            return True
        if snapshot is None:
            return False  # the open pull requests could not be read: asked again next pass
        if snapshot.with_url(old) is not None:  # still open: a merge later is seen in the snapshot
            self._settle(
                tid,
                start,
                {
                    "branch": str(new_branch),
                    "recheck": True,
                    "watch": [old],
                    "project": project,
                    "repo": repo.url if repo is not None else None,
                    **last,
                },
                prev,
            )
            return True
        reader = self._merge_reader(project, repo)
        if reader is None:
            self._settle(tid, start, {"skipped": "the forge cannot tell a merge", **last}, prev)
            return True
        forge, forge_repo = reader
        base = (
            repo.base_branch
            if repo is not None and not self._is_repos(self.deps.config.projects[project].publisher)
            else shown_base(self.deps.config.projects[project])
        )
        try:
            merged = forge.merged_pull(forge_repo, old)
        except PublisherUnavailable:
            raise  # asked again next pass
        except PublisherError as error:  # refused for good: not asked at every pass
            _log.warning("landing: ticket %s: cannot read %s: %s", ref, old, redact(str(error)))
            reason = {"skipped": "the old pull request could not be read", **last}
            self._settle(tid, start, reason, prev)
            return True
        if merged is None or merged.base != base:  # closed without a merge: nothing changes
            self._settle(
                tid, start, {"skipped": "the old pull request was not merged", **last}, prev
            )
            return True
        touched = True  # a forge that cannot tell is treated as touched
        if isinstance(forge, PullTouchReader):
            pushed = str(finished.data.get("commit") or "")
            try:
                touched = forge.pull_touched(forge_repo, new, pushed)
            except PublisherUnavailable:
                raise
            except PublisherError as error:
                _log.warning("landing: ticket %s: cannot read %s: %s", ref, new, redact(str(error)))
                reason = {"skipped": "the new pull request could not be read", **last}
                self._settle(tid, start, reason, prev)
                return True
        if touched:
            self.deps.tracker.comment(
                ref,
                f"The old pull request {old} was merged into `{base}`, so the rebuild's pull "
                f"request {new} may duplicate it. {new} has a review, or a commit that torca "
                "did not push, so torca leaves it open. Check both, then merge or close it.",
                f"{LANDED_CHECKED}:duplicate:{new}",
            )
            self._settle(
                tid, start, {"branch": str(new_branch), "duplicate": "touched", **last}, prev
            )
            return True
        how = f"pull request {old} was merged into {base} ({merged.sha[:12]})"
        self._record_landed(item, project, str(new_branch), state, Landed.yes(old, how), new)
        self._settle(tid, start, {"branch": str(new_branch), "landed": old, **last}, prev)
        return True

    def _blocked(
        self,
        tid: str,
        *,
        mode: str = "new",
        prev: int | None = None,
        watch: list[str] | None = None,
    ) -> bool:
        """Check the rebuild of ticket ``tid``. ``True``: it was settled (an event was written);
        ``False``: it was put off, nothing was written and it is asked again next pass."""
        events = self.deps.store.list_events(int(tid))
        rebuild = next((e for e in reversed(events) if e.type == REBUILD), None)
        if rebuild is None:
            return False
        start = int(rebuild.data.get("run", -1))
        run, finished, wait = self._last_run(tid, events, start)
        tracker = self.deps.tracker.name
        ref = ItemRef(tracker=tracker, id=tid)
        last = {"last_run": run} if run != start else {}
        if finished is None:
            return False  # the rebuild has not finished yet
        if wait:  # torca requeued the run; its next run is not claimed yet
            item = self.deps.tracker.get(ref)
            if item is not None and item.state is ItemState.RETRY and item.runs == run:
                return False
            key = job_key(self.deps.installation_id(), tracker, tid, run)
            if item is not None and item.extra.get("claim_id") == requeue_claim_id(key):
                return False  # claimed since the events were read: the next pass follows it
            self._settle(tid, start, {"skipped": "the ticket moved on", **last}, prev)
            return True
        if finished.data.get("outcome") == "success":
            return self._duplicate(tid, rebuild, start, run, finished, prev, last)
        if finished.data.get("outcome") != "no_changes":
            reason = {"skipped": "the rebuild did not end with no_changes", **last}
            self._settle(tid, start, reason, prev)
            return True
        item = self.deps.tracker.get(ref)
        if item is not None and item.state is ItemState.RUNNING and item.runs == run:
            return False  # the outcome is recorded, the state change not yet
        if item is None or item.state is not ItemState.BLOCKED or item.runs != run:
            self._settle(tid, start, {"skipped": "the ticket moved on", **last}, prev)
            return True
        branches = self._branches(tid, events, rebuild, start)
        project = project_for(item, self.deps.config)
        if not branches or project is None:
            self._settle(tid, start, {"skipped": "no old result to check", **last}, prev)
            return True
        newest = branches[0][0]
        pr_url = rebuild.data.get("pr_url")
        for branch, _ in branches:
            done = self._landed_event(tid, branch)
            if done is not None:  # recorded, but the ticket is still blocked
                self._finish(item, project, branch, done.data, pr_url)
                self._settle(
                    tid, start, {"branch": branch, "landed": done.data.get("ref"), **last}, prev
                )
                return True
        state, repo = None, None
        if self.checkable(project):
            repo = self.repo(item, project)
            state = self.project(project, repo) if repo is not None else None
            if self.is_broken(project, repo):
                return False  # the base could not be read this pass: asked again next pass
        has, snapshot = self._watch(project, repo)
        if has and snapshot is None:
            return False  # the open pull requests could not be read: asked again next pass
        if state is not None and state.head is not None:
            for branch, branch_pr in branches:
                proof = self._prove(item, project, state, branch, branch_pr)
                if proof is not None:
                    self._record_landed(item, project, branch, state, proof, pr_url)
                    self._settle(tid, start, {"branch": branch, "landed": proof.ref, **last}, prev)
                    return True
        if mode != "recheck":
            self.deps.tracker.comment(
                ItemRef(tracker=item.ref.tracker, id=tid),
                f"Run r{item.runs} found nothing to change, so the work of `{newest}` may already "
                "be in the base branch; torca could not prove it. Check the base, then close the "
                f"ticket or `torca ticket requeue {tid}`.",
                f"{LANDED_CHECKED}:{newest}",
            )
        urls = [u for _, u in branches if u]
        if isinstance(pr_url, str) and pr_url and pr_url not in urls:
            urls.insert(0, pr_url)
        if watch is not None:
            urls = [u for u in urls if u in watch]
        still_open = [u for u in urls if snapshot is not None and snapshot.with_url(u)]
        data: dict[str, object] = {
            "branch": newest,
            "base": state.head if state else None,
            "checked": [b for b, _ in branches],
            **last,
        }
        if still_open:  # a merge later can still prove it: watched in the open-pull snapshot
            data.update(
                recheck=True,
                watch=still_open,
                project=project,
                repo=repo.url if repo is not None else None,
            )
        self._settle(tid, start, data, prev)
        return True

    # ------------------------------------------------------- a rebuild that has not started yet

    def waiting_rebuilds(self) -> None:
        """A conflict sent the ticket back to ``ready`` for a rebuild; a person may then merge
        the old pull request. Each ticket whose last run-changing event is a ``landing.rebuild``
        with a ``pr_url``, not settled by ``landing.ready_checked``, is read once per pass:

        - the rebuild run was claimed, or a person changed the ticket since the rebuild's own
          requeue (requeued, cancelled, held): settled, left alone;
        - the old pull request is still in the pass's open-pull snapshot, or the snapshot failed:
          no forge call, asked again next pass;
        - it left the snapshot: proven in the base, the ticket is done as a blocked one
          (``landing.landed``, comment, ``ready → done``) unless intake claimed it meanwhile;
          not proven (closed without a merge): settled, the rebuild goes on.
        """
        with self.deps.store.read() as db:
            rows = db.execute(
                "SELECT r.ticket_id, r.id FROM events r WHERE r.type = ? AND r.ticket_id IS NOT"
                " NULL AND json_extract(r.data_json, '$.pr_url') IS NOT NULL"
                " AND r.id = (SELECT MAX(x.id) FROM events x WHERE x.ticket_id = r.ticket_id"
                " AND x.type IN (?, ?, ?, ?, ?)) AND NOT EXISTS (SELECT 1 FROM events d"
                " WHERE d.ticket_id = r.ticket_id AND d.type = ?"
                " AND json_extract(d.data_json, '$.run') = json_extract(r.data_json, '$.run'))"
                " ORDER BY r.ticket_id",
                (REBUILD, *_RUN_EVENTS, READY_CHECKED),
            ).fetchall()
        for tid, event_id in rows:
            try:
                self._waiting(str(tid), int(event_id))
            except (CodeStoreError, PublisherError, TrackerError, TrackerUnavailable) as exc:
                self.failed.append(f"ticket {tid}: {redact(str(exc))}")

    def _ready_settle(self, tid: str, run: int, data: Mapping[str, object]) -> None:
        self.deps.store.append_event(
            READY_CHECKED,
            dedup_key=f"{READY_CHECKED}:{tid}:{run}",
            ticket_id=int(tid),
            data={"run": run, **data},
        )

    def _requeued_since(self, tid: str, run: int) -> bool | None:
        """Whether the ticket's history changed after the rebuild's own requeue to ``ready``
        (``None``: that requeue is not in it)."""
        note = f"landing: rebuild as run r{run}"
        history = self.deps.store.ticket_events(int(tid))
        at = next(
            (
                i
                for i in range(len(history) - 1, -1, -1)
                if history[i].kind == "state"
                and history[i].body == note
                and history[i].data.get("to") == ItemState.READY.value
            ),
            None,
        )
        if at is None:
            return None
        return any(e.kind in _PERSON_KINDS for e in history[at + 1 :])

    def _waiting(self, tid: str, event_id: int) -> None:
        if not isinstance(self.deps.tracker, LandedFinisher):
            return  # the change to done could not be refused for a claimed ticket
        rebuild = next((e for e in self.deps.store.list_events(int(tid)) if e.id == event_id), None)
        if rebuild is None:
            return
        run, pr_url = int(rebuild.data.get("run", -1)), str(rebuild.data.get("pr_url"))
        prev = rebuild.data.get("previous_attempt") or {}
        branch = str(prev.get("branch") or "") if isinstance(prev, Mapping) else ""
        item = self.deps.tracker.get(ItemRef(tracker=self.deps.tracker.name, id=tid))
        if item is None:
            return
        if item.runs >= run:
            self._ready_settle(tid, run, {"skipped": "the rebuild run was claimed"})
            return
        if item.state is not ItemState.READY or item.extra.get("claim_id") is not None:
            return  # not requeued yet (landing_act repairs it), or cancelled or held for now
        changed = self._requeued_since(tid, run)
        if changed is None or changed:
            self._ready_settle(tid, run, {"skipped": "the ticket moved on"})
            return
        project = project_for(item, self.deps.config)
        if not branch or project is None:
            self._ready_settle(tid, run, {"skipped": "no old result to check"})
            return
        landed = self._landed_event(tid, branch)
        if landed is not None:  # recorded, but the ticket did not become done
            if self._finish(item, project, branch, landed.data, pr_url, exact=True):
                self._ready_settle(tid, run, {"branch": branch, "landed": landed.data.get("ref")})
            return
        if not self.checkable(project):
            self._ready_settle(tid, run, {"skipped": "the result cannot be checked"})
            return
        repo = self.repo(item, project)
        if repo is None:
            return
        has, snapshot = self._watch(project, repo)
        if not has:
            self._ready_settle(tid, run, {"skipped": "no open-pull snapshot to watch"})
            return
        if snapshot is None:
            return  # not read this pass: no call
        events = self.deps.store.list_events(int(tid))
        older = self._older_merged(
            item,
            project,
            repo,
            events,
            self._origin(tid, events, run - 1),
            run - 1,
            exclude={pr_url},
            skip_settled=True,
        )
        if older is None and snapshot.with_url(pr_url) is not None:
            return  # still open: no call
        state = self.project(project, repo)
        if self.is_broken(project, repo):
            return  # the base could not be read this pass: asked again next pass
        if state is None or state.head is None:
            self._ready_settle(tid, run, {"skipped": "the base cannot be read"})
            return
        if older is not None:  # an earlier pull request was merged: the rebuild never starts
            self._ready_landed(item, project, branch, state, pr_url, *older)
            return
        proof = self._prove(item, project, state, branch, pr_url)
        if proof is None:  # closed without a merge (or not provable): the rebuild goes on
            self._ready_settle(tid, run, {"branch": branch, "base": state.head, "landed": None})
            return
        self._ready_landed(item, project, branch, state, pr_url, proof)

    def _ready_landed(
        self,
        item: WorkItem,
        project: str,
        branch: str,
        state: _Project,
        pr_url: str,
        proof: Landed,
        older: _Older | None = None,
    ) -> None:
        tid = item.ref.id
        run = item.runs + 1
        data: dict[str, object] = {
            "branch": branch,
            "base": state.head,
            "ref": proof.ref,
            "how": proof.detail,
            "pr_url": pr_url,
        }
        if older is not None:
            data["older"] = {"run": older.run, "branch": older.branch, "pr_url": older.pr_url}
        # The event comes first: a crash before the state change is repaired by the next pass.
        self.deps.store.append_event(
            LANDED, dedup_key=f"{LANDED}:{tid}:{branch}", ticket_id=int(tid), data=data
        )
        if self._finish(item, project, branch, data, pr_url, exact=True):
            self._ready_settle(tid, run, {"branch": branch, "landed": proof.ref})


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
    detect.waiting_rebuilds()
    if detect.failed:
        raise RuntimeError("; ".join(detect.failed))
