"""Reconcile step ``merger``: merge the ready pull requests of the projects that turn it on
(``docs/merger.md``; decisions in :mod:`torca.core.merger`, rows in :mod:`torca.merger_store`).

For each project with ``[projects.<p>.merger] enabled = true``, each pass:

1. **Looks once**: the repository's open pull requests come from the pass's shared snapshot
   (:mod:`torca.core.pull_snapshots`), the same one reconcile and ``landing_detect`` read. No
   snapshot (a failed read): nothing is decided for the project in this pass.
2. **Updates the lane** (the base head; ``green`` becomes ``untested`` when it moves) and the
   **entries**: one per pull request into the base, with the first reason it waits
   (:func:`~torca.core.merger.judge`). A pull request that left the open list is read once and
   recorded as merged (by a person) or closed. One aimed at a branch of ``retarget_from`` is
   retargeted once.
3. **Merges** the ready entries, oldest first, at most ``batch_size`` per pass and one round per
   ``interval``. Each merge writes ``merging`` first, calls the forge with the head commit that
   was checked, then writes the answer. A crash in between leaves ``merging``; the next pass asks
   the forge again with the same guard, so a pull request is never merged twice.
4. **Deletes** each merged head branch once (only under ``branch_prefix``); a branch the forge
   keeps is recorded once and not tried again.

A conflict is handed to the landing actions with their own ``landing.conflict`` event; a draft
whose verify failed, with ``on_draft = "rebuild"``, after one pass as a draft, gets a rebuild
through them (``landing.rebuild_wanted``). A paused lane (a column of its row) merges, retargets
and asks for nothing; a held entry is left alone.

``dry_run``: the rows and events say what would be merged (``merger.ready`` with ``dry_run``);
nothing that writes to the forge is called, and nothing is handed to the landing actions.

The merger sets no ticket ``done``, but for a fix ticket that changed nothing when the base passes
again (:mod:`torca.core.merger_causes`); reconcile does, from the pull request state.
"""

from __future__ import annotations

import contextlib
import fcntl
import logging
import os
import sqlite3
import weakref
from collections.abc import Callable, Collection, Iterable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Protocol, runtime_checkable

from torca import merger_store
from torca.codestore import CodeStoreError
from torca.codestore_batch import commit_emails
from torca.config.resolve import resolve_git
from torca.config.schema import MergerConfig, ProjectConfig
from torca.contracts.jobspec import RepoRef
from torca.core import merger_causes, merger_runs
from torca.core.merger import (
    RED_STATES,
    Judged,
    PathsCheck,
    Reason,
    TicketView,
    find_proof,
    held_detail,
    held_files,
    judge,
    merge_message,
    merge_order,
    round_open,
    untested,
)
from torca.core.merger_runs import TESTS
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps.landing_act import REBUILD_WANTED
from torca.core.steps.landing_detect import CONFLICT
from torca.forges import (
    GuardedMerge,
    MergerForge,
    PullCommitsReader,
    PullFilesReader,
    in_prefix,
    merge_refusal,
    outside_text,
)
from torca.host.workspace import email_allowed
from torca.merger_model import (
    CauseState,
    EntryKind,
    EntryState,
    LaneState,
    MergerEventType,
    RunKind,
    RunState,
    dedup_key,
    normalize_branch,
)
from torca.merger_store import (
    BY_PERSON,
    Cause,
    Entry,
    EventValue,
    Lane,
    MergerEvent,
    MergerStoreError,
    PassHealth,
    PullFiles,
    Run,
    Saved,
)
from torca.model import ItemState
from torca.plugins import (
    Notification,
    OpenPull,
    OpenPulls,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PullRequestState,
)
from torca.prefect_io import PrefectError, key_tag
from torca.redact import redact
from torca.store import Store, StoreError

__all__ = ["MergerError", "step"]

_log = logging.getLogger(__name__)

_W = MergerEventType
_E = EntryState
_R = RunState
_LEFT_STATES = frozenset({_E.WAITING, _E.READY, _E.CONFLICT, _E.HELD})
"""Entries whose pull request is read once when it leaves the open list."""
_UNDER_WAY = _LEFT_STATES | {_E.MERGING, _E.MERGED}
"""Entries for which the base head matters: not decided, or merged and not tested."""
_DONE_STATES = frozenset({_E.MERGED, _E.LANDED, _E.CULPRIT, _E.REVERTED, _E.CLOSED})
REFUSED = "merge refused: "
"""Start of the reason of a merge the forge refused for a cause that may pass (a branch rule)."""
REFUSED_RETRY = timedelta(minutes=15)
"""How long such a pull request of the same head waits before the forge is asked again."""
_OURS = frozenset({EntryKind.WORK, EntryKind.FIX})
"""Entries of torca tickets: their head branches are torca's."""
_SAME = ("state", "reason", "detail", "kind", "ticket_id", "proof", "head_sha")
FILES_RETRY = timedelta(minutes=15)
"""How long a file list the forge could not give is not asked again for the same head."""
COMMITS_RETRY = timedelta(minutes=15)
"""How long commit e-mails the forge could not give are not asked again for the same head."""
_COMMITS_KEPT = 1000
"""Most commit reads kept per store; more and all are forgotten (each costs 1 point again)."""


@dataclass(frozen=True)
class _CommitsRead:
    """One read of a pull request's commit e-mails, for one head (memory only: e-mails are
    never written to the store, an event, a log line or a reason)."""

    head_sha: str
    base: str
    emails: tuple[str, ...] | None
    read_at: datetime


_COMMITS: weakref.WeakKeyDictionary[Store, dict[tuple[str, int], _CommitsRead]] = (
    weakref.WeakKeyDictionary()
)
"""Per store (one per state directory): (project, pull request number) -> its last read."""

_FOR_A_PERSON = frozenset({Reason.HELD_PATHS, Reason.FILES_UNKNOWN})
"""Reasons a person lifts with ``torca merger release`` (``hold_paths``)."""


@runtime_checkable
class _Forge(MergerForge, Protocol):
    """A merger forge with the pull request read every forge has."""

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState: ...


@runtime_checkable
class _BaseHead(Protocol):
    """The optional read of one branch's commit (:class:`~torca.plugins.MergeChecker` has it)."""

    def base_head(self, repo: RepoRef, base: str) -> str: ...


NO_END_AFTER = timedelta(hours=1)
"""A test job may take this much longer than its timeout (waiting for a worker, the clone) before
a person is told."""


class MergerError(Exception):
    """One or more lanes could not be handled in this pass (the others were)."""


STUCK_AFTER = timedelta(minutes=10)
"""How long passes of a project fail without a good one before ``merger_stuck`` tells a person
(``docs/merger.md``, MERGER-STUCK)."""
PERIOD_GAP = 2 * STUCK_AFTER
"""With no pass for this long (the merger was off, or the Bridge) a failure period is over."""
_PASS_FAILURES = (
    MergerError,
    MergerStoreError,
    PrefectError,
    PublisherError,
    StoreError,
    sqlite3.Error,
)
"""What ends the pass of one project; the others still run."""


LOCK_NAME = "merger.lock"
"""File beside the store that a running merger pass holds an exclusive ``flock`` on."""
BUSY = "another merger pass is running"


@contextlib.contextmanager
def _pass_lock(store: Store) -> Iterator[None]:
    """One merger pass at a time on a store: the reconcile pass and ``torca merger pass`` are two
    processes, and a pass takes an entry in ``merging`` for one a crash left. Never waits: raises
    :class:`MergerError` (:data:`BUSY`). The OS frees the lock when the process dies."""
    handle = os.open(store.path.parent / LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise MergerError(BUSY) from None
        yield
    finally:
        os.close(handle)


def _same(a: Entry, b: Entry) -> bool:
    return all(getattr(a, f) == getattr(b, f) for f in _SAME)


@dataclass
class _Round:
    """What one lane did in this pass."""

    merged: int = 0
    stopped: bool = False


class _Lane:
    def __init__(self, ctx: StepContext, pulls: PassPulls, project: str) -> None:
        config = ctx.deps.config
        self.ctx = ctx
        self.pulls = pulls
        self.store: Store = ctx.deps.store
        self.now = ctx.now
        self.name = project
        self.proj: ProjectConfig = config.projects[project]
        self.settings: MergerConfig = config.merger_of(project)
        self.base = self.proj.base_branch
        self.repo = RepoRef(url=self.proj.repo, base_branch=self.base)
        self.never = tuple(self.settings.never_merge_into)
        self.dry = self.settings.dry_run
        self.publisher_name = config.merger_publisher(self.proj)
        git = resolve_git(project, config)
        guarded = self.proj.git.allowed_emails is not None
        guarded = guarded or config.defaults.git.allowed_emails is not None
        self.git = git if guarded else None
        self.hold_paths = tuple(self.settings.hold_paths)
        self.round = _Round()

    # ------------------------------------------------------------------------------- writes

    def _save(
        self,
        entry: Entry,
        what: MergerEventType,
        disc: str,
        **data: EventValue,
    ) -> Entry | None:
        """Write ``entry`` with its event; None when someone changed it meanwhile (a hold)."""
        event = MergerEvent(what, disc, data)
        try:
            return merger_store.save_entry(self.store, entry, event, self.never).row
        except merger_store.StaleRowError as exc:
            _log.info("merger %s: #%d: %s", self.name, entry.pr_number, exc)
            return None

    def _change(
        self,
        old: Entry,
        new: Entry,
        what: MergerEventType,
        **data: EventValue,
    ) -> Entry | None:
        """Write ``new`` over ``old``: one change, keyed by the version it was made from."""
        return self._save(new, what, f"{old.event_id}:{new.state.value}", **data)

    # --------------------------------------------------------------------------------- lane

    def _head(self, forge: _Forge, snapshot: OpenPulls, rows: Iterable[Entry]) -> str | None:
        """The base head. A snapshot names it only while a pull request into the base is open, so
        after the last one left (a person merged it) it is read, or its merge would count as
        tested by a run of an older head. Nothing under way: not read, and None."""
        head = snapshot.base_heads.get(self.base)
        if head is not None or not isinstance(forge, _BaseHead):
            return head
        done = (Reason.LEFT, Reason.NOT_IN_BASE)
        if not any(e.state in _UNDER_WAY and e.reason not in done for e in rows):
            return None
        return forge.base_head(self.repo, self.base) or None

    def _lane(self, forge: _Forge, head: str | None) -> Lane:
        lane = merger_store.get_lane(self.store, self.name)
        if lane is None:
            lane = Lane(
                project=self.name,
                state=LaneState.UNTESTED,
                head_sha=head,
                head_seen_at=self.now if head else None,
            )
            event = MergerEvent(_W.SEEN, "lane", subject="lane")
            return merger_store.save_lane(self.store, lane, event).row
        if head and head != lane.head_sha:
            head = self._confirmed(forge, lane.head_sha, head)
        return self._head_moved(lane, head)

    def _confirmed(self, forge: _Forge, old: str | None, head: str | None) -> str | None:
        """The base head after it moved outside the merger. When ``head`` does not contain the old
        one, either the snapshot is older than the merger's last merge (then the branch itself
        says so, and its commit is returned), or a push took commits away: each merge the new
        head lacks is marked, and no run can land it."""
        merged = [
            e for e in merger_store.entries(self.store, self.name, [_E.MERGED]) if not e.reason
        ]
        if not merged or not old or not head or forge.contains(self.repo, head, old):
            return head
        if isinstance(forge, _BaseHead):
            fresh = forge.base_head(self.repo, self.base)
            if fresh != head and (fresh == old or forge.contains(self.repo, fresh, old)):
                return fresh
            head = fresh
        missing = []
        for entry in merged:
            if entry.merge_sha and forge.contains(self.repo, head, entry.merge_sha):
                continue
            gone = replace(entry, reason=Reason.NOT_IN_BASE)
            self._save(gone, _W.HEAD, f"{entry.event_id}:not-in-base", sha=head)
            missing.append(entry.pr_number)
        if missing:
            self._not_in_base(head, missing)
        return head

    def _not_in_base(self, head: str, numbers: list[int]) -> None:
        listed = ", ".join(f"#{n}" for n in numbers[:20]) + (" …" if len(numbers) > 20 else "")
        self.ctx.notice(
            Notification(
                kind="merger_needs_you",
                severity="warning",
                title=f"merger: merged work is not in the base of {self.name} any more",
                body_md=(
                    f"`{redact(self.base)}` went back to {head[:12]} (a push took commits away). "
                    f"These merged pull requests are not in it: {listed}. Merge them again if "
                    "their work is still wanted."
                ),
                dedup_key=f"merger_needs_you:{self.name}:{head}:not_in_base:{numbers[0]}",
                facts={"project": self.name, "sha": head, "missing": str(len(numbers))},
            )
        )

    def _moved(self, lane: Lane, head: str) -> tuple[Lane, MergerEvent]:
        """``lane`` with the base head ``head``: a tested lane becomes ``untested``."""
        state = lane.state
        if state in (
            LaneState.GREEN,
            LaneState.TESTING,
            LaneState.RED,
            LaneState.FIXING,
            LaneState.NEEDS_YOU,
        ):
            state = LaneState.UNTESTED
        moved = replace(lane, state=state, head_sha=head, head_seen_at=self.now)
        # Keyed by the version it was made from: a head may come back (a push that takes
        # commits away), and that is a new change.
        return moved, MergerEvent(_W.HEAD, f"{lane.event_id}:{head}", {"sha": head}, subject="lane")

    def _head_moved(self, lane: Lane, head: str | None) -> Lane:
        """The base head is ``head`` now."""
        if not head or head == lane.head_sha:
            return lane
        try:
            return merger_store.save_lane(self.store, *self._moved(lane, head)).row
        except merger_store.StaleRowError:
            return merger_store.get_lane(self.store, self.name) or lane

    # ------------------------------------------------------------------------------ tickets

    def _tickets(self, causes: list[Cause]) -> dict[str, tuple[int, bool]]:
        """The ``in_review`` tickets of the project by branch, and whether each is a fix: the
        current fix ticket of a cause being repaired. The ticket of a closed cause or of an
        earlier attempt, still running, is ordinary work."""
        fixes = {c.fix_ticket_id for c in causes if c.state is CauseState.FIXING}
        return {
            t.branch: (t.id, t.id in fixes)
            for t in self.store.list_tickets([ItemState.IN_REVIEW])
            if t.project == self.name and t.branch
        }

    def _ticket(self, tickets: dict[str, tuple[int, bool]], pull: OpenPull) -> TicketView | None:
        found = tickets.get(pull.head)
        if found is None:
            return None
        tid, fix = found
        finished = [
            (e.job_key, e.ts, e.data)
            for e in self.store.list_events(tid)
            if e.type == FINISHED_EVENT
        ]
        commands = list(self.proj.verify.commands)
        return TicketView(tid, find_proof(finished, pull.head, pull.head_sha, commands), fix)

    def _authors_ok(self, forge: _Forge, pull: OpenPull, base_sha: str | None) -> bool | None:
        """The identity guard: every commit of the head that the base lacks is by an allowed
        e-mail (author and committer). From the torca repos entry when there is one; else from
        the forge (:class:`~torca.forges.PullCommitsReader`). None: it cannot be told."""
        git = self.git
        if git is None:
            return True
        code_store = self.ctx.deps.code_store
        if code_store is not None and code_store.exists(self.name):
            if not base_sha:
                return None
            try:
                found = commit_emails(code_store.entry_path(self.name), pull.head_sha, base_sha)
            except CodeStoreError:
                return None
            return all(email_allowed(a, git) and email_allowed(c, git) for _s, a, c in found)
        if not isinstance(forge, PullCommitsReader):
            return None
        emails = self._commit_emails(forge, pull)
        if emails is None:
            return None
        return all(email_allowed(e, git) for e in emails)

    def _commit_emails(self, forge: PullCommitsReader, pull: OpenPull) -> tuple[str, ...] | None:
        """The commit e-mails of the head of ``pull``: kept from an earlier read of this head (one
        that could not give them is asked again after :data:`COMMITS_RETRY`), else one read.
        None: not known in this pass. Only the number of the pull request is logged."""
        if not pull.head_sha:
            return None
        kept_all = _COMMITS.setdefault(self.store, {})
        key = (self.name, pull.number)
        kept = kept_all.get(key)
        if (
            kept is not None
            and (kept.head_sha, kept.base) == (pull.head_sha, pull.base)
            and (kept.emails is not None or self.now - kept.read_at < COMMITS_RETRY)
        ):
            return kept.emails
        try:
            got = forge.pull_commits(self.repo, pull.url)
        except PublisherUnavailable as exc:
            _log.info("merger %s: #%d: commit authors not read: %s", self.name, pull.number, exc)
            return None
        except PublisherError as exc:
            _log.info("merger %s: #%d: commit authors not read: %s", self.name, pull.number, exc)
            emails = None
        else:
            if (got.head_sha, got.base) != (pull.head_sha, pull.base):
                return None  # the head or the base changed: the next pass judges the new one
            emails = got.emails
        if len(kept_all) >= _COMMITS_KEPT:
            kept_all.clear()
        kept_all[key] = _CommitsRead(pull.head_sha, pull.base, emails, self.now)
        return emails

    # --------------------------------------------------------------------------- hold_paths

    def _paths(self, forge: _Forge, entry: Entry, pull: OpenPull) -> PathsCheck:
        """``hold_paths``: whether the head may merge without a person. A head a person
        released is free without a read; else the changed files are read once per head."""
        if entry.paths_released_sha and entry.paths_released_sha == pull.head_sha:
            return PathsCheck()
        if not isinstance(forge, PullFilesReader):
            return PathsCheck(Reason.FILES_UNKNOWN, "this publisher cannot list them", ask=True)
        files = self._files(forge, pull)
        if files is None or files.paths is None:
            return PathsCheck(Reason.FILES_UNKNOWN, "the forge did not list them")
        held = held_files(files.paths, self.hold_paths)
        if held:
            return PathsCheck(Reason.HELD_PATHS, held_detail(held), ask=True)
        if not files.complete:
            listed = len(files.paths)
            only = f"the forge listed only {listed} of them"
            return PathsCheck(Reason.FILES_UNKNOWN, only, ask=True)
        return PathsCheck()

    def _files(self, forge: PullFilesReader, pull: OpenPull) -> PullFiles | None:
        """The changed files of the head of ``pull``: from the store when they were read for this
        head (a failed read is asked again after :data:`FILES_RETRY`), else one read, stored.
        None: not known in this pass (a rate limit, a head that moved)."""
        kept = merger_store.pull_files(self.store, self.name, pull.number)
        if (
            kept is not None
            and (kept.head_sha, kept.base) == (pull.head_sha, pull.base)
            and (kept.paths is not None or self.now - kept.read_at < FILES_RETRY)
        ):
            return kept
        if not pull.head_sha:
            return None
        try:
            got = forge.pull_files(self.repo, pull.url)
        except PublisherUnavailable as exc:
            _log.info("merger %s: #%d: files not read: %s", self.name, pull.number, exc)
            return None
        except PublisherError as exc:
            _log.info("merger %s: #%d: files not read: %s", self.name, pull.number, exc)
            got = None
        if got is not None and (got.head_sha, got.base) != (pull.head_sha, pull.base):
            return None  # the head or the base changed: the next pass judges the new one
        files = PullFiles(
            project=self.name,
            pr_number=pull.number,
            head_sha=pull.head_sha,
            base=pull.base,
            paths=None if got is None else tuple(got.paths),
            complete=got is not None and got.complete,
            read_at=self.now,
        )
        merger_store.save_pull_files(self.store, files)
        return files

    def _waits_for_a_person(self, entry: Entry) -> None:
        """One notice per pull request and head that waits for a person (``hold_paths``)."""
        key = f"merger:{self.name}:pr:{entry.pr_number}:needs_you:paths:{entry.head_sha}"
        data = {"project": self.name, "pr_number": entry.pr_number, "reason": entry.reason}
        if not self.store.append_event(_W.NEEDS_YOU.type, dedup_key=key, data=data):
            return
        detail = f": {redact(entry.detail)}" if entry.detail else ""
        self.ctx.notice(
            Notification(
                kind="merger_needs_you",
                severity="info",
                title=f"merger: #{entry.pr_number} of {self.name} waits for a person",
                body_md=(
                    f"Pull request {entry.pr_url} ({entry.head_sha[:12]}) {entry.reason}"
                    f"{detail}. Do what it needs before its merge, then let it go with "
                    f"`torca merger release {self.name}#{entry.pr_number} --head "
                    f"{entry.head_sha}`. A new head waits "
                    "again."
                ),
                dedup_key=f"merger_needs_you:{self.name}:{entry.pr_number}:{entry.head_sha}:paths",
                facts={"project": self.name, "pr": str(entry.pr_number), "sha": entry.head_sha},
            )
        )

    # ----------------------------------------------------------------------------- the pass

    def run(self) -> None:
        forge = self.pulls.publisher(self.publisher_name)
        if not isinstance(forge, _Forge):
            why = self.pulls.build_failure(self.publisher_name) if forge is None else None
            raise MergerError(
                f"publisher {self.publisher_name!r} cannot merge" + (f": {why}" if why else "")
            )
        snapshot = self.pulls.snapshot(self.publisher_name, self.repo)
        if snapshot is None:
            failure = self.pulls.failure(self.publisher_name, self.repo)
            why = f": {redact(str(failure)) or type(failure).__name__}" if failure else ""
            raise MergerError(f"the open pull requests were not read in this pass{why}") from (
                failure
            )
        rows = {e.pr_number: e for e in merger_store.entries(self.store, self.name)}
        head = self._head(forge, snapshot, rows.values())
        lane = self._lane(forge, head)
        base_key = normalize_branch(self.base)
        retarget = {normalize_branch(b) for b in self.settings.retarget_from} - {base_key}
        here = sorted(
            (p for p in snapshot.pulls if normalize_branch(p.base) == base_key),
            key=lambda p: p.number,
        )
        if not snapshot.mergeable_known:  # the forge answers a conflict to the merge itself
            here = [p.model_copy(update={"mergeable": "clean"}) for p in here]
        aimed = [p for p in snapshot.pulls if normalize_branch(p.base) in retarget]
        open_numbers = {p.number for p in (*here, *aimed)}
        for entry in rows.values():
            if entry.pr_number not in open_numbers:
                self._alone(entry.pr_number, partial(self._left, forge, entry))
        for pull in aimed:
            self._alone(
                pull.number, partial(self._retarget, forge, lane, rows.get(pull.number), pull)
            )
        causes = merger_store.causes(self.store, self.name, open_only=True)
        tickets = self._tickets(causes)
        # A dry run starts no test run, so what people merge meanwhile stays untested: counted, it
        # would stop at ``max_untested`` for good and no longer show what a live lane would do.
        count = 0 if self.dry else untested(rows.values())
        is_open = round_open(lane, self.settings.interval, self.now)
        base_sha = head or lane.head_sha
        # Red until a passed run closes its causes: the head after a fix is not green yet.
        red = lane.state in RED_STATES or bool(causes)
        judged: set[int] = set()
        for pull in here:
            done = self._alone(
                pull.number,
                partial(
                    self._judge,
                    *(forge, lane, rows.get(pull.number), pull, tickets, count, is_open),
                    base_sha,
                    red,
                ),
            )
            if done:
                judged.add(pull.number)
        self._merge_round(forge, lane, judged)
        self._delete_branches(forge)
        if not self.dry:
            self._tests(forge)

    def _alone(self, number: int, call: Callable[[], None]) -> bool:
        """Handle one pull request: a forge call about it that fails is logged and the others
        go on. False when it failed: this pass knows nothing new about it. A failure of the
        credential itself, or a rate limit with a known end, is not about this pull request: it
        ends the pass."""
        try:
            call()
        except PublisherAuthError:
            raise
        except PublisherUnavailable as exc:
            if exc.retry_after_s is not None:
                raise
            _log.warning("merger %s: #%d skipped in this pass: %s", self.name, number, exc)
        except PublisherError as exc:
            _log.warning(
                "merger %s: #%d skipped in this pass: %s", self.name, number, redact(str(exc))
            )
        else:
            return True
        return False

    # --------------------------------------------------------------------------- left / new

    def _new(self, pull: OpenPull, reason: str = "") -> Entry | None:
        entry = Entry(
            project=self.name,
            pr_number=pull.number,
            pr_url=pull.url,
            title=pull.title,
            author=pull.author,
            kind=EntryKind.FOREIGN,
            head_branch=pull.head,
            head_sha=pull.head_sha,
            base=pull.base,
            state=_E.WAITING,
            reason=reason,
            first_seen_at=self.now,
        )
        return self._save(entry, _W.SEEN, pull.head_sha or "seen")

    def _left(self, forge: _Forge, entry: Entry) -> None:
        """The pull request of ``entry`` is not in the open list any more: read it once."""
        if entry.state is _E.MERGING:
            self._finish(forge, entry, gone=True)
            return
        if entry.state not in _LEFT_STATES or entry.reason == Reason.LEFT:
            return
        state = forge.pr_state(self.repo, entry.head_branch)
        if state == "closed":
            self._change(entry, replace(entry, state=_E.CLOSED, reason=""), _W.CLOSED)
            return
        # Reads only, so a dry run records the same; never ``merge_at`` without ``merging``.
        found = forge.merged_pull(self.repo, entry.pr_url) if state == "merged" else None
        if found is not None and found.base != self.base:
            other = replace(entry, state=_E.CLOSED, reason="")
            self._change(entry, other, _W.CLOSED, merged_into=found.base)
        elif found is not None:
            merged = replace(
                entry, state=_E.MERGED, reason="", merge_sha=found.sha, merged_at=self.now
            )
            self._change(entry, merged, _W.MERGED, by=BY_PERSON, merge_sha=found.sha)
        else:  # still open on another base (or its merge commit is not known): not asked again
            # and never ``ready``, or the round would still ask for its merge.
            kept = entry.state if entry.state is _E.HELD else _E.WAITING
            left = replace(entry, state=kept, reason=Reason.LEFT, ready_at=None)
            self._change(entry, left, _W.WAITING, pr_state=state)

    def _retarget(self, forge: _Forge, lane: Lane, entry: Entry | None, pull: OpenPull) -> None:
        """A pull request aimed at a branch of ``retarget_from``: retarget it to the base, once."""
        if entry is None:
            entry = self._new(pull, Reason.WRONG_BASE)
            if entry is None:
                return
        if entry.state is not _E.WAITING or lane.paused or self.dry:
            return
        key = dedup_key(self.name, f"pr:{entry.pr_number}", _W.RETARGETED, "once")
        if self._used(key):
            return
        answer = forge.retarget(self.repo, pull.url, self.base)
        if answer.outcome in ("retargeted", "unchanged"):
            moved = replace(entry, base=self.base, reason="")
            self._save(moved, _W.RETARGETED, "once", outcome=answer.outcome, to=self.base)
        else:
            _log.info("merger %s: #%d not retargeted: %s", self.name, pull.number, answer.outcome)
            self._save(entry, _W.RETARGETED, "once", outcome=answer.outcome)

    def _used(self, key: str) -> bool:
        with self.store.read() as db:
            row = db.execute("SELECT 1 FROM events WHERE dedup_key = ?", (key,)).fetchone()
        return row is not None

    # -------------------------------------------------------------------------------- judge

    def _judge(
        self,
        forge: _Forge,
        lane: Lane,
        entry: Entry | None,
        pull: OpenPull,
        tickets: dict[str, tuple[int, bool]],
        count: int,
        is_open: bool,
        base_sha: str | None,
        red: bool,
    ) -> None:
        if entry is None:
            entry = self._new(pull)
            if entry is None:
                return
        if entry.state in _DONE_STATES or entry.state is _E.HELD:
            return
        if entry.state is _E.MERGING:
            self._finish(forge, entry)
            return
        new_head = entry.head_sha != pull.head_sha
        if entry.state is _E.CONFLICT:
            if not new_head:
                return
            again = replace(
                entry, state=_E.WAITING, head_sha=pull.head_sha, proof=None, reason=Reason.NEW_HEAD
            )
            changed = self._change(entry, again, _W.WAITING)
            if changed is None:
                return
            entry = changed
        if entry.reason == Reason.WORKFLOW and not new_head:
            return  # merged by hand only; never tried again for this head
        refused_at = entry.updated_at if entry.reason.startswith(REFUSED) else None
        if refused_at is not None and not new_head and self.now - refused_at < REFUSED_RETRY:
            return
        ticket = self._ticket(tickets, pull)
        judging = entry
        authors = None if self.git is None else partial(self._authors_ok, forge, pull, base_sha)
        judged = judge(
            pull,
            settings=self.settings,
            branch_prefix=self.proj.branch_prefix,
            lane=lane,
            ticket=ticket,
            authors_ok=authors,
            untested_count=count,
            # A dry run merges nothing: what it reported stays ready between its rounds.
            round_is_open=is_open or (self.dry and self._reported(pull.number, pull.head_sha)),
            base_red=red,
            paths=(lambda: self._paths(forge, judging, pull)) if self.hold_paths else None,
        )
        if self.dry and judged.state is _E.CONFLICT:
            # Not handed over in a dry run: it stays ``waiting``, so the first live pass does it.
            judged = replace(judged, state=_E.WAITING)
        self._rebuild_draft(lane, entry, pull, judged)
        target = replace(
            entry,
            state=judged.state,
            reason=judged.reason,
            detail=judged.detail,
            kind=judged.kind,
            ticket_id=judged.ticket_id,
            proof=judged.proof,
            head_sha=pull.head_sha,
            head_branch=pull.head,
            title=pull.title,
            ready_at=(entry.ready_at or self.now) if judged.state is _E.READY else None,
        )
        if _same(entry, target):
            return
        if entry.state is _E.READY and target.state is _E.CONFLICT:
            back = self._change(entry, replace(target, state=_E.WAITING), _W.WAITING)
            if back is None:
                return
            entry, target = back, replace(target, event_id=back.event_id)
        if target.state is _E.CONFLICT:
            self._conflict(entry, target, base_sha)
            return
        what = _W.READY if target.state is _E.READY else _W.WAITING
        if target.reason in _FOR_A_PERSON:
            saved = self._change(entry, target, what, detail=target.detail)
        else:
            saved = self._change(entry, target, what)
        if saved is not None and judged.ask:
            self._waits_for_a_person(saved)

    def _conflict(self, old: Entry, entry: Entry, base_sha: str | None) -> None:
        """Write ``conflict`` and, for a torca ticket, ``landing.conflict`` in one transaction."""
        event = MergerEvent(_W.CONFLICT, f"{old.event_id}:{entry.head_sha}", {})
        handoff = (
            not self.dry
            and entry.kind is EntryKind.WORK
            and entry.ticket_id is not None
            and base_sha is not None
        )
        try:
            with self.store.transaction() as db:
                saved = merger_store.write_entry(self.store, db, entry, event, self.never)
                if saved.written and handoff:
                    self.store.insert_event(
                        db,
                        CONFLICT,
                        dedup_key=f"{CONFLICT}:{entry.ticket_id}:{entry.head_branch}:{base_sha}",
                        ticket_id=entry.ticket_id,
                        data={"branch": entry.head_branch, "base": base_sha, "paths": []},
                    )
        except merger_store.StaleRowError as exc:
            _log.info("merger %s: #%d: %s", self.name, entry.pr_number, exc)

    def _rebuild_draft(self, lane: Lane, entry: Entry, pull: OpenPull, judged: Judged) -> None:
        """A draft whose verify failed, seen as such in an earlier pass: ask for a rebuild."""
        if (
            judged.reason != Reason.DRAFT_FAILED
            or entry.reason != Reason.DRAFT_FAILED
            or entry.head_sha != pull.head_sha
            or self.settings.on_draft != "rebuild"
            or judged.ticket_id is None
            or lane.paused
            or self.dry
        ):
            return
        self.store.append_event(
            REBUILD_WANTED,
            dedup_key=f"{REBUILD_WANTED}:{judged.ticket_id}:{pull.head}:{pull.head_sha}",
            ticket_id=judged.ticket_id,
            data={"branch": pull.head, "base": lane.head_sha or "", "pr_url": pull.url},
        )

    # -------------------------------------------------------------------------------- merge

    def _merge_round(self, forge: _Forge, lane: Lane, judged: Collection[int]) -> None:
        """Merge the next ``ready`` pull requests of those ``judged`` in this pass. The row of
        another one may say ``ready`` from a pass before (it could not be read now): not merged."""
        if lane.paused:
            return
        rows = merger_store.entries(self.store, self.name, [_E.READY])
        ready = merge_order([e for e in rows if e.pr_number in judged])
        if self.dry:
            ready = [e for e in ready if not self._reported(e.pr_number, e.head_sha)]
        for entry in ready[: self.settings.batch_size]:
            if self.round.stopped or self._paused():
                break
            if self.dry:
                self._save(
                    entry, _W.READY, f"dry_run:{entry.head_sha}", dry_run=True, would="merge"
                )
                self.round.merged += 1
                continue
            self._alone(entry.pr_number, partial(self._merge, forge, entry))
        if self.round.merged:
            lane = merger_store.get_lane(self.store, self.name) or lane
            stamped = replace(lane, last_round_at=self.now)
            event = MergerEvent(
                _W.READY if self.dry else _W.MERGED,
                f"round:{self.now.isoformat()}",
                {"would_merge" if self.dry else "merged": self.round.merged},
                subject="lane",
            )
            try:
                merger_store.save_lane(self.store, stamped, event)
            except merger_store.StaleRowError as exc:
                _log.info("merger %s: %s", self.name, exc)

    def _reported(self, number: int, head_sha: str) -> bool:
        """Whether a dry run already said it would merge this head."""
        return self._used(dedup_key(self.name, f"pr:{number}", _W.READY, f"dry_run:{head_sha}"))

    def _paused(self) -> bool:
        """Whether the lane is paused now: a pause set during the pass stops the merges that
        have not started."""
        lane = merger_store.get_lane(self.store, self.name)
        return lane is not None and lane.paused

    def _merge(self, forge: _Forge, entry: Entry) -> None:
        refusal = merge_refusal(entry.base, self.base, self.never)
        if refusal is not None:
            refused = replace(entry, state=_E.WAITING, reason=refusal)
            self._change(entry, refused, _W.MERGE_REFUSED, outcome="refused")
            return
        intent = self._change(entry, replace(entry, state=_E.MERGING), _W.MERGING)
        if intent is None:
            return
        self._finish(forge, intent)

    def _finish(self, forge: _Forge, entry: Entry, *, gone: bool = False) -> None:
        """Call the guarded merge for an entry in ``merging`` and write the answer. Run again
        after a crash, it asks with the same head: a merged pull request answers
        ``already_merged``, so nothing is merged twice. ``gone``: the snapshot does not have the
        pull request any more, so the head read in this pass already contains its merge."""
        if self.dry:
            return
        title, message = merge_message(entry)
        try:
            answer = forge.merge_at(
                self.repo,
                entry.pr_url,
                base=self.base,
                expected_head=entry.head_sha,
                method=self.settings.method,
                title=title,
                message=message,
                never=self.never,
            )
        except PublisherUnavailable as exc:
            self.round.stopped = True
            _log.info("merger %s: merges stop for this pass: %s", self.name, exc)
            return
        self._answer(forge, entry, answer, gone=gone)

    def _merged(self, entry: Entry, sha: str | None, head: str | None) -> bool:
        """Write ``merged`` and the base head that contains it in one transaction: a test run
        queued at any moment covers exactly the merges its commit has."""
        merged = replace(entry, state=_E.MERGED, reason="", merge_sha=sha, merged_at=self.now)
        event = MergerEvent(_W.MERGED, f"{entry.event_id}:{_E.MERGED.value}", {"merge_sha": sha})
        try:
            with self.store.transaction() as db:
                merger_store.write_entry(self.store, db, merged, event, self.never)
                lane = merger_store.find_lane(db, self.name)
                if lane is not None and head and head != lane.head_sha:
                    merger_store.write_lane(self.store, db, *self._moved(lane, head))
        except merger_store.StaleRowError as exc:
            _log.info("merger %s: #%d: %s", self.name, entry.pr_number, exc)
            return False
        return True

    def _answer(
        self, forge: _Forge, entry: Entry, answer: GuardedMerge, *, gone: bool = False
    ) -> None:
        outcome = answer.outcome
        if outcome in ("merged", "already_merged"):
            head = None if gone else answer.sha
            unsure = not gone and (outcome == "already_merged" or not head)
            if unsure and isinstance(forge, _BaseHead):
                # Somebody else merged it, maybe before others: its commit may not be the head.
                head = forge.base_head(self.repo, self.base)
            if self._merged(entry, answer.sha, head):
                self.round.merged += 1
            return
        if outcome == "closed":
            self._change(entry, replace(entry, state=_E.CLOSED, reason=""), _W.CLOSED)
            return
        if outcome == "conflict":
            conflict = replace(entry, state=_E.CONFLICT, reason=Reason.CONFLICT)
            self._conflict(entry, conflict, self._base_sha())
            return
        if outcome == "head_moved":
            reason, proof = Reason.HEAD_MOVED, None
        elif outcome == "workflow_refused":
            reason, proof = Reason.WORKFLOW, entry.proof
        else:
            reason, proof = f"{REFUSED}{outcome}", entry.proof
        if outcome == "denied":
            self.round.stopped = True
        waiting = replace(entry, state=_E.WAITING, reason=reason, proof=proof)
        self._change(
            entry, waiting, _W.MERGE_REFUSED, outcome=outcome, detail=redact(answer.detail)[:300]
        )

    def _base_sha(self) -> str | None:
        lane = merger_store.get_lane(self.store, self.name)
        return None if lane is None else lane.head_sha

    # ------------------------------------------------------------------------------- delete

    def _delete_branches(self, forge: _Forge) -> None:
        """Delete the head branch of each merged entry once."""
        if not self.settings.delete_branch or self.dry:
            return
        for entry in merger_store.entries(self.store, self.name, [_E.MERGED, _E.LANDED]):
            if entry.kind not in _OURS or entry.reason == Reason.NOT_IN_BASE:
                continue  # its work may be on its own branch only
            if not in_prefix(entry.head_branch, self.proj.branch_prefix):
                continue
            subject = f"pr:{entry.pr_number}"
            done = (
                dedup_key(self.name, subject, w, "once")
                for w in (_W.BRANCH_DELETED, _W.BRANCH_KEPT)
            )
            if any(self._used(key) for key in done):
                continue
            try:
                answer = forge.delete_branch(
                    self.repo,
                    entry.head_branch,
                    entry.head_sha,
                    branch_prefix=self.proj.branch_prefix,
                )
            except PublisherUnavailable:
                return
            if answer.outcome in ("deleted", "gone"):
                self._save(entry, _W.BRANCH_DELETED, "once", outcome=answer.outcome)
            elif answer.outcome in ("kept", "moved", "outside_prefix"):
                self._save(
                    entry,
                    _W.BRANCH_KEPT,
                    "once",
                    outcome=answer.outcome,
                    detail=redact(answer.detail)[:300],
                )
            # denied: not evidence; asked again in a later pass

    # -------------------------------------------------------------------------------- tests

    def _tests(self, forge: object) -> None:
        """Record the verdicts of the head runs, start the next one, repair a red head
        (:mod:`torca.core.merger_causes`), submit what is queued."""
        try:
            merger_runs.check_testable(self.ctx.deps.config, self.name)
        except merger_runs.MergerRunError as exc:
            _log.warning("merger %s: the head is not tested: %s", self.name, exc)
            self._not_testable(str(exc))
            return
        lane = merger_store.get_lane(self.store, self.name)
        if lane is None or not lane.head_sha:
            return
        self._find_lost()
        runs = merger_store.runs(self.store, self.name)
        self._land(runs)
        self._decide(lane, runs)
        merger_causes.Repair(
            config=self.ctx.deps.config,
            store=self.store,
            project=self.name,
            now=self.now,
            installation=self.ctx.deps.installation_id(),
            notice=self.ctx.notice,
            forge=forge,
        ).run()
        self._submit()

    def _not_testable(self, why: str) -> None:
        """Say once a day that merges are not tested: they stop at ``max_untested``."""
        key = f"merger:{self.name}:lane:not_testable:{self.now.date().isoformat()}"
        data = {"project": self.name, "state": "not_testable"}
        if not self.store.append_event(_W.NEEDS_YOU.type, dedup_key=key, data=data):
            return
        limit = self.settings.max_untested
        self.ctx.notice(
            Notification(
                kind="merger_needs_you",
                severity="warning",
                title=f"merger: {self.name} is not tested after merging",
                body_md=f"{redact(why)}. Merging stops after {limit} untested pull requests.",
                dedup_key=f"merger_needs_you:{self.name}:not_testable",
                facts={"project": self.name},
            )
        )

    def _find_lost(self) -> None:
        """A run whose job ended without a report (its process was killed) is ``lost``. The
        reconcile pass makes the missing report for tickets only."""
        grace = timedelta(seconds=self.ctx.deps.config.reconcile.report_grace_s)
        for run in merger_store.runs(self.store, self.name, [_R.RUNNING]):
            if run.job_key is None or run.started_at is None or self.now - run.started_at < grace:
                continue
            jobs = self.ctx.deps.prefect.find_runs([key_tag(run.job_key)])
            state = jobs[-1].state if jobs else None
            if jobs:
                if state is None or not state.type.is_final or state.timestamp is None:
                    self._no_end(run, state.name if state is not None else "without a state")
                    continue
                if self.now - state.timestamp < grace:
                    continue  # its report may still come
            how = f"its job ended {state.name}" if state is not None else "its job is gone"
            lost = replace(
                run, state=_R.LOST, finished_at=self.now, output_tail=f"{how}, without a report"
            )
            event = MergerEvent(_W.RUN_FINISHED, f"{run.job_key}:no-report")
            try:
                merger_store.save_run(self.store, lost, event)
            except merger_store.StaleRowError as exc:  # the report came after all
                _log.info("merger %s: %s", self.name, exc)

    def _no_end(self, run: Run, state: str) -> None:
        """Say once per run that its job has not ended for long. It is not ``lost``: it may wait
        for a busy worker, and a second job would only wait behind it."""
        config = self.ctx.deps.config
        limit = self.settings.test_timeout or config.projects[self.name].verify.timeout_s
        if run.started_at is None:
            return
        if self.now - run.started_at < timedelta(seconds=limit) + NO_END_AFTER:
            return
        key = f"merger:{self.name}:run:{run.job_key}:no_end"
        data = {"project": self.name, "state": "no_end", "job_key": run.job_key}
        if not self.store.append_event(_W.NEEDS_YOU.type, dedup_key=key, data=data):
            return
        self.ctx.notice(
            Notification(
                kind="merger_needs_you",
                severity="warning",
                title=f"merger: the test of {self.name} does not end",
                body_md=(
                    f"The job `{run.job_key}` was submitted {run.started_at:%Y-%m-%d %H:%M} UTC "
                    f"and is still {state}. Look whether a worker is free for it. When the job is "
                    "cancelled, the commit is tested again."
                ),
                dedup_key=f"merger_needs_you:{self.name}:{run.job_key}:no_end",
                facts={"project": self.name, "sha": run.sha},
            )
        )

    def _land(self, runs: list[Run]) -> None:
        """The merged entries that a passed run covers are ``landed``."""
        good: dict[int, Run] = {}
        for run in runs:
            if run.kind in TESTS and run.state in (_R.PASSED, _R.FLAKY):
                good |= dict.fromkeys(run.entry_ids or (), run)
        if not good:
            return
        for entry in merger_store.entries(self.store, self.name, [_E.MERGED]):
            passed = good.get(entry.id or 0)
            if passed is None or entry.reason:
                continue  # covered, but the base went back meanwhile: it is not in it any more
            landed = replace(entry, state=_E.LANDED, landed_at=self.now)
            self._save(landed, _W.LANDED, f"run:{passed.id}", run_id=passed.id, sha=passed.sha)

    def _decide(self, lane: Lane, runs: list[Run]) -> None:
        """The lane's next step from its runs; one head run at a time."""
        if lane.state not in (LaneState.UNTESTED, LaneState.TESTING):
            return
        head = lane.head_sha or ""
        active = [r for r in runs if r.kind in TESTS and r.state in merger_runs.ACTIVE]
        done = merger_runs.verdicts(runs, head)
        last = done[-1] if done else None
        if any(r.sha == head for r in active):
            if lane.state is LaneState.UNTESTED:
                self._lane_to(lane, LaneState.TESTING, _W.RUN_QUEUED, f"testing:{head}")
            return
        if last is not None and last.state in (_R.PASSED, _R.FLAKY):
            self._green(lane, last, done)
            return
        if lane.state is LaneState.TESTING and last is not None and last.state is _R.FAILED:
            streak = merger_runs.lost_streak(runs, head)
            retests = sum(1 for r in done if r.kind is RunKind.RETEST)
            if streak == 0 and retests < self.settings.retest_red:
                if not active:
                    self._queue(lane, runs, RunKind.RETEST)
                return
            if streak == 0:
                self._red(lane, last)
                return
        streak = merger_runs.lost_streak(runs, head)
        if lane.state is LaneState.TESTING and streak >= merger_runs.MAX_LOST:
            self._needs_you(lane, streak)
            return
        if active:
            return  # a run of an older head still runs: it counts for its own commit
        if lane.state is LaneState.TESTING and streak > 0:
            lost = max(
                (r for r in runs if r.sha == head and r.kind in TESTS),
                key=lambda r: (r.queued_at, r.id or 0),
            )
            self._queue(lane, runs, lost.kind)
            return
        if lane.state is LaneState.TESTING:
            # Testing, and no run of the head is left (one was cancelled): test it again now.
            self._queue(lane, runs, RunKind.HEAD)
            return
        if lane.paused:
            return
        settled = lane.head_seen_at is None or (
            self.now - lane.head_seen_at >= timedelta(seconds=self.settings.test_delay)
        )
        if settled:
            self._queue(lane, runs, RunKind.HEAD)

    def _lane_to(
        self, lane: Lane, state: LaneState, what: MergerEventType, disc: str, **data: EventValue
    ) -> Saved[Lane] | None:
        changed = replace(lane, state=state)
        if state is LaneState.GREEN:
            changed = replace(changed, green_sha=lane.head_sha, green_at=self.now)
        # Keyed by the version of the lane too: the same thing may happen again (three more lost
        # runs after a "test now"), and must not be taken for a repeated write.
        disc = f"{lane.event_id}:{disc}"
        event = MergerEvent(what, disc, {"sha": lane.head_sha, **data}, subject="lane")
        try:
            return merger_store.save_lane(self.store, changed, event)
        except merger_store.StaleRowError as exc:
            _log.info("merger %s: %s", self.name, exc)
            return None

    def _queue(self, lane: Lane, runs: list[Run], kind: RunKind) -> None:
        """Write the run row (and the lane ``testing``) first; :meth:`_submit` submits it."""
        head = lane.head_sha or ""
        tries = merger_runs.next_tries(runs, kind, head)
        key = merger_runs.run_job_key(self.ctx.deps.installation_id(), self.name, kind, head, tries)
        run = Run(
            project=self.name,
            kind=kind,
            sha=head,
            state=_R.QUEUED,
            queued_at=self.now,
            tries=tries,
            green_sha=lane.green_sha,
            job_key=key,
        )
        try:
            with self.store.transaction() as db:
                queued = MergerEvent(_W.RUN_QUEUED, key)
                merger_runs.queue_run(self.store, db, lane, run, queued)
                if lane.state is not LaneState.TESTING:
                    testing = replace(lane, state=LaneState.TESTING)
                    event = MergerEvent(_W.RUN_QUEUED, key, {"sha": head}, subject="lane")
                    merger_store.write_lane(self.store, db, testing, event)
        except merger_store.StaleRowError as exc:
            _log.info("merger %s: %s", self.name, exc)

    def _green(self, lane: Lane, last: Run, done: list[Run]) -> None:
        if last.state is _R.FLAKY:
            sig = merger_runs.failed_signature(done)
            self._lane_to(
                lane, LaneState.GREEN, _W.FLAKY, f"{lane.head_sha}:run:{last.id}", signature=sig
            )
        else:
            self._lane_to(lane, LaneState.GREEN, _W.GREEN, f"{lane.head_sha}:run:{last.id}")

    def _red(self, lane: Lane, last: Run) -> None:
        head = lane.head_sha or ""
        saved = self._lane_to(
            lane, LaneState.RED, _W.RED, f"{head}:run:{last.id}", signature=last.signature
        )
        if saved is None or not saved.written:
            return
        hold = self.settings.while_red == "hold"
        body = (
            f"The test of `{redact(self.base)}` at {head[:12]} failed"
            + (" again on retest" if self.settings.retest_red else "")
            + (". Ordinary pull requests wait until it is green again." if hold else ".")
        )
        self.ctx.notice(
            Notification(
                kind="merger_red",
                severity="warning",
                title=f"merger: {self.name} is red",
                body_md=body,
                dedup_key=f"merger_red:{self.name}:{head}",
                facts={"project": self.name, "sha": head, "while_red": self.settings.while_red},
            )
        )

    def _needs_you(self, lane: Lane, streak: int) -> None:
        head = lane.head_sha or ""
        saved = self._lane_to(lane, LaneState.NEEDS_YOU, _W.NEEDS_YOU, f"lost:{head}", lost=streak)
        if saved is None or not saved.written:
            return
        self.ctx.notice(
            Notification(
                kind="merger_needs_you",
                severity="warning",
                title=f"merger: the test of {self.name} keeps getting lost",
                body_md=(
                    f"{streak} test runs of `{redact(self.base)}` at {head[:12]} ended without a "
                    "verdict (declined, host lost or an infrastructure failure). Look at the "
                    "workers, then test it again."
                ),
                dedup_key=f"merger_needs_you:{self.name}:{head}:lost",
                facts={"project": self.name, "sha": head, "lost": str(streak)},
            )
        )

    def _submit(self) -> None:
        """Submit each queued run; the same job key twice is one job, so a crash between the
        submit and the write only submits again."""
        deps = self.ctx.deps
        for run in merger_store.runs(self.store, self.name, [_R.QUEUED]):
            spec = merger_runs.run_job(deps.config, run, deps.installation_id())
            if spec.job_key != run.job_key:
                # Queued under another installation id: its report would not find the row. The
                # next pass queues the commit again under the key of now.
                _log.warning("merger %s: run %s has another job key", self.name, run.id)
                event = MergerEvent(_W.RUN_FINISHED, f"{run.job_key}:other-key")
                old = replace(run, state=_R.CANCELLED, finished_at=self.now)
                try:
                    merger_store.save_run(self.store, old, event)
                except merger_store.StaleRowError as exc:
                    _log.info("merger %s: %s", self.name, exc)
                continue
            deps.prefect.submit_job(spec)
            started = replace(run, state=_R.RUNNING, started_at=self.now)
            try:
                merger_store.save_run(
                    self.store, started, MergerEvent(_W.RUN_QUEUED, f"submitted:{run.job_key}")
                )
            except merger_store.StaleRowError as exc:  # the report came first
                _log.info("merger %s: %s", self.name, exc)


def step(ctx: StepContext) -> None:
    """One merger pass over every project with the merger on; raises :class:`MergerError`
    naming the projects that failed (the others still ran), or when another pass is running.
    Without such a project: nothing."""
    projects = ctx.deps.config.merger_projects()
    if not projects:
        return
    with _pass_lock(ctx.deps.store):
        _pass(ctx, projects)


def _pass(ctx: StepContext, projects: Iterable[str]) -> None:
    config = ctx.deps.config
    pulls = ctx.pulls
    if pulls is None:
        from torca.core.reconcile import bridge_publisher  # here: reconcile imports the steps

        build = getattr(ctx.deps, "publisher", None) or (lambda n: bridge_publisher(config, n))
        pulls = PassPulls(build)
    failed: list[str] = []
    for name in projects:
        try:
            _Lane(ctx, pulls, name).run()
        except _PASS_FAILURES as exc:
            reason = redact(str(exc)) or type(exc).__name__
            failed.append(f"{name}: {reason}")
            _record(ctx, name, exc, reason)
            continue
        except Exception as exc:
            _record(ctx, name, exc, type(exc).__name__)
            raise
        _record(ctx, name, None, "")
    if failed:
        raise MergerError("; ".join(failed))


# ------------------------------------------------------------------------ is it running


def _retry_after(exc: BaseException | None) -> float | None:
    """The wait the forge named for ``exc`` (or the failure it came from), if any."""
    while exc is not None:
        if isinstance(exc, PublisherUnavailable) and exc.retry_after_s is not None:
            return exc.retry_after_s
        exc = exc.__cause__
    return None


def next_health(
    old: PassHealth | None, project: str, error: BaseException | None, reason: str, now: datetime
) -> tuple[PassHealth, str | None]:
    """The pass row after a pass of ``project`` that ended well (``error`` None) or failed, and
    the notice that is due now: ``"stuck"``, ``"going"`` or None. Pure.

    ``stuck``: once per failure period, :data:`STUCK_AFTER` after its first failed pass, and
    not before the end a rate limit named. ``going``: the first good pass after a ``stuck``.
    A failed pass after :data:`PERIOD_GAP` without any pass begins a new period: what failed
    before the merger was switched off says nothing about now."""
    old = old or PassHealth(project=project)
    if error is None:
        due = "going" if old.stuck_noticed_at is not None else None
        return PassHealth(project=project, last_good_at=now), due
    if old.updated_at is not None and now - old.updated_at > PERIOD_GAP:
        old = PassHealth(project=project, last_good_at=old.last_good_at)
    since = old.failing_since or now
    wait = _retry_after(error)
    quiet = now + timedelta(seconds=wait) if wait is not None else None
    if quiet is None and old.quiet_until is not None and old.quiet_until > now:
        quiet = old.quiet_until
    noticed = old.stuck_noticed_at
    due = None
    if noticed is None and now - since >= STUCK_AFTER and (quiet is None or now >= quiet):
        due, noticed = "stuck", now
    new = replace(
        old,
        failing_since=since,
        failures=old.failures + 1,
        reason=outside_text(reason, 300),
        quiet_until=quiet,
        stuck_noticed_at=noticed,
    )
    return new, due


def _record(ctx: StepContext, project: str, error: BaseException | None, reason: str) -> None:
    """Remember how the pass of ``project`` ended and send the notice that is due. The row is
    written before the notice, so a Bridge that restarts never sends it twice. A store that
    cannot be written is logged: the pass's own failure is what counts."""
    store: Store = ctx.deps.store
    try:
        old = merger_store.pass_health(store, project)
        new, due = next_health(old, project, error, reason, ctx.now)
        merger_store.save_pass_health(store, new, ctx.now)
    except (StoreError, sqlite3.Error, MergerStoreError) as exc:
        _log.warning("merger %s: the pass was not recorded: %s", project, redact(str(exc)))
        return
    if due == "stuck":
        ctx.notice(_stuck_notice(new))
    elif due == "going" and old is not None and old.failing_since is not None:
        ctx.notice(_going_notice(old, ctx.now))


def _hhmm(at: datetime | None) -> str:
    return "-" if at is None else at.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def _stuck_notice(health: PassHealth) -> Notification:
    since = health.last_good_at or health.failing_since
    word = "since" if health.last_good_at is not None else "yet; failing since"
    return Notification(
        kind="merger_stuck",
        severity="error",
        title=f"merger: {health.project} stands still",
        body_md=(
            f"No good merger pass {word} {_hhmm(since)} ({health.failures} passes failed): "
            f"{health.reason}. Nothing is merged until a pass ends well again; "
            "`torca merger status` and `torca doctor` say more."
        ),
        dedup_key=f"merger_stuck:{health.project}:{_hhmm(health.failing_since)}",
        facts={
            "project": health.project,
            "failures": str(health.failures),
            "failing_since": _hhmm(health.failing_since),
        },
    )


def _going_notice(old: PassHealth, now: datetime) -> Notification:
    return Notification(
        kind="merger_stuck",
        severity="info",
        title=f"merger: {old.project} goes on again",
        body_md=(
            f"A merger pass ended well at {_hhmm(now)}, after {old.failures} failed passes"
            f" since {_hhmm(old.failing_since)}."
        ),
        dedup_key=f"merger_stuck:{old.project}:{_hhmm(old.failing_since)}:going",
        facts={"project": old.project, "failures": str(old.failures)},
    )
