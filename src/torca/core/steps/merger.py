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

The merger never sets a ticket ``done``: reconcile does, from the pull request state.
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Protocol, runtime_checkable

from torca import merger_store
from torca.codestore import CodeStoreError
from torca.codestore_batch import commit_emails
from torca.config.resolve import resolve_git
from torca.config.schema import MergerConfig, ProjectConfig
from torca.contracts.jobspec import RepoRef
from torca.core.merger import (
    Judged,
    Reason,
    TicketView,
    find_proof,
    judge,
    merge_message,
    merge_order,
    round_open,
    untested,
)
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT
from torca.core.steps.landing_act import REBUILD_WANTED
from torca.core.steps.landing_detect import CONFLICT
from torca.forges import GuardedMerge, MergerForge, in_prefix, merge_refusal
from torca.host.workspace import email_allowed
from torca.merger_model import (
    EntryKind,
    EntryState,
    LaneState,
    MergerEventType,
    dedup_key,
    normalize_branch,
)
from torca.merger_store import BY_PERSON, Entry, EventValue, Lane, MergerEvent, MergerStoreError
from torca.model import ItemState
from torca.plugins import (
    OpenPull,
    OpenPulls,
    PublisherError,
    PublisherUnavailable,
    PullRequestState,
)
from torca.redact import redact
from torca.store import Store, StoreError

__all__ = ["MergerError", "step"]

_log = logging.getLogger(__name__)

_W = MergerEventType
_E = EntryState
_LEFT_STATES = frozenset({_E.WAITING, _E.READY, _E.CONFLICT, _E.HELD})
"""Entries whose pull request is read once when it leaves the open list."""
_DONE_STATES = frozenset({_E.MERGED, _E.LANDED, _E.CULPRIT, _E.REVERTED, _E.CLOSED})
REFUSED = "merge refused: "
"""Start of the reason of a merge the forge refused for a cause that may pass (a branch rule)."""
REFUSED_RETRY = timedelta(minutes=15)
"""How long such a pull request of the same head waits before the forge is asked again."""
_SAME = ("state", "reason", "kind", "ticket_id", "proof", "head_sha")


@runtime_checkable
class _Forge(MergerForge, Protocol):
    """A merger forge with the pull request read every forge has."""

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState: ...


class MergerError(Exception):
    """One or more lanes could not be handled in this pass (the others were)."""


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

    def _lane(self, snapshot: OpenPulls) -> Lane:
        lane = merger_store.get_lane(self.store, self.name)
        head = snapshot.base_heads.get(self.base)
        if lane is None:
            lane = Lane(
                project=self.name,
                state=LaneState.UNTESTED,
                head_sha=head,
                head_seen_at=self.now if head else None,
            )
            event = MergerEvent(_W.SEEN, "lane", subject="lane")
            return merger_store.save_lane(self.store, lane, event).row
        return self._head_moved(lane, head)

    def _head_moved(self, lane: Lane, head: str | None) -> Lane:
        """The base head is ``head`` now: a tested lane becomes ``untested``."""
        if not head or head == lane.head_sha:
            return lane
        state = lane.state
        if state in (LaneState.GREEN, LaneState.TESTING, LaneState.RED):
            state = LaneState.UNTESTED
        moved = replace(lane, state=state, head_sha=head, head_seen_at=self.now)
        event = MergerEvent(_W.HEAD, head, {"sha": head}, subject="lane")
        try:
            return merger_store.save_lane(self.store, moved, event).row
        except merger_store.StaleRowError:
            return merger_store.get_lane(self.store, self.name) or lane

    # ------------------------------------------------------------------------------ tickets

    def _tickets(self) -> dict[str, int]:
        """The ``in_review`` tickets of the project, by branch."""
        return {
            t.branch: t.id
            for t in self.store.list_tickets([ItemState.IN_REVIEW])
            if t.project == self.name and t.branch
        }

    def _ticket(self, tickets: dict[str, int], pull: OpenPull) -> TicketView | None:
        tid = tickets.get(pull.head)
        if tid is None:
            return None
        finished = [
            (e.job_key, e.ts, e.data)
            for e in self.store.list_events(tid)
            if e.type == FINISHED_EVENT
        ]
        commands = list(self.proj.verify.commands)
        return TicketView(tid, find_proof(finished, pull.head, pull.head_sha, commands))

    def _authors_ok(self, pull: OpenPull, base_sha: str | None) -> bool | None:
        """The identity guard: every commit of the head that the base lacks is by an allowed
        e-mail. None: it cannot be told (the commits are not in the torca repos entry)."""
        git = self.git
        if git is None:
            return True
        code_store = self.ctx.deps.code_store
        if code_store is None or not base_sha or not code_store.exists(self.name):
            return None
        try:
            found = commit_emails(code_store.entry_path(self.name), pull.head_sha, base_sha)
        except CodeStoreError:
            return None
        return all(email_allowed(a, git) and email_allowed(c, git) for _s, a, c in found)

    # ----------------------------------------------------------------------------- the pass

    def run(self) -> None:
        forge = self.pulls.publisher(self.publisher_name)
        if not isinstance(forge, _Forge):
            raise MergerError(f"publisher {self.publisher_name!r} cannot merge")
        snapshot = self.pulls.snapshot(self.publisher_name, self.repo)
        if snapshot is None:
            raise MergerError("the open pull requests were not read in this pass")
        lane = self._lane(snapshot)
        rows = {e.pr_number: e for e in merger_store.entries(self.store, self.name)}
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
                self._left(forge, entry)
        for pull in aimed:
            self._retarget(forge, lane, rows.get(pull.number), pull)
        tickets = self._tickets()
        count = untested(rows.values())
        is_open = round_open(lane, self.settings.interval, self.now)
        base_sha = snapshot.base_heads.get(self.base) or lane.head_sha
        for pull in here:
            self._judge(forge, lane, rows.get(pull.number), pull, tickets, count, is_open, base_sha)
        self._merge_round(forge, lane)
        self._delete_branches(forge)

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
            self._finish(forge, entry)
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
        tickets: dict[str, int],
        count: int,
        is_open: bool,
        base_sha: str | None,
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
                entry, state=_E.WAITING, head_sha=pull.head_sha, proof=None, reason="new head"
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
        judged = judge(
            pull,
            settings=self.settings,
            branch_prefix=self.proj.branch_prefix,
            lane=lane,
            ticket=ticket,
            authors_ok=None if self.git is None else lambda: self._authors_ok(pull, base_sha),
            untested_count=count,
            # A dry run merges nothing: what it reported stays ready between its rounds.
            round_is_open=is_open or (self.dry and self._reported(pull.number, pull.head_sha)),
        )
        if self.dry and judged.state is _E.CONFLICT:
            # Not handed over in a dry run: it stays ``waiting``, so the first live pass does it.
            judged = replace(judged, state=_E.WAITING)
        self._rebuild_draft(lane, entry, pull, judged)
        target = replace(
            entry,
            state=judged.state,
            reason=judged.reason,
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
        self._change(entry, target, what)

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

    def _merge_round(self, forge: _Forge, lane: Lane) -> None:
        if lane.paused:
            return
        ready = merge_order(merger_store.entries(self.store, self.name, [_E.READY]))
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
            self._merge(forge, entry)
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

    def _finish(self, forge: _Forge, entry: Entry) -> None:
        """Call the guarded merge for an entry in ``merging`` and write the answer. Run again
        after a crash, it asks with the same head: a merged pull request answers
        ``already_merged``, so nothing is merged twice."""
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
        self._answer(entry, answer)

    def _answer(self, entry: Entry, answer: GuardedMerge) -> None:
        outcome = answer.outcome
        if outcome in ("merged", "already_merged"):
            merged = replace(
                entry, state=_E.MERGED, reason="", merge_sha=answer.sha, merged_at=self.now
            )
            if self._change(entry, merged, _W.MERGED, merge_sha=answer.sha) is not None:
                self.round.merged += 1
                lane = merger_store.get_lane(self.store, self.name)
                if lane is not None:
                    self._head_moved(lane, answer.sha)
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
            if entry.kind is not EntryKind.WORK:
                continue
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


def step(ctx: StepContext) -> None:
    """One merger pass over every project with the merger on; raises :class:`MergerError`
    naming the projects that failed (the others still ran). Without such a project: nothing."""
    config = ctx.deps.config
    projects = config.merger_projects()
    if not projects:
        return
    pulls = ctx.pulls
    if pulls is None:
        from torca.core.reconcile import bridge_publisher  # here: reconcile imports the steps

        build = getattr(ctx.deps, "publisher", None) or (lambda n: bridge_publisher(config, n))
        pulls = PassPulls(build)
    failed: list[str] = []
    for name in projects:
        try:
            _Lane(ctx, pulls, name).run()
        except (
            MergerError,
            MergerStoreError,
            PublisherError,
            StoreError,
            sqlite3.Error,
        ) as exc:
            failed.append(f"{name}: {redact(str(exc)) or type(exc).__name__}")
    if failed:
        raise MergerError("; ".join(failed))
