"""Pause, resume, hold and release for the merger (``docs/merger.md``).

These set the rows the reconcile step reads: a lane's ``paused`` flag, an entry's ``held`` state.
Each change is a row and an event in one transaction (:mod:`torca.merger_store`). ``torca
merger`` (:mod:`torca.cli.merger`) calls them, and the views below.

:func:`test_now` queues a test run of the lane's head at once, without waiting for
``test_delay``; the next pass submits it.

A pause is not a pause of the pool: tickets keep being built, only the merger stops merging,
retargeting and asking for rebuilds.
"""

from __future__ import annotations

import contextlib
import json
import re
import sqlite3
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn, Protocol, runtime_checkable

from pydantic import Field

from torca import merger_stats, merger_store, paths
from torca.config.schema import MergerConfig, ProjectMergerConfig, TorcaConfig
from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control import ControlError, NotFound, ViewModel
from torca.core import merger_causes
from torca.core.merger import Reason
from torca.core.merger_runs import ACTIVE, TESTS, next_tries, queue_run, run_job_key
from torca.core.steps.merger import BUSY, REFUSED
from torca.forges import (
    MergedPull,
    MergerForge,
    PullCommitsReader,
    PullFilesReader,
    is_merger_forge,
    outside_text,
)
from torca.merger_model import CauseState, EntryState, LaneState, MergerEventType, RunKind, RunState
from torca.merger_store import Cause, Entry, Lane, MergerEvent, PassHealth, Run
from torca.notify import notify
from torca.plugins import (
    CheckResult,
    Notification,
    OpenPulls,
    Publisher,
    PublishRequest,
    PullRequest,
    PullRequestState,
)
from torca.redact import redact_model
from torca.store import Event, Store

if TYPE_CHECKING:
    from torca.core.reconcile import ReconcileDeps

__all__ = [
    "BY_PERSON",
    "CauseChange",
    "CauseDetail",
    "CauseLine",
    "CausesView",
    "EntriesView",
    "EntryDetail",
    "EntryLine",
    "LaneView",
    "MergerStatusView",
    "PassView",
    "RunDetail",
    "RunLine",
    "RunsView",
    "close_cause",
    "find",
    "hold",
    "hold_ref",
    "lane_view",
    "list_causes",
    "list_entries",
    "list_runs",
    "parse_ref",
    "pause",
    "pause_lanes",
    "release",
    "release_ref",
    "resume",
    "resume_lanes",
    "retry_cause",
    "run_pass",
    "show",
    "show_cause",
    "show_run",
    "status",
    "test_now",
    "test_project",
    "why",
]


_HOLDABLE = frozenset({EntryState.WAITING, EntryState.READY, EntryState.CONFLICT})


def _stamp(store: Store) -> str:
    return store.clock().isoformat()


def pause(store: Store, project: str, *, by: str, reason: str = "") -> Lane:
    """Pause the merger of ``project``. A lane not seen yet is made, so a pause set before the
    first pass holds from the first pass on. Pausing a paused lane changes nothing."""
    lane = merger_store.get_lane(store, project)
    if lane is not None and lane.paused:
        return lane
    now = store.clock()
    base = lane or Lane(project=project, state=LaneState.UNTESTED)
    changed = replace(base, paused=True, paused_by=by, paused_at=now, pause_reason=reason or None)
    event = MergerEvent(
        MergerEventType.PAUSED, _stamp(store), {"by": by, "reason": reason}, subject="lane"
    )
    return merger_store.save_lane(store, changed, event).row


def resume(store: Store, project: str, *, by: str) -> Lane:
    """Resume the merger of ``project``; the next pass carries on from the rows."""
    lane = merger_store.get_lane(store, project)
    if lane is None:
        raise NotFound(f"the merger of {project!r} has no lane yet")
    if not lane.paused:
        return lane
    changed = replace(lane, paused=False, paused_by=None, paused_at=None, pause_reason=None)
    event = MergerEvent(MergerEventType.RESUMED, _stamp(store), {"by": by}, subject="lane")
    return merger_store.save_lane(store, changed, event).row


def _entry(store: Store, project: str, pr_number: int) -> Entry:
    entry = merger_store.entry_by_pr(store, project, pr_number)
    if entry is None:
        raise NotFound(f"the merger of {project!r} has no pull request #{pr_number}")
    return entry


def hold(store: Store, project: str, pr_number: int, *, by: str) -> Entry:
    """Keep pull request ``pr_number`` out of the merges without stopping the lane."""
    entry = _entry(store, project, pr_number)
    if entry.state is EntryState.HELD:
        return entry
    if entry.state not in _HOLDABLE:
        raise ControlError(f"pull request #{pr_number} is {entry.state.value}: it cannot be held")
    changed = replace(
        entry, state=EntryState.HELD, reason="held by a person", held_by=by, held_at=store.clock()
    )
    event = MergerEvent(MergerEventType.HELD, _stamp(store), {"by": by})
    return merger_store.save_entry(store, changed, event).row


_FOR_A_PERSON = frozenset({Reason.HELD_PATHS, Reason.FILES_UNKNOWN})


def release_command(entry: Entry) -> str:
    """The command that lets ``entry`` go; one that waits for its files names the head seen."""
    command = f"torca merger release {entry.project}#{entry.pr_number}"
    if entry.state is EntryState.WAITING and entry.reason in _FOR_A_PERSON:
        return f"{command} --head {entry.head_sha}"
    return command


def _check_head(entry: Entry, head: str | None) -> None:
    ref = f"{entry.project}#{entry.pr_number}"
    if head is None:
        raise ControlError(
            f"{ref} waits because of the files it changes: name the head commit you looked at, "
            f"`{release_command(entry)}`"
        )
    # The whole id: a shorter one could be made to fit another commit.
    if head.lower() != entry.head_sha.lower():
        raise ControlError(
            f"the head of {ref} is {entry.head_sha} now, not {head}: nothing was released; look "
            f"at it again (torca merger show {ref}). --head takes the whole commit id"
        )


def release(
    store: Store, project: str, pr_number: int, *, by: str, head: str | None = None
) -> Entry:
    """Let a held pull request be merged again (it waits; the next pass judges it).

    A hold by hand is lifted, and only that. A pull request that waits for a person because of
    ``hold_paths`` (``changes held paths``, ``changed files not known``) is let go for ``head``,
    the commit the person saw (its whole id): who and when are kept, and
    a new head waits again. Without ``head``, or when it is not the head any more, that is
    refused, so a commit that came meanwhile is never let go unseen."""
    entry = _entry(store, project, pr_number)
    waits = entry.state is EntryState.WAITING and entry.reason in _FOR_A_PERSON
    if waits or (head is not None and entry.state is EntryState.HELD):
        _check_head(entry, head)
    if entry.state is EntryState.HELD:
        changed = replace(entry, state=EntryState.WAITING, reason="", held_by=None, held_at=None)
        event = MergerEvent(MergerEventType.RELEASED, _stamp(store), {"by": by})
        return merger_store.save_entry(store, changed, event).row
    if waits:
        if entry.paths_released_sha == entry.head_sha:
            return entry
        freed = replace(
            entry,
            paths_released_sha=entry.head_sha,
            paths_released_by=by,
            paths_released_at=store.clock(),
        )
        data: dict[str, merger_store.EventValue] = {
            "by": by,
            "paths": True,
            "head_sha": entry.head_sha,
        }
        event = MergerEvent(MergerEventType.RELEASED, f"paths:{_stamp(store)}", data)
        return merger_store.save_entry(store, freed, event).row
    return entry


_TESTABLE = frozenset({LaneState.GREEN, LaneState.UNTESTED, LaneState.RED, LaneState.NEEDS_YOU})


def test_now(
    store: Store, project: str, *, by: str, installation: str, settings: MergerConfig
) -> Run:
    """Queue a head run of ``project``'s base head now (a paused lane too). With a head run
    already queued or running, that run is returned and nothing is written. The lane becomes
    ``testing``; the next pass submits the job and reads its verdict. ``settings``: the merger of
    the project (:meth:`~torca.config.schema.TorcaConfig.merger_of`); off or in a dry run nothing
    is tested, so it is refused."""
    if not settings.enabled or settings.dry_run:
        why = "in a dry run" if settings.enabled else "off"
        raise ControlError(f"the merger of {project!r} is {why}: it tests nothing")
    lane = merger_store.get_lane(store, project)
    if lane is None or not lane.head_sha:
        raise NotFound(f"the merger of {project!r} has not seen its base head yet")
    runs = merger_store.runs(store, project)
    active = [r for r in runs if r.kind in TESTS and r.state in ACTIVE]
    if active:
        return active[-1]
    if lane.state not in _TESTABLE:
        raise ControlError(f"the lane of {project!r} is {lane.state.value}: it is not tested now")
    head = lane.head_sha
    tries = next_tries(runs, RunKind.HEAD, head)
    key = run_job_key(installation, project, RunKind.HEAD, head, tries)
    now = store.clock()
    run = Run(
        project=project,
        kind=RunKind.HEAD,
        sha=head,
        state=RunState.QUEUED,
        queued_at=now,
        tries=tries,
        green_sha=lane.green_sha,
        job_key=key,
    )
    with store.transaction() as db:
        saved = queue_run(
            store, db, lane, run, MergerEvent(MergerEventType.RUN_QUEUED, key, {"by": by})
        )
        current = lane
        if current.state is not LaneState.UNTESTED:
            current = merger_store.write_lane(
                store,
                db,
                replace(current, state=LaneState.UNTESTED),
                MergerEvent(MergerEventType.HEAD, f"test_now:{key}", {"by": by}, subject="lane"),
            ).row
        merger_store.write_lane(
            store,
            db,
            replace(current, state=LaneState.TESTING),
            MergerEvent(MergerEventType.RUN_QUEUED, key, {"by": by, "sha": head}, subject="lane"),
        )
    return saved.row


# ------------------------------------------------------------------------------------- views
#
# What ``torca merger`` shows. Every function below reads only, but for :func:`run_pass`
# without ``dry_run``.

BY_PERSON = "person"
"""``by`` of a pause, hold or test asked for on the command line."""

ACTIVE_ENTRY_STATES = frozenset(EntryState) - merger_store.FINAL_ENTRY_STATES
"""The entries counted per state: not landed, reverted or closed."""

_WORDS: dict[str, str] = {
    Reason.PAUSED: "the merger of this project is paused",
    Reason.HELD: "a person holds it out of the merges (torca merger release lets it go)",
    Reason.WRONG_BASE: "it is not aimed at the branch the merger merges into",
    Reason.DRAFT_FAILED: "it is a draft and the tests of its ticket failed",
    Reason.DRAFT: "it is a draft",
    Reason.VERIFY_FAILED: "the tests of its ticket failed on its latest commit",
    Reason.NO_TICKET: "no torca ticket in review belongs to its branch",
    Reason.NO_PROOF: "its latest commit has no passed test run yet",
    Reason.OLD_PROOF: "the last test run does not name the commit it tested: run the ticket again",
    Reason.CHECKS_PENDING: "its checks on GitHub are still running",
    Reason.CHECKS_FAILED: "a check on GitHub failed",
    Reason.CHECKS_UNKNOWN: "GitHub did not say how its checks went",
    Reason.NOT_APPROVED: "it needs an approving review",
    Reason.CONFLICT: "it conflicts with its base branch and needs a rebuild",
    Reason.MERGEABLE_UNKNOWN: "GitHub has not worked out yet whether it merges cleanly",
    Reason.UNKNOWN_AUTHOR: "a commit is by an author who is not allowed",
    Reason.AUTHORS_UNKNOWN: "the authors of its commits could not be read yet",
    Reason.BASE_RED: "the base branch fails its tests: merges wait until it passes again",
    Reason.MAX_UNTESTED: "too many merged pull requests are not tested yet (max_untested)",
    Reason.NEXT_ROUND: "it goes in with the next round of merges",
    Reason.HEAD_MOVED: "a new commit came after the check: it is checked again",
    Reason.WORKFLOW: "it changes workflow files, which the merger does not merge: merge it by hand",
    Reason.LEFT: "the pull request is no longer open",
    Reason.HELD_PATHS: "it changes files of hold_paths: a person lets it go (torca merger release)",
    Reason.FILES_UNKNOWN: (
        "its changed files could not all be read, so hold_paths cannot be checked: a person lets "
        "it go (torca merger release)"
    ),
    Reason.NOT_IN_BASE: "it was merged, but the base branch went back and lost it",
    Reason.NEW_HEAD: "a new commit came: it is checked again from the start",
}

_STATE_WORDS: dict[EntryState, str] = {
    EntryState.READY: "every requirement is met: it is merged in the next round",
    EntryState.MERGING: "the merge is under way",
    EntryState.MERGED: "merged; waiting for a passed test run of the base branch",
    EntryState.LANDED: "merged and tested",
    EntryState.CULPRIT: "merged, and named as what broke the base branch",
    EntryState.REVERTED: "merged, then reverted",
    EntryState.CLOSED: "closed without a merge",
    EntryState.HELD: _WORDS[Reason.HELD],
    EntryState.CONFLICT: _WORDS[Reason.CONFLICT],
}


def why(entry: Entry, lane: Lane | None) -> str:
    """Why ``entry`` is where it is, in words a person understands. A pull request that could
    move on but its lane is paused says so first."""
    movable = entry.state in (EntryState.WAITING, EntryState.READY, EntryState.CONFLICT)
    if lane is not None and lane.paused and movable:
        words = _WORDS[Reason.PAUSED]
        return f"{words}: {lane.pause_reason}" if lane.pause_reason else words
    reason = entry.reason
    if reason.startswith(REFUSED):
        outcome = reason.removeprefix(REFUSED)
        return f"GitHub refused the merge ({outcome}); it is asked again later"
    if reason in _FOR_A_PERSON and entry.detail:
        return f"{_WORDS[reason]}; {entry.detail}"
    if reason:
        return _WORDS.get(reason, reason)
    return _STATE_WORDS.get(entry.state, entry.state.value)


def _label(entry: Entry, lane: Lane | None) -> str:
    """``waiting · paused``: the state and the short reason."""
    movable = entry.state in (EntryState.WAITING, EntryState.READY, EntryState.CONFLICT)
    if lane is not None and lane.paused and movable:
        return f"{entry.state.value} · {Reason.PAUSED}"
    return f"{entry.state.value} · {entry.reason}" if entry.reason else entry.state.value


def _seconds(since: datetime | None, now: datetime) -> int | None:
    return None if since is None else max(0, int((now - since).total_seconds()))


class RunLine(ViewModel):
    """One test run."""

    id: int | None
    project: str
    kind: str
    sha: str
    state: str
    tries: int
    covers: int
    queued_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    job_key: str | None
    host: str | None


class RunDetail(RunLine):
    """One test run with what failed (``torca merger run ID``)."""

    green_sha: str | None
    signature: str | None
    failing: list[str]
    output_tail: str | None
    cause_id: int | None


def _run_line(run: Run) -> RunLine:
    return RunLine(
        id=run.id,
        project=run.project,
        kind=run.kind.value,
        sha=run.sha,
        state=run.state.value,
        tries=run.tries,
        covers=run.covers,
        queued_at=run.queued_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        job_key=run.job_key,
        host=run.host,
    )


def _cause_next(cause: Cause) -> list[str]:
    """The commands a person can run next on ``cause``."""
    if cause.state is CauseState.CLOSED:
        return []
    if cause.state is CauseState.NEEDS_YOU:
        return [f"torca merger retry {cause.id}", f"torca merger close {cause.id} --reason TEXT"]
    return [f"torca merger cause {cause.id}"]


class CauseLine(ViewModel):
    """One cause (``torca merger causes``)."""

    id: int
    project: str
    state: str
    closed_as: str | None
    failing: str
    """The failing step: the first line of the signature."""
    attempts: int
    fix_ticket_id: int | None
    since: datetime
    """When the cause was opened."""
    closed_at: datetime | None
    needs_you_reason: str | None
    next: list[str]
    """The commands a person can run next."""


class LaneView(ViewModel):
    """One project's merger (``torca merger status``)."""

    project: str
    enabled: bool
    dry_run: bool
    base: str
    state: str | None
    """None: no pass has seen the base branch yet."""
    paused: bool
    paused_by: str | None
    paused_at: datetime | None
    pause_reason: str | None
    head_sha: str | None
    green_sha: str | None
    green_at: datetime | None
    counts: dict[str, int]
    """Pull requests per state (not landed, reverted or closed)."""
    running: RunLine | None
    """The newest test run that is queued or running."""
    open_causes: int
    api_remaining: int | None
    api_limit: int | None
    api_resets_at: datetime | None
    numbers: list[str]
    """The last day in numbers, each with its period and sample."""
    last_good_pass_at: datetime | None = None
    """When a merger pass of this project last ended well (None: none since the upgrade)."""
    failing_since: datetime | None = None
    """The first failed pass of the passes failing now; None while they end well, or
    while the merger is off."""
    failed_passes: int = 0
    """Passes failed since ``failing_since``."""
    failure_reason: str = ""
    """Why the last pass failed (redacted, cut)."""
    stuck: str = ""
    """``no pass since 11:00 (66 passes failed): <reason>`` while passes fail, else empty."""
    causes: list[CauseLine] = Field(default_factory=list)
    """The open causes, each with the commands a person can run next."""
    line: str
    """The one line of ``torca status``."""


class MergerStatusView(ViewModel):
    lanes: list[LaneView]


class EntryLine(ViewModel):
    """One pull request (``torca merger list``)."""

    project: str
    pr_number: int
    pr_url: str
    title: str
    kind: str
    state: str
    label: str
    """The state and the short reason: ``waiting · checks pending``."""
    reason: str
    """The short reason as stored."""
    why: str
    """The reason in words."""
    detail: str
    """More about the reason: the first held files of ``changes held paths``."""
    ticket_id: int | None
    head_sha: str
    age_s: int | None
    """Since the merger first saw it."""


class ProofView(ViewModel):
    job_key: str
    commit: str
    passed: int
    host: str
    at: datetime


class HistoryLine(ViewModel):
    at: datetime
    what: str
    from_state: str | None
    state: str | None
    reason: str


class EntryDetail(EntryLine):
    """One pull request with its proof and history (``torca merger show``)."""

    author: str
    head_branch: str
    base: str
    proof: ProofView | None
    first_seen_at: datetime
    ready_at: datetime | None
    merged_at: datetime | None
    merge_sha: str | None
    landed_at: datetime | None
    held_by: str | None
    held_at: datetime | None
    release_command: str | None
    """The command that lets it go, when it waits for a person's release."""
    paths_released_sha: str | None
    """The head commit a person let merge although it changes held paths."""
    paths_released_by: str | None
    paths_released_at: datetime | None
    cause_id: int | None
    history: list[HistoryLine]


class EntriesView(ViewModel):
    entries: list[EntryLine]


class RunsView(ViewModel):
    runs: list[RunLine]


class PassView(ViewModel):
    """What one merger pass did, or would do (``torca merger pass``)."""

    dry_run: bool
    projects: list[str]
    actions: list[str]
    notices: list[str]
    skipped: list[str]


def check_project(config: TorcaConfig, project: str) -> str:
    """``project``, or :class:`NotFound` when the config has no such project."""
    if project not in config.projects:
        raise NotFound(f"there is no project {project!r}")
    return project


def lane_names(config: TorcaConfig, store: Store, project: str | None = None) -> list[str]:
    """``project`` alone, or every project with the merger on or a lane in the store."""
    if project is not None:
        return [check_project(config, project)]
    seen = {lane.project for lane in merger_store.lanes(store) if lane.project in config.projects}
    return sorted(seen | set(config.merger_projects()))


def _running(runs: list[Run]) -> Run | None:
    active = [r for r in runs if r.state in ACTIVE]
    return active[-1] if active else None


def _short(sha: str | None) -> str:
    return sha[:7] if sha else "-"


def _clock(at: datetime, now: datetime) -> str:
    """``11:00`` today (UTC), else the day too."""
    at, now = at.astimezone(UTC), now.astimezone(UTC)
    return at.strftime("%H:%M" if at.date() == now.date() else "%Y-%m-%d %H:%M")


def stuck_text(health: PassHealth | None, now: datetime) -> str:
    """``no pass since 11:00 (66 passes failed): <reason>`` while the passes of a project fail;
    empty when the last one ended well or none ran."""
    if health is None or health.failing_since is None:
        return ""
    noun = "pass" if health.failures == 1 else "passes"
    if health.last_good_at is not None:
        head = f"no pass since {_clock(health.last_good_at, now)}"
        count = f"{health.failures} {noun} failed"
    else:
        head = "no good pass yet"
        count = f"{health.failures} {noun} failed since {_clock(health.failing_since, now)}"
    return f"{head} ({count}): {health.reason or 'unknown'}"


def _status_line(view: LaneView) -> str:
    if not view.enabled and view.state is None:
        return f"merger {view.project}: off"
    parts = [view.state or "not seen yet"]
    if view.stuck:
        parts.insert(0, view.stuck)
    if not view.enabled:
        parts.append("off")
    elif view.dry_run:
        parts.append("dry run")
    if view.paused:
        parts.append(f"paused by {view.paused_by or '-'}")
    counts = ", ".join(f"{n} {state}" for state, n in view.counts.items()) or "no pull requests"
    text = f"merger {view.project}: {' · '.join(parts)} · {counts}"
    text += f" · head {_short(view.head_sha)}, green {_short(view.green_sha)}"
    if view.running is not None:
        text += f" · test {view.running.state} at {_short(view.running.sha)}"
    if view.open_causes:
        text += f" · {view.open_causes} open cause{'s' if view.open_causes > 1 else ''}"
    if view.api_remaining is not None:
        text += f" · {view.api_remaining} GitHub calls left"
    return text


def lane_view(config: TorcaConfig, store: Store, project: str, now: datetime) -> LaneView:
    """The merger of ``project`` as ``torca merger status`` shows it."""
    settings = config.merger_of(project)
    lane = merger_store.get_lane(store, project)
    # Only what the view shows is read: the tables keep every entry and run there ever was.
    since = now - merger_stats.DAY
    entries = merger_store.merged_since(store, project, since)
    runs = merger_store.runs_since(store, project, since)
    counts = merger_store.entry_counts(store, project)
    counter = {s.value: counts[s] for s in EntryState if s in counts and s in ACTIVE_ENTRY_STATES}
    running = _running(merger_store.runs(store, project, sorted(ACTIVE)))
    open_causes = merger_store.causes(store, project, open_only=True)
    health = merger_store.pass_health(store, project)
    # Switched off, no pass runs: the failures of before are not a state of now.
    failing = health if settings.enabled else None
    periods = merger_stats.red_periods(merger_stats.lane_changes(store, project, since), now, since)
    numbers = [
        merger_stats.wait_to_merge(entries, now).text,
        merger_stats.red_time(periods).text,
        merger_stats.test_runs(runs, now).text,
        merger_stats.merged_with_proof(entries, now).text,
    ]
    view = LaneView(
        project=project,
        enabled=settings.enabled,
        dry_run=settings.dry_run,
        base=config.projects[project].base_branch,
        state=None if lane is None else lane.state.value,
        paused=lane is not None and lane.paused,
        paused_by=None if lane is None else lane.paused_by,
        paused_at=None if lane is None else lane.paused_at,
        pause_reason=None if lane is None else lane.pause_reason,
        head_sha=None if lane is None else lane.head_sha,
        green_sha=None if lane is None else lane.green_sha,
        green_at=None if lane is None else lane.green_at,
        counts=counter,
        running=None if running is None else _run_line(running),
        open_causes=len(open_causes),
        causes=[CauseLine.model_validate(_cause_line(c)) for c in open_causes],
        api_remaining=None if lane is None else lane.api_remaining,
        api_limit=None if lane is None else lane.api_limit,
        api_resets_at=None if lane is None else lane.api_resets_at,
        numbers=numbers,
        last_good_pass_at=None if health is None else health.last_good_at,
        failing_since=None if failing is None else failing.failing_since,
        failed_passes=0 if failing is None else failing.failures,
        failure_reason="" if failing is None else failing.reason,
        stuck=stuck_text(failing, now),
        line="",
    )
    return redact_model(view.model_copy(update={"line": _status_line(view)}))


def status(
    config: TorcaConfig, store: Store, project: str | None = None, *, now: datetime
) -> MergerStatusView:
    """Every lane, or the lane of ``project``."""
    names = lane_names(config, store, project)
    return MergerStatusView(lanes=[lane_view(config, store, n, now) for n in names])


def _entry_line(entry: Entry, lane: Lane | None, now: datetime) -> dict[str, object]:
    return {
        "project": entry.project,
        "pr_number": entry.pr_number,
        "pr_url": entry.pr_url,
        "title": entry.title,
        "kind": entry.kind.value,
        "state": entry.state.value,
        "label": _label(entry, lane),
        "reason": entry.reason,
        "why": why(entry, lane),
        "detail": entry.detail,
        "ticket_id": entry.ticket_id,
        "head_sha": entry.head_sha,
        "age_s": _seconds(entry.first_seen_at, now),
    }


def list_entries(
    config: TorcaConfig,
    store: Store,
    project: str | None = None,
    *,
    states: Sequence[EntryState] | None = None,
    now: datetime,
) -> EntriesView:
    """The pull requests of every lane (or of ``project``); without ``states``, those not
    landed, reverted or closed."""
    wanted = list(states) if states else sorted(ACTIVE_ENTRY_STATES)
    lines: list[EntryLine] = []
    for name in lane_names(config, store, project):
        lane = merger_store.get_lane(store, name)
        for entry in merger_store.entries(store, name, wanted):
            lines.append(EntryLine.model_validate(_entry_line(entry, lane, now)))
    return redact_model(EntriesView(entries=lines))


_PULL_NUMBER = re.compile(r"/pull/(\d+)/?$")


def parse_ref(ref: str) -> tuple[str | None, str | None, int]:
    """``(project, url, number)`` of ``PROJECT#N`` or a pull request URL; ValueError else."""
    text = ref.strip()
    if "://" in text:
        match = _PULL_NUMBER.search(text)
        if match is None:
            raise ValueError(f"{ref!r} is not the address of a pull request")
        return None, text.rstrip("/"), int(match[1])
    project, sep, number = text.rpartition("#")
    if not sep or not project or not number.isdigit() or int(number) < 1:
        raise ValueError(f"{ref!r} is neither PROJECT#NUMBER nor the address of a pull request")
    return project, None, int(number)


def find(config: TorcaConfig, store: Store, ref: str) -> Entry:
    """The entry of ``ref`` (``PROJECT#N`` or a pull request URL); :class:`NotFound` when the
    merger has none. ValueError for a ``ref`` of neither form."""
    project, url, number = parse_ref(ref)
    if project is not None:
        return _entry(store, check_project(config, project), number)
    with store.read() as db:
        row = db.execute(
            "SELECT project FROM merger_entries WHERE pr_url = ? AND pr_number = ?",
            (url, number),
        ).fetchone()
    if row is None:
        raise NotFound(f"the merger has no pull request {url}")
    return _entry(store, str(row["project"]), number)


def _history(store: Store, entry: Entry) -> list[HistoryLine]:
    low = f"merger:{entry.project}:pr:{entry.pr_number}:"
    with store.read() as db:
        rows = db.execute(
            "SELECT ts, type, data_json FROM events WHERE dedup_key >= ? AND dedup_key < ?"
            " ORDER BY id",
            (low, low[:-1] + ";"),
        ).fetchall()
    lines = []
    for row in rows:
        data = json.loads(row["data_json"] or "{}")
        lines.append(
            HistoryLine(
                at=datetime.fromisoformat(row["ts"]),
                what=str(row["type"]).removeprefix("merger."),
                from_state=data.get("from"),
                state=data.get("state"),
                reason=str(data.get("reason") or ""),
            )
        )
    return lines


def show(config: TorcaConfig, store: Store, ref: str, *, now: datetime) -> EntryDetail:
    """One pull request with its proof and history."""
    entry = find(config, store, ref)
    lane = merger_store.get_lane(store, entry.project)
    proof = entry.proof
    detail = EntryDetail.model_validate(
        {
            **_entry_line(entry, lane, now),
            "author": entry.author,
            "head_branch": entry.head_branch,
            "base": entry.base,
            "proof": None
            if proof is None
            else ProofView(
                job_key=proof.job_key,
                commit=proof.commit,
                passed=proof.passed,
                host=proof.host,
                at=proof.at,
            ),
            "first_seen_at": entry.first_seen_at,
            "ready_at": entry.ready_at,
            "merged_at": entry.merged_at,
            "merge_sha": entry.merge_sha,
            "landed_at": entry.landed_at,
            "held_by": entry.held_by,
            "held_at": entry.held_at,
            "release_command": release_command(entry)
            if entry.state is EntryState.HELD or entry.reason in _FOR_A_PERSON
            else None,
            "paths_released_sha": entry.paths_released_sha,
            "paths_released_by": entry.paths_released_by,
            "paths_released_at": entry.paths_released_at,
            "cause_id": entry.cause_id,
            "history": _history(store, entry),
        }
    )
    return redact_model(detail)


def list_runs(
    config: TorcaConfig, store: Store, project: str | None = None, *, limit: int = 20
) -> RunsView:
    """The newest ``limit`` test runs of every lane (or of ``project``), newest first."""
    found: list[Run] = []
    for name in lane_names(config, store, project):
        found += merger_store.newest_runs(store, name, limit)
    found.sort(key=lambda r: (r.queued_at, r.id or 0), reverse=True)
    return redact_model(RunsView(runs=[_run_line(r) for r in found[: max(limit, 0)]]))


_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def _terminal_safe(text: str | None) -> str | None:
    """Test output without colour codes and control characters; its line breaks stay."""
    if text is None:
        return None
    text = _ANSI.sub("", text).replace("\r\n", "\n")
    return outside_text(text, max(len(text), 1) * 2, one_line=False)


def show_run(store: Store, run_id: int) -> RunDetail:
    """One test run with its failing tests and the end of its output."""
    run = merger_store.get_run(store, run_id)
    if run is None:
        raise NotFound(f"the merger has no test run {run_id}")
    detail = RunDetail(
        **_run_line(run).model_dump(),
        green_sha=run.green_sha,
        signature=_terminal_safe(run.signature),
        failing=[outside_text(name, 300) for name in run.failing or ()],
        output_tail=_terminal_safe(run.output_tail),
        cause_id=run.cause_id,
    )
    return redact_model(detail)


def pause_lanes(
    config: TorcaConfig, store: Store, project: str | None, *, reason: str, now: datetime
) -> MergerStatusView:
    """Pause the lane of ``project``, or of every project with the merger on."""
    names = [check_project(config, project)] if project else config.merger_projects()
    for name in names:
        pause(store, name, by=BY_PERSON, reason=reason)
    return MergerStatusView(lanes=[lane_view(config, store, n, now) for n in names])


def resume_lanes(
    config: TorcaConfig, store: Store, project: str | None, *, now: datetime
) -> MergerStatusView:
    """Resume the lane of ``project``, or every paused lane."""
    if project:
        names = [check_project(config, project)]
    else:
        names = [n for n in lane_names(config, store) if _is_paused(store, n)]
    for name in names:
        resume(store, name, by=BY_PERSON)
    return MergerStatusView(lanes=[lane_view(config, store, n, now) for n in names])


def _is_paused(store: Store, project: str) -> bool:
    lane = merger_store.get_lane(store, project)
    return lane is not None and lane.paused


def hold_ref(config: TorcaConfig, store: Store, ref: str, *, now: datetime) -> EntryLine:
    entry = find(config, store, ref)
    held = hold(store, entry.project, entry.pr_number, by=BY_PERSON)
    lane = merger_store.get_lane(store, entry.project)
    return redact_model(EntryLine.model_validate(_entry_line(held, lane, now)))


def release_ref(
    config: TorcaConfig, store: Store, ref: str, *, now: datetime, head: str | None = None
) -> EntryLine:
    entry = find(config, store, ref)
    freed = release(store, entry.project, entry.pr_number, by=BY_PERSON, head=head)
    lane = merger_store.get_lane(store, entry.project)
    return redact_model(EntryLine.model_validate(_entry_line(freed, lane, now)))


def installation_of(config: TorcaConfig) -> str:
    """The installation id in job keys (as intake and reconcile use it)."""
    if config.bridge.installation:
        return config.bridge.installation
    return paths.installation_id(paths.data_dir(config.bridge.data_dir))


def test_project(config: TorcaConfig, store: Store, project: str) -> RunLine:
    """Queue a head run of ``project`` now (:func:`test_now`)."""
    name = check_project(config, project)
    run = test_now(
        store,
        name,
        by=BY_PERSON,
        installation=installation_of(config),
        settings=config.merger_of(name),
    )
    return redact_model(_run_line(run))


# -------------------------------------------------------------------------------------- pass

STEP = "torca.core.steps.merger"
"""The reconcile step that is the merger pass."""


@runtime_checkable
class _Reads(MergerForge, Publisher, Protocol):
    """A publisher that can merge."""


class _ReadOnly:
    """A merger forge that reads through and refuses every write (a dry run's)."""

    def __init__(self, inner: _Reads) -> None:
        self._inner = inner
        if isinstance(inner, PullFilesReader):  # an optional read: only when ``inner`` has it
            self.pull_files = inner.pull_files
        if isinstance(inner, PullCommitsReader):
            self.pull_commits = inner.pull_commits

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        return self._inner.git_auth(repo)

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        return self._inner.find_pr(repo, head)

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        return self._inner.pr_state(repo, head)

    def healthcheck(self) -> CheckResult:
        return self._inner.healthcheck()

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        return self._inner.open_pulls(repo)

    def merged_pull(self, repo: RepoRef, pr_url: str) -> MergedPull | None:
        return self._inner.merged_pull(repo, pr_url)

    def contains(self, repo: RepoRef, sha: str, commit: str) -> bool:
        return self._inner.contains(repo, sha, commit)

    def _refuse(self, what: str) -> NoReturn:
        raise ControlError(f"a dry run does not {what}")

    def publish(self, req: PublishRequest) -> NoReturn:
        self._refuse("publish")

    def merge_at(self, *args: object, **kwargs: object) -> NoReturn:
        self._refuse("merge")

    def retarget(self, *args: object, **kwargs: object) -> NoReturn:
        self._refuse("retarget")

    def delete_branch(self, *args: object, **kwargs: object) -> NoReturn:
        self._refuse("delete branches")


class _ReadOnlyWithHead(_ReadOnly):
    def base_head(self, repo: RepoRef, base: str) -> str:
        return str(getattr(self._inner, "base_head")(repo, base))  # noqa: B009 - optional read


def _read_only(build: Callable[[str], Publisher | None]) -> Callable[[str], Publisher | None]:
    def wrapped(name: str) -> Publisher | None:
        inner = build(name)
        if not isinstance(inner, _Reads) or not is_merger_forge(inner):
            return inner
        return _ReadOnlyWithHead(inner) if hasattr(inner, "base_head") else _ReadOnly(inner)

    return wrapped


def _dry_config(config: TorcaConfig) -> TorcaConfig:
    """``config`` with ``dry_run = true`` for every project with the merger on."""
    projects = dict(config.projects)
    for name in config.merger_projects():
        project = projects[name]
        own = project.merger or ProjectMergerConfig()
        merger = own.model_copy(update={"dry_run": True})
        projects[name] = project.model_copy(update={"merger": merger})
    return config.model_copy(update={"projects": projects})


def _copy_store(store: Store, folder: Path) -> Store:
    """A copy of ``store`` in ``folder``, made with SQLite's online backup."""
    target = folder / store.path.name
    with store.read() as source, contextlib.closing(sqlite3.connect(target)) as copy:
        source.backup(copy)
    return Store(target, clock=store.clock)


def _last_event_id(store: Store) -> int:
    with store.read() as db:
        row = db.execute("SELECT COALESCE(MAX(id), 0) AS n FROM events").fetchone()
    return int(row["n"])


def _action(event: Event) -> str:
    data = event.data
    project = data.get("project") or "-"
    # merger:<project>:<subject>:<what>:<discriminator>; a subject may hold a colon (pr:7).
    key = (event.dedup_key or "").removeprefix(f"merger:{project}:")
    subject = key.split(":")[0] or "-"
    if data.get("pr_number") is not None:
        subject = f"#{data['pr_number']}"
    what = event.type.removeprefix("merger.")
    text = f"{project} {subject}: {what}"
    if data.get("from") != data.get("state") and data.get("state"):
        text += f" {data.get('from') or 'new'} → {data['state']}"
    if data.get("would"):
        text += f" (would {data['would']})"
    if data.get("reason"):
        text += f": {data['reason']}"
    return text


def run_pass(deps: ReconcileDeps, *, dry_run: bool) -> PassView:
    """Run one merger pass now. ``dry_run``: run it on a copy of the store, with every lane in
    a dry run and a forge that refuses every write, and tell what it would have done; nothing
    is written to the store, the forge or Prefect, and no notice is sent. Refused while the
    reconcile pass runs the merger (a dry run, on its own copy, is not)."""
    config = deps.config
    projects = config.merger_projects()
    if not projects:
        return PassView(dry_run=dry_run, projects=[], actions=[], notices=[], skipped=[])
    from torca.core.reconcile import bridge_publisher, run_steps  # reconcile imports much

    notices: list[Notification] = []
    if not dry_run:
        before = _last_event_id(deps.store)
        outcome = run_steps(deps, [STEP], notice=_sent(deps, notices))
        if any(BUSY in reason for reason in outcome.skipped):
            raise ControlError(f"{BUSY} (the Bridge's own): try again in a moment")
        return _pass_view(deps.store, before, dry_run, projects, notices, outcome.skipped)
    build = deps.publisher or (lambda n: bridge_publisher(config, n))
    with tempfile.TemporaryDirectory(prefix="torca-merger-dry-") as folder:
        copy = _copy_store(deps.store, Path(folder))
        before = _last_event_id(copy)
        dry = replace(deps, config=_dry_config(config), store=copy, publisher=_read_only(build))
        outcome = run_steps(dry, [STEP], notice=notices.append)
        return _pass_view(copy, before, dry_run, projects, notices, outcome.skipped)


def _sent(deps: ReconcileDeps, seen: list[Notification]) -> Callable[[Notification], None]:
    def send(notice: Notification) -> None:
        seen.append(notice)
        notify(
            notice, deps.config.notify, _Mark(deps.store), deps.clock(), notifiers=deps.notifiers
        )

    return send


class _Mark:
    """Lets a notice the step decided on through, and marks it sent (as the pass does)."""

    def __init__(self, store: Store) -> None:
        self._store = store

    def should_notify(self, dedup_key: str, cooldown: timedelta, now: datetime) -> bool:
        del dedup_key, cooldown, now
        return True

    def mark_notified(self, dedup_key: str, now: datetime) -> None:
        self._store.mark_notified(dedup_key, now)


def _pass_view(
    store: Store,
    before: int,
    dry_run: bool,
    projects: list[str],
    notices: list[Notification],
    skipped: list[str],
) -> PassView:
    events = [e for e in store.events_after(before, 10_000) if e.type.startswith("merger.")]
    view = PassView(
        dry_run=dry_run,
        projects=projects,
        actions=[_action(e) for e in events],
        notices=[f"{n.kind}: {n.title}" for n in notices],
        skipped=list(skipped),
    )
    return redact_model(view)


# ------------------------------------------------------------------------------------ causes
#
# ``torca merger causes``, ``cause``, ``retry`` and ``close``: what broke the base branch. The
# actions are :func:`torca.core.merger_causes.retry` and :func:`~torca.core.merger_causes.
# close_by_person`; these only check, call them and show the result.

CLOSED_LISTED = 20
"""Closed causes ``causes --all`` shows, the newest."""
CAUSE_RUNS = 20
"""Runs of one cause ``cause`` shows, the newest."""
CAUSE_PULLS = 50
"""Merged pull requests in the range ``cause`` shows."""


class CausesView(ViewModel):
    causes: list[CauseLine]


class CausePull(ViewModel):
    """A pull request merged in the range from the last green commit to the red one."""

    pr_number: int
    pr_url: str
    title: str
    kind: str
    state: str
    ticket_id: int | None
    files: list[str]


class FixTicketView(ViewModel):
    id: int
    title: str
    state: str
    external_ref: str | None


class CauseDetail(CauseLine):
    """One cause with its commits, range, runs and fix ticket (``torca merger cause``)."""

    signature: str
    green_sha: str | None
    red_sha: str | None
    culprit_sha: str | None
    pulls: list[CausePull]
    runs: list[RunLine]
    fix_ticket: FixTicketView | None


class CauseChange(ViewModel):
    """What ``retry`` or ``close`` did."""

    changed: bool
    """False: the cause was closed already, nothing was written."""
    cause: CauseLine
    fix_ticket: FixTicketView | None
    """The cause's newest fix ticket as it is now: closing a cause does not stop it."""


def _first_line(text: str) -> str:
    return outside_text(text.splitlines()[0] if text.strip() else text, 300)


def _cause_line(cause: Cause) -> dict[str, object]:
    assert cause.id is not None  # noqa: S101 - a stored cause
    return {
        "id": cause.id,
        "project": cause.project,
        "state": cause.state.value,
        "closed_as": None if cause.closed_as is None else cause.closed_as.value,
        "failing": _first_line(cause.signature),
        "attempts": cause.fix_attempts,
        "fix_ticket_id": cause.fix_ticket_id,
        "since": cause.opened_at,
        "closed_at": cause.closed_at,
        "needs_you_reason": None
        if cause.needs_you_reason is None
        else outside_text(cause.needs_you_reason, 300),
        "next": _cause_next(cause),
    }


def list_causes(
    config: TorcaConfig, store: Store, project: str | None = None, *, closed: bool = False
) -> CausesView:
    """The open causes of every lane (or of ``project``), oldest first; with ``closed`` also
    the newest :data:`CLOSED_LISTED` closed ones, newest first."""
    names = lane_names(config, store, project)
    found: list[Cause] = []
    for name in names:
        found += merger_store.causes(store, name, open_only=True)
    found.sort(key=lambda c: c.id or 0)
    if closed:
        done: list[Cause] = []
        for name in names:
            done += merger_store.closed_causes(store, name, CLOSED_LISTED)
        done.sort(key=lambda c: (c.closed_at or c.opened_at, c.id or 0), reverse=True)
        found += done[:CLOSED_LISTED]
    lines = [CauseLine.model_validate(_cause_line(c)) for c in found]
    return redact_model(CausesView(causes=lines))


def _known_cause(store: Store, cause_id: int) -> Cause:
    cause = merger_store.get_cause(store, cause_id)
    if cause is None:
        raise NotFound(f"the merger has no cause {cause_id}")
    return cause


def _cause_pulls(store: Store, cause: Cause, runs: Sequence[Run]) -> list[CausePull]:
    run = merger_causes.failed_run(runs, cause)
    if run is None and cause.first_run_id is not None:
        run = merger_store.get_run(store, cause.first_run_id)
    pulls = []
    for item in merger_causes.merged_range(store, cause.project, run)[:CAUSE_PULLS]:
        e = item.entry
        pulls.append(
            CausePull(
                pr_number=e.pr_number,
                pr_url=outside_text(e.pr_url, 300),
                title=outside_text(e.title),
                kind=e.kind.value,
                state=e.state.value,
                ticket_id=e.ticket_id,
                files=[outside_text(f, 300) for f in item.files[:CAUSE_PULLS]],
            )
        )
    return pulls


def _fix_ticket(store: Store, cause: Cause) -> FixTicketView | None:
    ticket = None if cause.fix_ticket_id is None else store.get_ticket(cause.fix_ticket_id)
    if ticket is None:
        return None
    return FixTicketView(
        id=ticket.id,
        title=outside_text(ticket.title),
        state=ticket.state.value,
        external_ref=ticket.external_ref,
    )


def show_cause(store: Store, cause_id: int) -> CauseDetail:
    """One cause: its commits, the pull requests merged in its range, its newest runs and its
    current fix ticket."""
    cause = _known_cause(store, cause_id)
    runs = merger_store.cause_runs(store, cause_id, CAUSE_RUNS)
    detail = CauseDetail.model_validate(
        {
            **_cause_line(cause),
            "signature": _terminal_safe(cause.signature) or "",
            "green_sha": cause.green_sha,
            "red_sha": cause.red_sha,
            "culprit_sha": cause.culprit_sha,
            "pulls": _cause_pulls(store, cause, runs),
            "runs": [_run_line(r) for r in runs],
            "fix_ticket": _fix_ticket(store, cause),
        }
    )
    return redact_model(detail)


def _retry_refusal(config: TorcaConfig, store: Store, cause: Cause) -> str | None:
    """Why no fix ticket can be made for ``cause`` now, with how to go on; None: it can."""
    project = cause.project
    settings = config.merger_of(project)
    close = f"or close the cause once it is dealt with: torca merger close {cause.id}"
    if not settings.enabled:
        return (
            f"the merger of {project!r} is off: it makes no fix ticket. Switch it on"
            f" ([projects.{project}.merger] enabled = true), {close}"
        )
    if settings.dry_run:
        return (
            f"the merger of {project!r} is in a dry run: it makes no fix ticket. Set"
            f" dry_run = false, {close}"
        )
    if _is_paused(store, project):
        return (
            f"the merger of {project!r} is paused: it makes no fix ticket. Resume it first"
            f" (torca merger resume {project}), {close}"
        )
    return None


def _moved_on(cause_id: int) -> ControlError:
    return ControlError(
        f"cause {cause_id} changed while you ran this (a merger pass ran); nothing was done."
        f" Look at torca merger cause {cause_id} and run it again if it is still needed"
    )


def retry_cause(config: TorcaConfig, store: Store, cause_id: int) -> CauseChange:
    """One more fix attempt of a cause that needs a person
    (:func:`torca.core.merger_causes.retry`). Refused for a project whose merger is off, in a dry
    run or paused, and for a cause that does not need a person."""
    cause = _known_cause(store, cause_id)
    check_project(config, cause.project)
    if cause.state is CauseState.NEEDS_YOU:
        refusal = _retry_refusal(config, store, cause)
        if refusal is not None:
            raise ControlError(refusal)
    try:
        done = merger_causes.retry(config, store, cause.project, cause_id, by=BY_PERSON)
    except merger_causes.CauseError as error:
        raise ControlError(f"{error} (see torca merger cause {cause_id})") from None
    except merger_store.StaleRowError:
        raise _moved_on(cause_id) from None
    return _cause_change(store, done, changed=True)


def close_cause(store: Store, cause_id: int, *, reason: str = "") -> CauseChange:
    """Close a cause as dealt with by a person (:func:`torca.core.merger_causes.close_by_person`);
    a closed one stays as it is."""
    cause = _known_cause(store, cause_id)
    was_open = cause.state is not CauseState.CLOSED
    try:
        done = merger_causes.close_by_person(
            store, cause.project, cause_id, by=BY_PERSON, reason=outside_text(reason, 300)
        )
    except merger_store.StaleRowError:
        raise _moved_on(cause_id) from None
    return _cause_change(store, done, changed=was_open)


def _cause_change(store: Store, done: Cause, *, changed: bool) -> CauseChange:
    return redact_model(
        CauseChange(
            changed=changed,
            cause=CauseLine.model_validate(_cause_line(done)),
            fix_ticket=_fix_ticket(store, done),
        )
    )
