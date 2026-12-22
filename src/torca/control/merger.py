"""Pause, resume, hold and release for the merger (``docs/merger.md``).

These set the rows the reconcile step reads: a lane's ``paused`` flag, an entry's ``held`` state.
Each change is a row and an event in one transaction (:mod:`torca.merger_store`). The commands
that call them come later; until then they are the only way to set them.

:func:`test_now` queues a test run of the lane's head at once, without waiting for
``test_delay``; the next pass submits it.

A pause is not a pause of the pool: tickets keep being built, only the merger stops merging,
retargeting and asking for rebuilds.
"""

from __future__ import annotations

from dataclasses import replace

from torca import merger_store
from torca.config.schema import MergerConfig
from torca.control import ControlError, NotFound
from torca.core.merger_runs import ACTIVE, TESTS, next_tries, queue_run, run_job_key
from torca.merger_model import EntryState, LaneState, MergerEventType, RunKind, RunState
from torca.merger_store import Entry, Lane, MergerEvent, Run
from torca.store import Store

__all__ = ["hold", "pause", "release", "resume", "test_now"]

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


def release(store: Store, project: str, pr_number: int, *, by: str) -> Entry:
    """Let a held pull request be merged again (it waits; the next pass judges it)."""
    entry = _entry(store, project, pr_number)
    if entry.state is not EntryState.HELD:
        return entry
    changed = replace(entry, state=EntryState.WAITING, reason="", held_by=None, held_at=None)
    event = MergerEvent(MergerEventType.RELEASED, _stamp(store), {"by": by})
    return merger_store.save_entry(store, changed, event).row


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
