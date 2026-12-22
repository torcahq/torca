"""The states of the merger (``docs/merger.md``) and the transitions allowed between them.

The merger keeps four kinds of rows in the Bridge store (:mod:`torca.merger_store`): a **lane** per
project (its base branch), an **entry** per pull request, a **run** per test run and a **cause**
per thing that broke the base. Each has a state name here and one table of allowed transitions,
as :mod:`torca.model` has for tickets and jobs. :mod:`torca.merger_store` checks every change of a
row's state against its table before it writes it.

A row is written with a new state only through an edge of its table; writing a row again with the
same state is not a transition and is always allowed. A new row starts in one of the states of
its ``*_STARTS``.

This module also holds the branches the merger never merges into (:func:`protected_branch`): they
are refused when the config is read and again by the function that merges.
"""

from __future__ import annotations

import fnmatch
from collections.abc import Iterable, Mapping
from enum import StrEnum
from types import MappingProxyType

from torca.model import InvalidTransition, Transition

__all__ = [
    "CAUSE_STARTS",
    "CAUSE_TRANSITIONS",
    "ENTRY_STARTS",
    "ENTRY_TRANSITIONS",
    "EVENT_PREFIX",
    "LANE_STARTS",
    "LANE_TRANSITIONS",
    "NEVER_MERGE_INTO",
    "RUN_STARTS",
    "RUN_TRANSITIONS",
    "CauseClosedAs",
    "CauseState",
    "EntryKind",
    "EntryState",
    "InvalidStart",
    "LaneState",
    "MergerEventType",
    "RunKind",
    "RunState",
    "check_cause_transition",
    "check_entry_transition",
    "check_lane_transition",
    "check_run_transition",
    "check_start",
    "dedup_key",
    "normalize_branch",
    "protected_branch",
]

#: The branches the merger never merges into. Config may add to this list, never take away.
NEVER_MERGE_INTO: tuple[str, ...] = ("main", "master", "production", "release/*")
#: Every merger event type is ``merger.<what>``.
EVENT_PREFIX = "merger."


def normalize_branch(branch: str) -> str:
    """``branch`` as the merger compares names: no spaces around it, no ``refs/heads/`` in
    front, case folded. For comparing only: git tells ``Main`` and ``main`` apart."""
    return branch.strip().casefold().removeprefix("refs/heads/")


def protected_branch(branch: str, extra: Iterable[str] = ()) -> str | None:
    """The pattern of :data:`NEVER_MERGE_INTO` (or of ``extra``) that ``branch`` matches, or None.

    A pattern is a branch name or a glob such as ``release/*``. Case, spaces around the name and
    ``refs/heads/`` in front do not matter: a doubtful name is refused, not merged into.
    """
    name = normalize_branch(branch)
    for pattern in (*NEVER_MERGE_INTO, *extra):
        if fnmatch.fnmatchcase(name, normalize_branch(pattern)):
            return pattern
    return None


# ----------------------------------------------------------------------------------- states


class LaneState(StrEnum):
    """A project's base branch, as the merger sees it."""

    GREEN = "green"
    UNTESTED = "untested"
    TESTING = "testing"
    RED = "red"
    BISECTING = "bisecting"
    FIXING = "fixing"
    NEEDS_YOU = "needs_you"


class EntryState(StrEnum):
    """One pull request."""

    WAITING = "waiting"
    READY = "ready"
    MERGING = "merging"
    MERGED = "merged"
    LANDED = "landed"
    CONFLICT = "conflict"
    CULPRIT = "culprit"
    REVERTED = "reverted"
    CLOSED = "closed"
    HELD = "held"


class EntryKind(StrEnum):
    """Who opened a pull request and why. ``foreign``: not a torca ticket's."""

    WORK = "work"
    FIX = "fix"
    REVERT = "revert"
    FOREIGN = "foreign"


class RunKind(StrEnum):
    """Why a test run runs."""

    HEAD = "head"
    RETEST = "retest"
    BISECT = "bisect"
    CONFIRM = "confirm"
    CANDIDATE = "candidate"
    PROOF = "proof"


class RunState(StrEnum):
    """One test run."""

    QUEUED = "queued"
    RUNNING = "running"
    PASSED = "passed"
    FAILED = "failed"
    FLAKY = "flaky"
    LOST = "lost"
    CANCELLED = "cancelled"


class CauseState(StrEnum):
    """One thing that broke the base branch."""

    OPEN = "open"
    BISECTING = "bisecting"
    FIXING = "fixing"
    REVERTING = "reverting"
    CLOSED = "closed"
    NEEDS_YOU = "needs_you"


class CauseClosedAs(StrEnum):
    """How a cause ended; set exactly when it is ``closed``."""

    FIXED = "fixed"
    REVERTED = "reverted"
    FLAKY = "flaky"
    PASSED_ON_RETEST = "passed_on_retest"
    BY_PERSON = "by_person"


class MergerEventType(StrEnum):
    """The ``<what>`` of the ``merger.<what>`` events."""

    SEEN = "seen"
    HEAD = "head"
    WAITING = "waiting"
    READY = "ready"
    MERGING = "merging"
    CLOSED = "closed"
    RETARGETED = "retargeted"
    MERGED = "merged"
    LANDED = "landed"
    MERGE_REFUSED = "merge_refused"
    CONFLICT = "conflict"
    BRANCH_DELETED = "branch_deleted"
    BRANCH_KEPT = "branch_kept"
    RUN_QUEUED = "run_queued"
    RUN_FINISHED = "run_finished"
    GREEN = "green"
    RED = "red"
    FLAKY = "flaky"
    CAUSE_OPENED = "cause_opened"
    CULPRIT_FOUND = "culprit_found"
    FIX_TICKET = "fix_ticket"
    REVERT_QUEUED = "revert_queued"
    CAUSE_CLOSED = "cause_closed"
    NEEDS_YOU = "needs_you"
    PAUSED = "paused"
    RESUMED = "resumed"
    HELD = "held"
    RELEASED = "released"
    RATE_LOW = "rate_low"
    PROMOTE_READY = "promote_ready"
    PROMOTED = "promoted"

    @property
    def type(self) -> str:
        """The event type as stored: ``merger.<what>``."""
        return f"{EVENT_PREFIX}{self.value}"


def dedup_key(project: str, subject: str, what: MergerEventType, discriminator: str) -> str:
    """``merger:<project>:<subject>:<what>:<discriminator>``: one event per change, ever."""
    return f"merger:{project}:{subject}:{what.value}:{discriminator}"


# ------------------------------------------------------------------------------ transitions

_L = LaneState
_LT = Transition[LaneState]

LANE_STARTS: frozenset[LaneState] = frozenset({_L.UNTESTED, _L.GREEN})
LANE_TRANSITIONS: tuple[Transition[LaneState], ...] = (
    _LT("L1", _L.GREEN, _L.UNTESTED, "the head moved since the passed run"),
    _LT("L2", _L.UNTESTED, _L.TESTING, "a head run is queued after test_delay"),
    _LT("L3", _L.UNTESTED, _L.GREEN, "the new head already has a passed run (a tested candidate)"),
    _LT("L4", _L.TESTING, _L.GREEN, "the head run passed"),
    _LT("L5", _L.TESTING, _L.RED, "the head run failed, retests included"),
    _LT("L6", _L.TESTING, _L.UNTESTED, "the head moved; the run no longer tests the head"),
    _LT("L7", _L.TESTING, _L.NEEDS_YOU, "the head run was lost too often"),
    _LT("L8", _L.RED, _L.BISECTING, "more than one merged PR in the range: look for the culprit"),
    _LT("L9", _L.RED, _L.FIXING, "one merged PR in the range: it is the culprit"),
    _LT("L10", _L.RED, _L.UNTESTED, "the head moved while red"),
    _LT("L11", _L.RED, _L.NEEDS_YOU, "the red commit has no PR the merger merged"),
    _LT("L12", _L.BISECTING, _L.FIXING, "the culprit is found"),
    _LT("L13", _L.BISECTING, _L.UNTESTED, "bisection found no culprit: the failure was flaky"),
    _LT("L14", _L.BISECTING, _L.NEEDS_YOU, "bisection cannot go on"),
    _LT("L15", _L.FIXING, _L.UNTESTED, "the fix or the revert merged"),
    _LT("L16", _L.FIXING, _L.NEEDS_YOU, "the fix attempts are used up"),
    _LT("L17", _L.NEEDS_YOU, _L.UNTESTED, "a person closed the cause or the head moved"),
    _LT("L18", _L.NEEDS_YOU, _L.GREEN, "a person marked the head green"),
)
"""Allowed lane transitions. ``paused`` is a flag beside the state, not a state."""

_E = EntryState
_ET = Transition[EntryState]

ENTRY_STARTS: frozenset[EntryState] = frozenset({_E.WAITING})
ENTRY_TRANSITIONS: tuple[Transition[EntryState], ...] = (
    _ET("E1", _E.WAITING, _E.READY, "every requirement is met in this pass"),
    _ET("E2", _E.READY, _E.WAITING, "a requirement is no longer met, or a new head commit"),
    _ET("E3", _E.READY, _E.MERGING, "the intent to merge is written before the call"),
    _ET("E4", _E.MERGING, _E.MERGED, "the merge call or the next read says it merged"),
    _ET("E5", _E.MERGING, _E.WAITING, "the merge was refused, or the head moved"),
    _ET("E6", _E.MERGING, _E.CONFLICT, "the merge was refused: it does not merge"),
    _ET("E7", _E.MERGED, _E.LANDED, "a passed run of a commit that contains its merge"),
    _ET("E8", _E.MERGED, _E.CULPRIT, "named as the breaking PR of a cause"),
    _ET("E9", _E.CULPRIT, _E.LANDED, "the cause closed: fixed forward"),
    _ET("E10", _E.CULPRIT, _E.REVERTED, "the cause closed: reverted"),
    _ET("E11", _E.WAITING, _E.CONFLICT, "GitHub says it does not merge"),
    _ET("E12", _E.CONFLICT, _E.WAITING, "a new head commit"),
    _ET("E13", _E.WAITING, _E.CLOSED, "closed without merge"),
    _ET("E13", _E.READY, _E.CLOSED, "closed without merge"),
    _ET("E13", _E.MERGING, _E.CLOSED, "closed without merge"),
    _ET("E13", _E.CONFLICT, _E.CLOSED, "closed without merge (superseded by a rebuild)"),
    _ET("E13", _E.HELD, _E.CLOSED, "closed without merge"),
    _ET("E14", _E.WAITING, _E.HELD, "a person holds it"),
    _ET("E14", _E.READY, _E.HELD, "a person holds it"),
    _ET("E14", _E.CONFLICT, _E.HELD, "a person holds it"),
    _ET("E15", _E.HELD, _E.WAITING, "a person releases it"),
    _ET("E16", _E.WAITING, _E.MERGED, "a person merged it on the forge"),
    _ET("E16", _E.READY, _E.MERGED, "a person merged it on the forge"),
    _ET("E16", _E.CONFLICT, _E.MERGED, "a person merged it on the forge"),
    _ET("E16", _E.HELD, _E.MERGED, "a person merged it on the forge"),
)
"""Allowed entry transitions. ``landed``, ``reverted`` and ``closed`` are final. The merger's own
merges pass through ``merging``; ``E16`` only records a merge a person made on the forge
(:mod:`torca.merger_store` refuses it for anything else), so the pull request is
tested, and can be named as a culprit, like any other."""

_R = RunState
_RT = Transition[RunState]

RUN_STARTS: frozenset[RunState] = frozenset({_R.QUEUED})
RUN_TRANSITIONS: tuple[Transition[RunState], ...] = (
    _RT("R1", _R.QUEUED, _R.RUNNING, "the job started"),
    _RT("R2", _R.RUNNING, _R.PASSED, "the test commands passed"),
    _RT("R2", _R.QUEUED, _R.PASSED, "the result came before the start"),
    _RT("R3", _R.RUNNING, _R.FAILED, "a test command failed"),
    _RT("R3", _R.QUEUED, _R.FAILED, "the result came before the start"),
    _RT("R4", _R.FAILED, _R.FLAKY, "a retest of the same commit passed"),
    _RT("R4", _R.RUNNING, _R.FLAKY, "this retest passed; an earlier run of the commit failed"),
    _RT("R4", _R.QUEUED, _R.FLAKY, "this retest passed; an earlier run of the commit failed"),
    _RT("R5", _R.QUEUED, _R.LOST, "ended without a verdict (declined, host lost, infra failure)"),
    _RT("R5", _R.RUNNING, _R.LOST, "ended without a verdict (declined, host lost, infra failure)"),
    _RT("R6", _R.QUEUED, _R.CANCELLED, "superseded, or a person cancelled it"),
    _RT("R6", _R.RUNNING, _R.CANCELLED, "superseded, or a person cancelled it"),
)
"""Allowed run transitions. A retest or a new try after ``lost`` is a new row (``tries`` + 1),
so ``failed → queued`` and ``lost → queued`` are not edges of one row. Pause cancels nothing."""

_C = CauseState
_CT = Transition[CauseState]

CAUSE_STARTS: frozenset[CauseState] = frozenset({_C.OPEN})
CAUSE_TRANSITIONS: tuple[Transition[CauseState], ...] = (
    _CT("C1", _C.OPEN, _C.BISECTING, "more than one merged PR in the range"),
    _CT("C2", _C.OPEN, _C.FIXING, "the culprit is known: a fix ticket"),
    _CT("C3", _C.OPEN, _C.REVERTING, "the culprit is known: a revert (on_red = revert)"),
    _CT("C2", _C.BISECTING, _C.FIXING, "the culprit is found: a fix ticket"),
    _CT("C3", _C.BISECTING, _C.REVERTING, "the culprit is found: a revert (on_red = revert)"),
    _CT("C4", _C.REVERTING, _C.FIXING, "the revert cannot be made: fix forward"),
    _CT("C5", _C.OPEN, _C.CLOSED, "passed on retest, or closed by a person"),
    _CT("C5", _C.BISECTING, _C.CLOSED, "no culprit: flaky, or closed by a person"),
    _CT("C5", _C.FIXING, _C.CLOSED, "the fix merged and a run passed, or closed by a person"),
    _CT("C5", _C.REVERTING, _C.CLOSED, "the revert merged and a run passed"),
    _CT("C5", _C.NEEDS_YOU, _C.CLOSED, "closed by a person"),
    _CT("C6", _C.OPEN, _C.NEEDS_YOU, "the merger cannot go on alone"),
    _CT("C6", _C.BISECTING, _C.NEEDS_YOU, "bisection cannot go on"),
    _CT("C6", _C.FIXING, _C.NEEDS_YOU, "max_fix_attempts used up"),
    _CT("C6", _C.REVERTING, _C.NEEDS_YOU, "the revert failed"),
    _CT("C7", _C.NEEDS_YOU, _C.FIXING, "a person asks for another fix"),
)
"""Allowed cause transitions. ``closed`` is final; a new fix attempt keeps ``fixing``."""


def _index[S: StrEnum](
    rows: tuple[Transition[S], ...],
) -> Mapping[tuple[S, S], tuple[Transition[S], ...]]:
    index: dict[tuple[S, S], tuple[Transition[S], ...]] = {}
    for row in rows:
        index[(row.src, row.dst)] = (*index.get((row.src, row.dst), ()), row)
    return MappingProxyType(index)


_LANE_INDEX = _index(LANE_TRANSITIONS)
_ENTRY_INDEX = _index(ENTRY_TRANSITIONS)
_RUN_INDEX = _index(RUN_TRANSITIONS)
_CAUSE_INDEX = _index(CAUSE_TRANSITIONS)


def _check[S: StrEnum](
    machine: str, index: Mapping[tuple[S, S], tuple[Transition[S], ...]], src: S, dst: S
) -> tuple[Transition[S], ...]:
    rows = index.get((src, dst))
    if rows is None:
        raise InvalidTransition(machine, src, dst)
    return rows


def check_lane_transition(src: LaneState, dst: LaneState) -> tuple[Transition[LaneState], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    return _check("merger lane", _LANE_INDEX, LaneState(src), LaneState(dst))


def check_entry_transition(src: EntryState, dst: EntryState) -> tuple[Transition[EntryState], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    return _check("merger entry", _ENTRY_INDEX, EntryState(src), EntryState(dst))


def check_run_transition(src: RunState, dst: RunState) -> tuple[Transition[RunState], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    return _check("merger run", _RUN_INDEX, RunState(src), RunState(dst))


def check_cause_transition(src: CauseState, dst: CauseState) -> tuple[Transition[CauseState], ...]:
    """Return the rows that allow ``src → dst``, or raise :class:`InvalidTransition`."""
    return _check("merger cause", _CAUSE_INDEX, CauseState(src), CauseState(dst))


class InvalidStart(ValueError):
    """A new row in a state that no row starts in."""


def check_start[S: StrEnum](machine: str, state: S, starts: frozenset[S]) -> None:
    """Raise :class:`InvalidStart` unless a new row may start in ``state``."""
    if state not in starts:
        allowed = ", ".join(sorted(s.value for s in starts))
        raise InvalidStart(f"{machine}: a new row starts in {allowed}, not {state.value!r}")
