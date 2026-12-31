"""Item and job state machines (SPEC §4.6, §4.7): listed edges pass, every other pair raises."""

from itertools import product

import pytest

from torca.model import (
    ITEM_TRANSITIONS,
    JOB_TRANSITIONS,
    LANDED_TRANSITION,
    InvalidTransition,
    ItemState,
    JobPhase,
    check_item_transition,
    check_job_transition,
)

S = ItemState
P = JobPhase

# Written out from SPEC §4.6 (no T0 and T12), plus `held` (§5.1b), the internal `retry` hold
# between the two halves of T7, and T17 (`blocked → done` and `ready → done` with proof that the
# work landed).
ITEM_EDGES = {
    (S.READY, S.CLAIMED): {"T1"},
    (S.RETRY, S.CLAIMED): {"T1"},
    (S.CLAIMED, S.RUNNING): {"T2"},
    (S.CLAIMED, S.READY): {"T3"},
    (S.RUNNING, S.IN_REVIEW): {"T4"},
    (S.RUNNING, S.DONE): {"T5"},
    (S.RUNNING, S.READY): {"T6"},
    (S.RUNNING, S.CLAIMED): {"T7"},
    (S.RUNNING, S.RETRY): {"T7"},
    (S.RUNNING, S.BLOCKED): {"T8"},
    (S.IN_REVIEW, S.DONE): {"T9"},
    (S.IN_REVIEW, S.BLOCKED): {"T10"},
    (S.BLOCKED, S.READY): {"T11"},
    (S.READY, S.BLOCKED): {"T18"},
    (S.READY, S.CANCELLED): {"T13"},
    (S.CLAIMED, S.CANCELLED): {"T13"},
    (S.RUNNING, S.CANCELLED): {"T13"},
    (S.RETRY, S.CANCELLED): {"T13"},
    (S.IN_REVIEW, S.CANCELLED): {"T13"},
    (S.BLOCKED, S.CANCELLED): {"T13"},
    (S.CANCELLED, S.READY): {"T14"},
    (S.BLOCKED, S.DONE): {"T17"},
    (S.READY, S.DONE): {"T17"},
    (S.HELD, S.CANCELLED): {"T13"},
    (S.HELD, S.READY): {"T15"},
    (S.READY, S.HELD): {"T16"},
}

JOB_EDGES = {
    (P.SUBMITTED, P.ACCEPTED): {"J1"},
    (P.SUBMITTED, P.SUBMITTED): {"J2"},
    (P.SUBMITTED, P.LOST): {"J3"},
    (P.ACCEPTED, P.PREPARING): {"J4"},
    (P.PREPARING, P.AGENT_RUNNING): {"J5"},
    (P.AGENT_RUNNING, P.VERIFYING): {"J6"},
    (P.VERIFYING, P.PUBLISHING): {"J7"},
    (P.PUBLISHING, P.REPORTED): {"J8", "J9"},
    (P.PREPARING, P.REPORTED): {"J9"},
    (P.AGENT_RUNNING, P.REPORTED): {"J9"},
    (P.VERIFYING, P.REPORTED): {"J9"},
    (P.ACCEPTED, P.LOST): {"J10"},
    (P.PREPARING, P.LOST): {"J10"},
    (P.AGENT_RUNNING, P.LOST): {"J10"},
    (P.VERIFYING, P.LOST): {"J10"},
    (P.PUBLISHING, P.LOST): {"J10"},
    (P.LOST, P.REPORTED): {"J11"},
}


@pytest.mark.parametrize(("src", "dst"), list(product(ItemState, ItemState)))
def test_item_transitions(src: ItemState, dst: ItemState) -> None:
    if (src, dst) in ITEM_EDGES:
        rows = check_item_transition(src, dst)
        assert {r.id for r in rows} == ITEM_EDGES[(src, dst)]
        assert all((r.src, r.dst) == (src, dst) for r in rows)
    else:
        with pytest.raises(InvalidTransition) as err:
            check_item_transition(src, dst)
        assert (err.value.src, err.value.dst) == (src, dst)


def test_item_table_matches_spec() -> None:
    assert {(r.src, r.dst) for r in ITEM_TRANSITIONS} == set(ITEM_EDGES)
    ids = {r.id for r in ITEM_TRANSITIONS}
    assert ids == {f"T{n}" for n in (*range(1, 12), 13, 14, 15, 16, 17, 18)}
    assert set(ItemState) == {
        S.HELD, S.READY, S.CLAIMED, S.RUNNING, S.IN_REVIEW, S.DONE, S.BLOCKED, S.CANCELLED, S.RETRY,
    }  # fmt: skip


def test_held_transitions() -> None:
    assert {(r.id, r.dst) for r in ITEM_TRANSITIONS if r.src is S.HELD} == {
        ("T15", S.READY),
        ("T13", S.CANCELLED),
    }
    # Only `torca ticket hold` makes a ticket held again, and only a ready one (not yet started).
    assert [(r.id, r.src) for r in ITEM_TRANSITIONS if r.dst is S.HELD] == [("T16", S.READY)]


def test_blocked_to_done_is_the_landing_edge_only() -> None:
    assert [(r.id, r.src) for r in ITEM_TRANSITIONS if r.dst is S.DONE] == [
        ("T5", S.RUNNING),
        ("T9", S.IN_REVIEW),
        (LANDED_TRANSITION, S.BLOCKED),
        (LANDED_TRANSITION, S.READY),
    ]
    assert LANDED_TRANSITION == "T17"
    (row,) = check_item_transition(S.BLOCKED, S.DONE)
    assert "already in the base branch" in row.trigger
    (row,) = check_item_transition(S.READY, S.DONE)
    assert "pull request of a rebuild" in row.trigger


def test_item_terminal_states() -> None:
    assert not [r for r in ITEM_TRANSITIONS if r.src is S.DONE]
    assert [r.dst for r in ITEM_TRANSITIONS if r.src is S.CANCELLED] == [S.READY]


@pytest.mark.parametrize(("src", "dst"), list(product(JobPhase, JobPhase)))
def test_job_transitions(src: JobPhase, dst: JobPhase) -> None:
    if (src, dst) in JOB_EDGES:
        rows = check_job_transition(src, dst)
        assert {r.id for r in rows} == JOB_EDGES[(src, dst)]
    else:
        with pytest.raises(InvalidTransition):
            check_job_transition(src, dst)


def test_job_table_matches_spec() -> None:
    assert {(r.src, r.dst) for r in JOB_TRANSITIONS} == set(JOB_EDGES)
    assert {r.id for r in JOB_TRANSITIONS} == {f"J{n}" for n in range(1, 12)}
    assert not [r for r in JOB_TRANSITIONS if r.src is P.REPORTED]


def test_check_accepts_plain_strings() -> None:
    check_item_transition("ready", "claimed")  # type: ignore[arg-type]
    with pytest.raises(InvalidTransition, match="no transition from 'done' to 'ready'"):
        check_item_transition("done", "ready")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="paused"):
        check_item_transition("paused", "ready")  # type: ignore[arg-type]
