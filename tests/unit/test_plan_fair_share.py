"""``plan()``: the share between queues, running caps and urgent tickets (SPEC §8.4 step 4).

Each project here has a queue of its own (same name, its weight and limit): the layout the upgrade
to one rule makes from the fair share over projects, which this table was written for."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tests.unit.test_plan import INTERVAL, NOW, cand, host, ref
from torca.plan import Candidate, Plan, PlanInputs, PlanQueue, plan


def run(
    candidates: list[Candidate],
    *,
    slots: int = 100,
    cap: int = 100,
    weights: dict[str, int] | None = None,
    max_running: dict[str, int | None] | None = None,
    running_by_project: dict[str, int] | None = None,
    **fair: Any,
) -> Plan:
    weights, caps, running = weights or {}, max_running or {}, running_by_project or {}
    names = {c.spec.project for c in candidates} | set(running)
    queues = {
        f"q_{n}": PlanQueue(id=f"q_{n}", name=n, weight=weights.get(n, 1), max_running=caps.get(n))
        for n in names
    }
    candidates = [replace(c, queue=f"q_{c.spec.project}") for c in candidates]
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=[],
            pauses=[],
            unstarted_by_route={},
            host_reports=[host(limit=slots)],
            now=NOW,
            lookahead=0,
            max_claims_per_pass=cap,
            report_interval_s=INTERVAL,
            queues=queues,
            running_by_project=running,
            running_by_queue={f"q_{n}": k for n, k in running.items()},
            **fair,
        )
    )


def tickets(project: str, n: int, *, start: int = 0, priority: int = 50) -> list[Candidate]:
    """``n`` tickets of ``project``, ids ``<project>-<i>``, ages ``start + i`` minutes."""
    return [
        cand(f"{project}-{i}", project=project, age_min=start + i, priority=priority)
        for i in range(n)
    ]


def projects(p: Plan) -> list[str]:
    return [c.spec.project for c in p.selected]


# (name, candidates per project, weights, running, slots, expected selection by project)
TABLE: list[tuple[str, dict[str, int], dict[str, int], dict[str, int], int, str]] = [
    ("equal weights alternate", {"a": 4, "b": 4}, {"a": 1, "b": 1}, {}, 4, "abab"),
    ("2:1 weights", {"a": 6, "b": 6}, {"a": 2, "b": 1}, {}, 6, "abaaba"),
    ("running counts", {"a": 4, "b": 4}, {"a": 1, "b": 1}, {"a": 2}, 3, "bba"),
    ("weight beats running", {"a": 4, "b": 4}, {"a": 3, "b": 1}, {"a": 2, "b": 1}, 3, "aab"),
    ("lone project gets all", {"a": 3}, {"a": 1, "b": 5}, {}, 3, "aaa"),
    ("unlisted project weighs 1", {"a": 4, "c": 4}, {"a": 1}, {}, 4, "acac"),
    ("three projects", {"a": 3, "b": 3, "c": 3}, {"a": 1, "b": 1, "c": 1}, {}, 6, "abcabc"),
]


@pytest.mark.parametrize(
    ("counts", "weights", "running", "slots", "expected"),
    [case[1:] for case in TABLE],
    ids=[case[0] for case in TABLE],
)
def test_weighted_fair_share_table(
    counts: dict[str, int],
    weights: dict[str, int],
    running: dict[str, int],
    slots: int,
    expected: str,
) -> None:
    # Project "a" is older everywhere, so the plain order would take only "a".
    candidates: list[Candidate] = []
    for offset, (project, n) in enumerate(counts.items()):
        candidates += tickets(project, n, start=100 * offset)
    p = run(candidates, slots=slots, weights=weights, running_by_project=running)
    assert "".join(projects(p)) == expected
    # Within a project the priority order is kept.
    for project in counts:
        ids = [c.item.ref.id for c in p.selected if c.spec.project == project]
        assert ids == sorted(ids, key=lambda i: int(i.split("-")[1]))
    # A ticket left out while another project's newer ticket was taken says why.
    for c in candidates:
        if c.item.ref not in {x.item.ref for x in p.selected}:
            assert p.waiting[c.item.ref] in {
                "look-ahead full",
                *(f"behind queue {q}" for q in counts),
            }


def test_passed_over_reason_names_the_behind_queue() -> None:
    p = run(tickets("a", 3) + tickets("b", 3, start=100), slots=2, weights={"a": 1, "b": 1})
    assert projects(p) == ["a", "b"]
    assert p.waiting[ref("a-1")] == "behind queue b"
    assert p.waiting[ref("b-1")] == "look-ahead full"


def test_urgent_taken_first() -> None:
    candidates = [
        *tickets("a", 3),
        *tickets("b", 2, start=100),
        cand("b-urgent", project="b", age_min=500, priority=95),
        cand("b-top", project="b", age_min=600, priority=100),
    ]
    p = run(
        candidates,
        slots=4,
        weights={"a": 1, "b": 1},
        running_by_project={"b": 5},
        urgent_priority=90,
    )
    ids = [c.item.ref.id for c in p.selected]
    assert ids[:2] == ["b-top", "b-urgent"]
    # "b" is far ahead after its urgent tickets, so the rest goes to "a".
    assert ids[2:] == ["a-0", "a-1"]
    assert p.waiting[ref("b-0")] == "look-ahead full"


def test_max_running_reason() -> None:
    p = run(
        tickets("a", 4) + tickets("b", 1, start=100),
        weights={"a": 1, "b": 1},
        running_by_project={"a": 1},
        max_running={"a": 2, "b": None},
    )
    assert sorted(c.item.ref.id for c in p.selected) == ["a-0", "b-0"]
    assert p.waiting[ref("a-1")] == "queue a is at its limit of 2"
    assert p.waiting[ref("a-3")] == "queue a is at its limit of 2"


def test_max_running_applies_to_urgent_tickets() -> None:
    p = run(
        [cand("u", project="a", priority=100)],
        weights={"a": 1},
        running_by_project={"a": 1},
        max_running={"a": 1},
        urgent_priority=100,
    )
    assert p.selected == []
    assert p.waiting[ref("u")] == "queue a is at its limit of 1"


def test_max_running_total() -> None:
    p = run(
        tickets("a", 3) + tickets("b", 3, start=100),
        weights={"a": 1, "b": 1},
        running_by_project={"a": 1, "b": 1},
        max_running_total=4,
    )
    assert projects(p) == ["a", "b"]
    assert p.waiting[ref("a-1")] == "pool at max_running_total 4"
    assert p.waiting[ref("b-2")] == "pool at max_running_total 4"


def test_capacity_and_pause_checks_run_first() -> None:
    p = run(
        tickets("a", 2),
        slots=1,
        weights={"a": 1},
        running_by_project={"a": 1},
        max_running={"a": 1},
    )
    # A free slot lets the candidate reach the cap check; no free slot names the slot instead.
    assert p.waiting[ref("a-0")] == "queue a is at its limit of 1"
    full = run(tickets("a", 2), slots=0, weights={"a": 1}, max_running={"a": 1})
    assert full.waiting[ref("a-0")] == "look-ahead full"


@settings(max_examples=200, deadline=None)
@given(
    counts=st.dictionaries(st.sampled_from("abcd"), st.integers(0, 6), min_size=1),
    weights=st.dictionaries(st.sampled_from("abcd"), st.integers(1, 4)),
    running=st.dictionaries(st.sampled_from("abcd"), st.integers(0, 4)),
    caps=st.dictionaries(st.sampled_from("abcd"), st.none() | st.integers(1, 5)),
    total=st.none() | st.integers(1, 12),
    slots=st.integers(0, 12),
    urgent=st.none() | st.integers(40, 100),
    priorities=st.lists(st.sampled_from([10, 50, 95]), min_size=24, max_size=24),
)
def test_share_never_exceeds_max_running(
    counts: dict[str, int],
    weights: dict[str, int],
    running: dict[str, int],
    caps: dict[str, int | None],
    total: int | None,
    slots: int,
    urgent: int | None,
    priorities: list[int],
) -> None:
    candidates = [
        cand(f"{p}-{i}", project=p, age_min=i, priority=priorities[(ord(p) * 6 + i) % 24])
        for p, n in counts.items()
        for i in range(n)
    ]
    p = run(
        candidates,
        slots=slots,
        weights=weights,
        running_by_project=running,
        max_running=caps,
        max_running_total=total,
        urgent_priority=urgent,
    )
    taken = Counter(projects(p))
    for project, n in taken.items():
        cap = caps.get(project)
        if cap is not None:
            assert running.get(project, 0) + n <= max(cap, running.get(project, 0))
    if total is not None:
        assert sum(taken.values()) <= max(0, total - sum(running.values()))
    assert len(p.selected) <= slots
    # Every candidate is either selected or has a reason.
    assert {c.item.ref for c in candidates} == {c.item.ref for c in p.selected} | set(p.waiting)


def test_a_tie_goes_to_the_heavier_queue() -> None:
    # Both have a load of 1; "a" is older, which decides only between equal weights.
    candidates = tickets("a", 2, start=0) + tickets("b", 2, start=100)
    p = run(candidates, slots=1, weights={"a": 1, "b": 2}, running_by_project={"a": 1, "b": 2})
    assert projects(p) == ["b"]
    p = run(candidates, slots=1, weights={"a": 2, "b": 2}, running_by_project={"a": 1, "b": 1})
    assert projects(p) == ["a"]
