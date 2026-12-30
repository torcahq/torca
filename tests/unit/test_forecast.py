"""The forecast runs ``plan()`` forward on a copy of the state (QUEUES-FORECAST)."""

from __future__ import annotations

import time
from dataclasses import replace
from datetime import timedelta
from typing import Any

from tests.unit.test_plan import INTERVAL, NOW, cand, host
from torca.contracts.hostreport import HostReport
from torca.forecast import Forecast, ForecastInputs, Job, forecast, usual_time
from torca.plan import Candidate, PlanInputs, PlanQueue, plan


def qs(by_project: dict[str, int]) -> dict[str, int]:
    """Running jobs per project as per queue: each project has a queue ``q_<project>``."""
    return {f"q_{p}": n for p, n in by_project.items()}


def inputs(candidates: list[Candidate], hosts: list[HostReport], **kw: Any) -> PlanInputs:
    shares = kw.pop("weights", None)
    if shares:  # a queue of its own for each project, as the upgrade makes them
        kw["queues"] = {
            f"q_{n}": PlanQueue(id=f"q_{n}", name=n, weight=w) for n, w in shares.items()
        }
        candidates = [replace(c, queue=f"q_{c.spec.project}") for c in candidates]
        kw["running_by_queue"] = qs(kw.get("running_by_project", {}))
    base: dict[str, Any] = {
        "candidates": candidates,
        "unmatched": [],
        "pauses": [],
        "unstarted_by_route": {},
        "host_reports": hosts,
        "now": NOW,
        "lookahead": 0,
        "max_claims_per_pass": 10,
        "report_interval_s": INTERVAL,
    }
    return PlanInputs(**{**base, **kw})


def running(project: str, host_name: str, minutes_ago: float) -> Job:
    return Job(
        project=project,
        route="default",
        runner="claude",
        queue=f"q_{project}",
        host=host_name,
        started_at=NOW - timedelta(minutes=minutes_ago),
    )


def ids(found: Forecast) -> list[str]:
    return [p.ref.id for p in found.placed]


def test_usual_time_falls_back_to_the_pool() -> None:
    assert usual_time("a", {"a": [60, 120, 600]}, []) == timedelta(seconds=120)
    assert usual_time("a", {"a": [60]}, [10, 20, 30, 40]) == timedelta(seconds=25)
    assert usual_time("a", {"a": [60]}, [10, 20]) is None
    # Only the last 20 runs count.
    assert usual_time("a", {"a": [1000] * 5 + [10] * 20}, []) == timedelta(seconds=10)


def test_first_positions_are_what_the_next_pass_starts() -> None:
    """Two hosts, three projects with weights: the tickets placed at the first expected end are
    those ``plan()`` really starts in the pass after that job ended."""
    hosts = [host("h1", limit=2, used=2), host("h2", limit=2, used=2)]
    jobs = [
        running("a", "h1", 50),  # a's usual time is 60 min: ends in 10 min
        running("a", "h1", 5),
        running("b", "h2", 15),  # b's usual time is 20 min: ends in 5 min
        running("c", "h2", 1),
    ]
    weights = {"a": 3, "b": 2, "c": 1}
    candidates = [cand(f"{p}{i}", project=p, age_min=i) for i in range(4) for p in "abc"]
    by_project = {"a": 2, "b": 1, "c": 1}
    base = inputs(candidates, hosts, weights=weights, running_by_project=by_project)
    candidates = list(base.candidates)  # each in the queue of its project
    durations = {"a": [3600.0] * 3, "b": [1200.0] * 3, "c": [7200.0] * 3}
    found = forecast(
        ForecastInputs(plan=base, running=jobs, durations=durations, pool_durations=[600.0] * 9)
    )

    first = [p for p in found.placed if p.eta_s == 300]
    assert [p.host for p in first] == ["h2"]
    # The real next pass, 5 minutes from now: b's job has ended and freed its slot on h2.
    later = replace(
        base,
        now=NOW + timedelta(minutes=5),
        host_reports=[
            hosts[0].model_copy(update={"ts": NOW + timedelta(minutes=5)}),
            host("h2", limit=2, used=1).model_copy(update={"ts": NOW + timedelta(minutes=5)}),
        ],
        running_by_project={"a": 2, "c": 1},
        running_by_queue=qs({"a": 2, "c": 1}),
    )
    really = plan(later)
    assert [c.item.ref for c in really.selected] == [p.ref for p in first]
    assert first[0].position == 1
    assert first[0].wave == 1

    # And the one after: a's old job ends on h1 at 10 minutes.
    second = [p for p in found.placed if p.eta_s == 600]
    started = {c.item.ref for c in really.selected}
    after = replace(
        later,
        candidates=[c for c in candidates if c.item.ref not in started],
        now=NOW + timedelta(minutes=10),
        host_reports=[
            host("h1", limit=2, used=1).model_copy(update={"ts": NOW + timedelta(minutes=10)}),
            host("h2", limit=2, used=2).model_copy(update={"ts": NOW + timedelta(minutes=10)}),
        ],
        running_by_project={"a": 1, "b": 1, "c": 1},
        running_by_queue=qs({"a": 1, "b": 1, "c": 1}),
    )
    assert [c.item.ref for c in plan(after).selected] == [p.ref for p in second]
    assert [p.host for p in second] == ["h1"]
    assert [p.position for p in found.placed] == list(range(1, len(found.placed) + 1))


def test_wave_and_eta_with_known_run_times() -> None:
    base = inputs([cand(f"t{i}", age_min=i) for i in range(3)], [host("h1", limit=1, used=1)])
    found = forecast(
        ForecastInputs(
            plan=base,
            running=[running("web", "h1", 5)],
            durations={"web": [600.0, 600.0, 600.0]},
            pool_durations=[600.0] * 3,
        )
    )
    assert ids(found) == ["t0", "t1", "t2"]
    assert [(p.wave, p.eta_s, p.host) for p in found.placed] == [
        (1, 300.0, "h1"),
        (2, 900.0, "h1"),
        (3, 1500.0, "h1"),
    ]
    assert found.timed
    assert not found.cut


def test_a_free_slot_now_is_wave_one() -> None:
    base = inputs([cand("t0"), cand("t1", age_min=1)], [host("h1", limit=1, used=0)])
    found = forecast(ForecastInputs(plan=base, pool_durations=[600.0] * 3))
    assert [(p.wave, p.eta_s) for p in found.placed] == [(1, 0.0), (2, 600.0)]


def test_too_little_history_gives_no_eta() -> None:
    base = inputs([cand(f"t{i}", age_min=i) for i in range(3)], [host("h1", limit=1, used=1)])
    found = forecast(
        ForecastInputs(
            plan=base,
            running=[running("web", "h1", 5)],
            durations={"web": [600.0, 600.0]},
            pool_durations=[600.0, 600.0],
        )
    )
    assert ids(found) == ["t0", "t1", "t2"]
    assert [(p.position, p.wave, p.eta_s) for p in found.placed] == [
        (1, 1, None),
        (2, 2, None),
        (3, 3, None),
    ]
    assert not found.timed


def test_a_job_past_its_usual_time_ends_in_a_minute() -> None:
    base = inputs([cand("t0")], [host("h1", limit=1, used=1)])
    found = forecast(
        ForecastInputs(
            plan=base,
            running=[running("web", "h1", 120)],
            durations={"web": [600.0] * 3},
            pool_durations=[600.0] * 3,
        )
    )
    assert [(p.wave, p.eta_s) for p in found.placed] == [(1, 60.0)]


def test_submitted_runs_start_first() -> None:
    base = inputs([cand("t0")], [host("h1", limit=1, used=1)])
    found = forecast(
        ForecastInputs(
            plan=base,
            running=[running("web", "h1", 5)],
            unstarted=[Job("web", "default", "claude")],
            durations={"web": [600.0] * 3},
            pool_durations=[600.0] * 3,
        )
    )
    # The submitted run takes the slot at 5 minutes; the ticket the one after it.
    assert [(p.wave, p.eta_s) for p in found.placed] == [(2, 900.0)]


def test_cut_at_200_tickets() -> None:
    candidates = [cand(f"t{i}", age_min=i) for i in range(250)]
    base = inputs(candidates, [host("h1", limit=16, used=0)])
    found = forecast(ForecastInputs(plan=base, pool_durations=[60.0] * 3))
    assert len(found.placed) == 200
    assert found.cut
    assert found.placed[-1].position == 200


def test_cut_at_four_hours() -> None:
    base = inputs([cand(f"t{i}", age_min=i) for i in range(10)], [host("h1", limit=1, used=1)])
    found = forecast(
        ForecastInputs(
            plan=base,
            running=[running("web", "h1", 0)],
            durations={"web": [3600.0] * 3},
            pool_durations=[3600.0] * 3,
        )
    )
    assert [p.eta_s for p in found.placed] == [3600.0, 7200.0, 10800.0, 14400.0]
    assert not found.cut
    assert found.horizon_s == 4 * 3600


def test_a_ticket_that_cannot_start_is_not_placed() -> None:
    base = inputs([cand("t0", route="gpu"), cand("t1", age_min=1)], [host("h1", limit=1)])
    found = forecast(ForecastInputs(plan=base, pool_durations=[600.0] * 3))
    assert ids(found) == ["t1"]


def test_200_tickets_and_16_slots_well_under_a_second() -> None:
    projects = ("a", "b", "c")
    candidates = [cand(f"t{i}", project=projects[i % 3], age_min=i) for i in range(200)]
    hosts = [host("h1", limit=8, used=8), host("h2", limit=8, used=8)]
    jobs = [running("a", f"h{1 + i % 2}", 3 * i) for i in range(16)]
    base = inputs(
        candidates,
        hosts,
        lookahead=2,
        max_claims_per_pass=5,
        weights={"a": 3, "b": 2, "c": 1},
        running_by_project={"a": 16},
        running_by_queue=qs({"a": 16}),
    )
    given = ForecastInputs(
        plan=base,
        running=jobs,
        durations={"a": [600.0] * 5, "b": [300.0] * 5},
        pool_durations=[600.0] * 20,
        horizon=timedelta(days=7),
    )
    started = time.perf_counter()
    found = forecast(given)
    took = time.perf_counter() - started
    assert len(found.placed) == 200
    assert took < 1.0, f"forecast took {took:.3f}s"
