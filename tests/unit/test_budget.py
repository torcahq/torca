"""Budget usage per queue and window (M2-E2-S2a, SPEC §4.8; LEAN-QUEUE-CONTROLS)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from torca.budget import BudgetLimit, BudgetUsage, reached, resumes_at, usage, window_bounds
from torca.core.report import FINISHED_EVENT
from torca.store import Event

BERLIN = "Europe/Berlin"
_ids = count(1)


def _of(project: str):
    return lambda event: event.data["project"] == project


def _finished(
    ts: datetime,
    project: str = "app",
    outcome: str = "success",
    decided: str | None = None,
    cost: float | None = 0.5,
    type_: str = FINISHED_EVENT,
) -> Event:
    data: dict[str, Any] = {
        "outcome": outcome,
        "decided": decided or outcome,
        "project": project,
        "cost_usd": cost,
    }
    n = next(_ids)
    return Event(n, ts, type_, f"t-{n}:r1", n, f"report:t-{n}:r1", data)


def _berlin(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=ZoneInfo(BERLIN))


def test_usage_windows_tz() -> None:
    now = _berlin(2026, 3, 10, 12, 0)
    start, end = window_bounds(now, "day", BERLIN)
    assert (start, end) == (_berlin(2026, 3, 10), _berlin(2026, 3, 11))
    # Local midnight in Berlin (winter) is 23:00 UTC the day before.
    assert start.astimezone(UTC) == datetime(2026, 3, 9, 23, 0, tzinfo=UTC)

    limit = BudgetLimit("queue:q_app", "day", max_jobs=5, max_usd=None, name="app")
    events = [
        _finished(datetime(2026, 3, 9, 22, 59, tzinfo=UTC)),  # 23:59 Berlin, the day before
        _finished(datetime(2026, 3, 9, 23, 0, tzinfo=UTC)),  # 00:00 Berlin: counts
        _finished(datetime(2026, 3, 10, 22, 59, tzinfo=UTC)),  # 23:59 Berlin: counts
        _finished(datetime(2026, 3, 10, 23, 0, tzinfo=UTC)),  # next day
    ]
    assert usage(events, limit, now, BERLIN, 0.0, in_scope=_of("app")).jobs == 2

    # The month: from the first at local midnight to the first of the next month.
    month = BudgetLimit("queue:q_app", "month", max_jobs=None, max_usd=None, name="app")
    start, end = window_bounds(_berlin(2026, 12, 31, 23, 30), "month", BERLIN)
    assert (start, end) == (_berlin(2026, 12, 1), _berlin(2027, 1, 1))
    events = [
        _finished(datetime(2026, 11, 30, 22, 59, tzinfo=UTC)),  # Nov 30, 23:59 Berlin
        _finished(datetime(2026, 11, 30, 23, 0, tzinfo=UTC)),  # Dec 1, 00:00 Berlin
        _finished(datetime(2026, 12, 31, 22, 59, tzinfo=UTC)),  # Dec 31, 23:59 Berlin
        _finished(datetime(2026, 12, 31, 23, 0, tzinfo=UTC)),  # Jan 1 Berlin
    ]
    # `now` given in UTC is read in the budget's time zone: Jan 1 in Berlin already.
    used = usage(
        events, month, datetime(2026, 12, 31, 23, 30, tzinfo=UTC), BERLIN, 0.0, in_scope=_of("app")
    )
    assert used.window_start == _berlin(2027, 1, 1)
    assert used.jobs == 1
    used = usage(
        events, month, datetime(2026, 12, 15, tzinfo=UTC), BERLIN, 0.0, in_scope=_of("app")
    )
    assert used.jobs == 2


def test_dst_day() -> None:
    # Berlin springs forward on 2026-03-29 (23 h) and falls back on 2026-10-25 (25 h).
    for day, hours in ((29, 23), (30, 24)):
        start, end = window_bounds(_berlin(2026, 3, day, 12), "day", BERLIN)
        assert (start.hour, end.hour) == (0, 0)
        assert end.astimezone(UTC) - start.astimezone(UTC) == timedelta(hours=hours)
    start, end = window_bounds(_berlin(2026, 10, 25, 12), "day", BERLIN)
    assert end.astimezone(UTC) - start.astimezone(UTC) == timedelta(hours=25)

    limit = BudgetLimit("queue:q_app", "day", max_jobs=None, max_usd=None, name="app")
    events = [
        _finished(datetime(2026, 10, 24, 22, 0, tzinfo=UTC)),  # 00:00 Berlin (CEST)
        _finished(datetime(2026, 10, 25, 22, 59, tzinfo=UTC)),  # 23:59 Berlin (CET)
        _finished(datetime(2026, 10, 25, 23, 0, tzinfo=UTC)),  # Oct 26
    ]
    assert (
        usage(events, limit, _berlin(2026, 10, 25, 2, 30), BERLIN, 0.0, in_scope=_of("app")).jobs
        == 2
    )

    # A zone whose clocks skip midnight: the day starts at 01:00 local time.
    start, _ = window_bounds(datetime(2026, 9, 6, 12, tzinfo=UTC), "day", "America/Santiago")
    assert start.astimezone(UTC) == datetime(2026, 9, 6, 4, tzinfo=UTC)
    assert (start.day, start.hour) == (6, 1)


def test_assumed_cost_for_subscription() -> None:
    now = datetime(2026, 5, 4, 12, tzinfo=UTC)
    limit = BudgetLimit("queue:q_app", "day", max_jobs=None, max_usd=1.0, name="app")
    events = [
        _finished(now - timedelta(hours=1), cost=None),
        _finished(now - timedelta(hours=2), cost=None),
        _finished(now - timedelta(hours=3), cost=0.25),
    ]
    used = usage(events, limit, now, "UTC", assumed_cost_usd=0.4, in_scope=_of("app"))
    assert used.jobs == 3
    assert used.usd == pytest.approx(1.05)
    assert reached(used) == "queue app is over its day budget"
    assert usage(
        events, limit, now, "UTC", assumed_cost_usd=0.0, in_scope=_of("app")
    ).usd == pytest.approx(0.25)


def test_declined_runs_not_counted() -> None:
    now = datetime(2026, 5, 4, 12, tzinfo=UTC)
    limit = BudgetLimit("queue:q_app", "day", max_jobs=10, max_usd=None, name="app")
    events = [
        _finished(now, outcome="success"),
        _finished(now, outcome="declined"),
        _finished(now, outcome="cancelled"),
        _finished(now, outcome="task_failed"),
        _finished(now, outcome="success", decided="declined"),
        _finished(now, type_="job.started"),
    ]
    used = usage(events, limit, now, "UTC", assumed_cost_usd=1.0, in_scope=_of("app"))
    assert used.jobs == 2
    assert used.usd == pytest.approx(1.0)


def test_reason_text() -> None:
    now = _berlin(2026, 5, 4, 12)
    day = BudgetLimit("queue:q_app", "day", max_jobs=2, max_usd=None, name="app")
    events = [_finished(now), _finished(now)]
    used = usage(events, day, now, BERLIN, 0.0, in_scope=_of("app"))
    assert reached(used) == "queue app is over its day budget"
    assert resumes_at(used) == _berlin(2026, 5, 5)
    assert reached(usage(events[:1], day, now, BERLIN, 0.0, in_scope=_of("app"))) is None

    month = BudgetLimit("all", "month", max_jobs=None, max_usd=1.0)
    used = usage(events, month, now, BERLIN, 0.0, in_scope=_of("app"))
    assert reached(used) == "budget: all 1.00/1.00 usd this month"
    assert resumes_at(used) == _berlin(2026, 6, 1)

    # Both caps reached: the job cap is named.
    both = BudgetLimit("queue:q_app", "month", max_jobs=1, max_usd=0.1, name="app")
    assert reached(usage(events, both, now, BERLIN, 0.0, in_scope=_of("app"))) == (
        "queue app is over its month budget"
    )
    no_caps = BudgetLimit("all", "day", max_jobs=None, max_usd=None)
    assert reached(BudgetUsage(no_caps, 99, 99.0, now, now)) is None


def test_all_scope_counts_every_project() -> None:
    now = datetime(2026, 5, 4, 12, tzinfo=UTC)
    events = [_finished(now, project="app"), _finished(now, project="web"), _finished(now, "api")]
    every = BudgetLimit("all", "day", max_jobs=None, max_usd=None)
    assert usage(events, every, now, "UTC", 0.0).jobs == 3
    web = BudgetLimit("queue:q_web", "day", max_jobs=None, max_usd=None, name="web")
    assert usage(events, web, now, "UTC", 0.0, in_scope=_of("web")).jobs == 1


@pytest.mark.parametrize("scope", ["", "queue:", "app", "project:app"])
def test_bad_scope(scope: str) -> None:
    with pytest.raises(ValueError, match="scope"):
        BudgetLimit(scope, "day", max_jobs=1, max_usd=None)


def test_naive_now_rejected() -> None:
    with pytest.raises(ValueError, match="aware"):
        window_bounds(datetime(2026, 5, 4), "day", "UTC")


def test_a_queue_budget_needs_to_know_whose_events_are_its_own() -> None:
    limit = BudgetLimit("queue:q_app", "day", max_jobs=1, max_usd=None, name="app")
    with pytest.raises(ValueError, match="in_scope"):
        usage([], limit, datetime(2026, 5, 4, 12, tzinfo=UTC), "UTC", 0.0)
    assert limit.label == "queue:app"
    assert BudgetLimit("all", "day").label == "all"
