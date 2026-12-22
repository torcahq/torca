"""Numbers about the merger, read from its rows and events (``docs/merger.md``): what
``torca merger status`` shows and what ``torca metrics`` exports. Reads only.

Every number on the screen comes with its period and its sample (:class:`Stat`): a median of
two pull requests is not a median of two hundred.
"""

from __future__ import annotations

import statistics
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from torca import merger_store
from torca.core.merger import RED_STATES
from torca.merger_model import LaneState, RunState
from torca.merger_store import Entry, Run
from torca.store import Store

__all__ = [
    "DAY",
    "LaneChange",
    "Stat",
    "lane_changes",
    "merged_with_proof",
    "red_periods",
    "red_seconds",
    "red_time",
    "red_total",
    "test_runs",
    "wait_to_merge",
]

DAY = timedelta(hours=24)
"""The period of the numbers on the screen."""


@dataclass(frozen=True, slots=True)
class LaneChange:
    """One write of a lane: when, and the state it had after it."""

    at: datetime
    state: str


@dataclass(frozen=True, slots=True)
class Stat:
    """One number over a period, with the size of its sample."""

    text: str
    """The number in words, e.g. ``"median wait ready → merged 4m (24 h, 7 PRs)"``."""
    value: float | None
    n: int


def _key_range(prefix: str) -> tuple[str, str]:
    """``[low, high)`` of the dedup keys that start with ``prefix`` (it ends with ``:``)."""
    return prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1)


_LANE_STATES = tuple(s.value for s in LaneState)
_RED = tuple(sorted(s.value for s in RED_STATES))
_CHANGES = (
    "SELECT id, ts, json_extract(data_json, '$.state') AS state FROM events"  # noqa: S608 - placeholders only
    " WHERE dedup_key >= ? AND dedup_key < ?"
    f" AND json_extract(data_json, '$.state') IN ({', '.join('?' for _ in _LANE_STATES)})"
)


def _changes_of(project: str) -> tuple[str, ...]:
    return (*_key_range(f"merger:{project}:lane:"), *_LANE_STATES)


def lane_changes(store: Store, project: str, since: datetime) -> list[LaneChange]:
    """The states the lane of ``project`` went through since ``since``, oldest first, after the
    one it was in then (from its events)."""
    at = merger_store.stamp(since)
    key = _changes_of(project)
    with store.read() as db:
        before = db.execute(
            f"{_CHANGES} AND ts < ? ORDER BY id DESC LIMIT 1", (*key, at)
        ).fetchall()
        after = db.execute(f"{_CHANGES} AND ts >= ? ORDER BY id", (*key, at)).fetchall()
    return [
        LaneChange(datetime.fromisoformat(row["ts"]), str(row["state"]))
        for row in (*before, *after)
    ]


def red_total(store: Store, project: str, now: datetime) -> float:
    """The seconds the lane of ``project`` was ever red, summed by the store."""
    marks = ", ".join("?" for _ in _RED)
    with store.read() as db:
        row = db.execute(
            "SELECT SUM((julianday(until) - julianday(ts)) * 86400.0) AS seconds FROM"  # noqa: S608 - fixed text, placeholders only
            f" (SELECT ts, state, LEAD(ts, 1, ?) OVER (ORDER BY id) AS until FROM ({_CHANGES}))"
            f" WHERE state IN ({marks})",
            (merger_store.stamp(now), *_changes_of(project), *_RED),
        ).fetchone()
    return max(round(float(row["seconds"] or 0.0), 2), 0.0)


def red_periods(
    changes: Sequence[LaneChange], now: datetime, since: datetime | None = None
) -> list[tuple[datetime, datetime]]:
    """The periods the lane was red (red, bisecting or fixing), cut to ``[since, now]``."""
    red = {s.value for s in RED_STATES}
    periods: list[tuple[datetime, datetime]] = []
    start: datetime | None = None
    for change in changes:
        if change.state in red and start is None:
            start = change.at
        elif change.state not in red and start is not None:
            periods.append((start, change.at))
            start = None
    if start is not None:
        periods.append((start, now))
    if since is None:
        return periods
    return [(max(a, since), b) for a, b in periods if b > since]


def red_seconds(periods: Iterable[tuple[datetime, datetime]]) -> float:
    return sum((b - a).total_seconds() for a, b in periods)


def _duration(seconds: float) -> str:
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"


def _plural(n: int, word: str) -> str:
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


def wait_to_merge(entries: Iterable[Entry], now: datetime) -> Stat:
    """Median time from ``ready`` to ``merged`` of the pull requests merged in the last day."""
    waits = [
        (e.merged_at - e.ready_at).total_seconds()
        for e in entries
        if e.merged_at is not None and e.ready_at is not None and e.merged_at >= now - DAY
    ]
    value = statistics.median(waits) if waits else None
    shown = "-" if value is None else _duration(value)
    sample = _plural(len(waits), "PR")
    return Stat(f"median wait ready → merged {shown} (24 h, {sample})", value, len(waits))


def red_time(periods: Sequence[tuple[datetime, datetime]]) -> Stat:
    """Time red in the last day (``periods`` already cut to it)."""
    seconds = red_seconds(periods)
    sample = _plural(len(periods), "red period")
    return Stat(f"red {_duration(seconds)} (24 h, {sample})", seconds, len(periods))


def test_runs(runs: Iterable[Run], now: datetime) -> Stat:
    """The test runs that finished in the last day, and how many failed or were flaky."""
    done = [r for r in runs if r.finished_at is not None and r.finished_at >= now - DAY]
    failed = sum(r.state is RunState.FAILED for r in done)
    flaky = sum(r.state is RunState.FLAKY for r in done)
    text = f"test runs {len(done)} (24 h, {failed} failed, {flaky} flaky)"
    return Stat(text, float(len(done)), len(done))


def merged_with_proof(entries: Iterable[Entry], now: datetime) -> Stat:
    """Of the pull requests merged in the last day, how many had a test proof of their head."""
    merged = [e for e in entries if e.merged_at is not None and e.merged_at >= now - DAY]
    proved = sum(e.proof is not None for e in merged)
    text = f"merged with proof {proved} of {len(merged)} (24 h)"
    return Stat(text, float(proved), len(merged))
