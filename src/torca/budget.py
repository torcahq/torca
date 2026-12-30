"""Budget usage per project and window, counted from the Bridge store (SPEC §4.8).

A budget caps the jobs and the money spent per day or per month, for one ticket queue or for the
installation (``[budget]``). A project's own budget is gone (LEAN-QUEUE-CONTROLS). Release 1 keeps
no ``jobs`` ledger (F10): the source is the ``job.finished`` events
(:data:`torca.core.report.FINISHED_EVENT`) that :meth:`torca.store.Store.list_events` returns.

This module is pure arithmetic: it reads events and a clock and returns numbers and reason texts.
Reading ``[budget]`` from the config and acting on a reached budget is wired elsewhere.

* A window is a calendar day or month in the installation's time zone: it starts at local midnight
  (or local midnight on the first of the month) and ends at the next one, so a DST day is 23 or 25
  hours long.
* A run that ended ``declined`` or ``cancelled`` did no billable work and is not counted.
* Under a subscription login a run reports no cost; such a run counts ``assumed_cost_usd``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from typing import Literal
from zoneinfo import ZoneInfo

from torca.core.report import FINISHED_EVENT
from torca.model import Outcome
from torca.store import Event

__all__ = [
    "BudgetLimit",
    "BudgetUsage",
    "Window",
    "reached",
    "resumes_at",
    "usage",
    "window_bounds",
]

Window = Literal["day", "month"]

_NOT_COUNTED = frozenset({Outcome.DECLINED.value, Outcome.CANCELLED.value})
_QUEUE_PREFIX = "queue:"
_WINDOW_TEXT: dict[Window, str] = {"day": "today", "month": "this month"}


@dataclass(frozen=True, slots=True)
class BudgetLimit:
    """One budget: at most ``max_jobs`` jobs and ``max_usd`` dollars per ``window``.

    ``scope`` is ``"all"`` (every queue) or ``"queue:<id>"``. ``None`` means no cap. ``name`` is
    the queue's name for the reason texts.
    """

    scope: str
    window: Window
    max_jobs: int | None = None
    max_usd: float | None = None
    name: str | None = None

    def __post_init__(self) -> None:
        if self.scope != "all" and not (
            self.scope.startswith(_QUEUE_PREFIX) and len(self.scope) > len(_QUEUE_PREFIX)
        ):
            raise ValueError(f"budget scope must be 'all' or 'queue:<id>', not {self.scope!r}")
        if self.window not in _WINDOW_TEXT:
            raise ValueError(f"budget window must be 'day' or 'month', not {self.window!r}")

    @property
    def label(self) -> str:
        """``all`` or ``queue:<name>``: how status and metrics call the scope."""
        return "all" if self.queue is None else f"queue:{self.name or self.queue}"

    @property
    def queue(self) -> str | None:
        """The id of a ``queue:<id>`` scope; ``None`` for ``all``."""
        return self.scope.removeprefix(_QUEUE_PREFIX) if self.scope != "all" else None


@dataclass(frozen=True, slots=True)
class BudgetUsage:
    """What ``limit`` has used in the window ``[window_start, window_end)``."""

    limit: BudgetLimit
    jobs: int
    usd: float
    window_start: datetime
    window_end: datetime


def window_bounds(now: datetime, window: Window, tz: str) -> tuple[datetime, datetime]:
    """The window holding ``now``: local midnight to the next one (``day``), or the first of the
    month to the first of the next (``month``), as aware datetimes in ``tz``.

    The bounds are built from calendar dates, not by adding hours, so they stay on midnight
    across a DST change. ``now`` must be aware.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    zone = ZoneInfo(tz)
    today = now.astimezone(zone).date()
    if window == "day":
        start = today
        end = date.fromordinal(today.toordinal() + 1)
    elif window == "month":
        start = today.replace(day=1)
        end = date(start.year + start.month // 12, start.month % 12 + 1, 1)
    else:
        raise ValueError(f"budget window must be 'day' or 'month', not {window!r}")
    return _midnight(start, zone), _midnight(end, zone)


def _midnight(day: date, zone: ZoneInfo) -> datetime:
    # Round-trip through UTC so that a midnight that does not exist (a DST change at midnight)
    # becomes the real instant the local day starts at.
    return datetime.combine(day, time(), tzinfo=zone).astimezone(UTC).astimezone(zone)


def _utc(ts: datetime) -> datetime:
    """``ts`` in UTC; a naive timestamp is taken as UTC (the store writes UTC)."""
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def _counts(event: Event, in_scope: Callable[[Event], bool] | None) -> bool:
    if event.type != FINISHED_EVENT:
        return False
    data = event.data
    if in_scope is not None and not in_scope(event):
        return False
    # ``outcome`` is what the run reported, ``decided`` what the policy made of it.
    return data.get("outcome") not in _NOT_COUNTED and data.get("decided") not in _NOT_COUNTED


def _cost(event: Event, assumed_cost_usd: float) -> float:
    raw = event.data.get("cost_usd")
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        return assumed_cost_usd
    return float(raw)


def usage(
    events: Iterable[Event],
    limit: BudgetLimit,
    now: datetime,
    tz: str,
    assumed_cost_usd: float,
    in_scope: Callable[[Event], bool] | None = None,
) -> BudgetUsage:
    """Count the finished jobs of ``limit``'s scope in the window holding ``now``.

    A ``job.finished`` event counts when ``in_scope`` accepts it (required for a ``queue:<id>``
    scope: the Bridge knows which queue holds the event's ticket), its timestamp is in the
    window and the run was not declined or cancelled. Its cost is the event's ``cost_usd``, or
    ``assumed_cost_usd`` when the run reported none (a subscription login).
    """
    if limit.queue is not None and in_scope is None:
        raise ValueError("a queue budget needs in_scope to tell which events are the queue's")
    start, end = window_bounds(now, limit.window, tz)
    lo, hi = _utc(start), _utc(end)
    jobs, usd = 0, 0.0
    for event in events:
        if not _counts(event, in_scope) or not lo <= _utc(event.ts) < hi:
            continue
        jobs += 1
        usd += _cost(event, assumed_cost_usd)
    return BudgetUsage(limit=limit, jobs=jobs, usd=usd, window_start=start, window_end=end)


def reached(used: BudgetUsage) -> str | None:
    """The reason text when a cap of ``used`` is reached, else ``None``.

    A cap is reached when the usage is at or above it (one more job would go over). The job cap
    is reported first. For example ``budget: all 20/20 jobs today`` or
    ``budget: all 10.40/10.00 usd this month``; a queue says ``queue api is over its day budget``.
    """
    limit = used.limit
    over = (limit.max_jobs is not None and used.jobs >= limit.max_jobs) or (
        limit.max_usd is not None and used.usd >= limit.max_usd
    )
    if limit.queue is not None:
        return (
            f"queue {limit.name or limit.queue} is over its {limit.window} budget" if over else None
        )
    who = "all"
    when = _WINDOW_TEXT[limit.window]
    if limit.max_jobs is not None and used.jobs >= limit.max_jobs:
        return f"budget: {who} {used.jobs}/{limit.max_jobs} jobs {when}"
    if limit.max_usd is not None and used.usd >= limit.max_usd:
        return f"budget: {who} {used.usd:.2f}/{limit.max_usd:.2f} usd {when}"
    return None


def resumes_at(used: BudgetUsage) -> datetime:
    """When the window ends and the budget is fresh again."""
    return used.window_end
