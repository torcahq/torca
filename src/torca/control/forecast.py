"""``torca plan``: the forecast of the last intake pass, read out of the Bridge store, and
``torca plan --check``: how often the first places of past forecasts started in that order."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

from pydantic import Field

from torca import paths
from torca.config.load import load_config
from torca.control import NotFound, ViewModel
from torca.model import ItemState
from torca.redact import redact_model
from torca.store import DB_NAME, TOP_KEEP, TOP_PLACES, ForecastTop, Store

StrPath = str | os.PathLike[str]


class PlannedTicket(ViewModel):
    """A ticket in line: where it stands, where it will likely run, and about when."""

    position: int
    ticket_id: int
    project: str
    likely_host: str | None
    wave: int
    eta_s: float | None
    """Seconds from the pass to the expected start; ``None`` without enough run history."""
    starts_at: datetime | None


class WaitingTicket(ViewModel):
    """A ready ticket that is not in line, and why it waits."""

    ticket_id: int
    project: str
    code: str | None
    reason: str | None


class ForecastView(ViewModel):
    at: datetime | None
    """When the pass that made the forecast ran; ``None`` before the first pass."""
    horizon_s: float = 0
    lookahead: int = 0
    placed: int = 0
    cut: bool = False
    old: bool = False
    """A later pass could not work out a forecast; this one is from an earlier pass."""
    line: list[PlannedTicket] = Field(default_factory=list)
    waiting: list[WaitingTicket] = Field(default_factory=list)


def forecast(config_path: StrPath | None) -> ForecastView:
    """The stored forecast and the ready tickets not in it. Raises :class:`NotFound` when there
    is no store yet."""
    cfg = load_config(config_path)
    path = paths.data_dir(cfg.bridge.data_dir) / DB_NAME
    if not path.is_file():
        raise NotFound(f"there is no store at {path}")
    store = Store(path)
    facts, rows = store.forecast()
    reasons = store.wait_reasons()
    ready = {t.id: t for t in store.list_tickets([ItemState.READY])}
    if facts is None:
        return ForecastView(at=None)
    placed = {r.ticket_id for r in rows}
    line = [
        PlannedTicket(
            position=r.position,
            ticket_id=r.ticket_id,
            project=ready[r.ticket_id].project if r.ticket_id in ready else "",
            likely_host=r.likely_host,
            wave=r.wave,
            eta_s=r.eta_s,
            starts_at=None if r.eta_s is None else facts.at + _seconds(r.eta_s),
        )
        for r in rows
    ]
    waiting = [
        WaitingTicket(
            ticket_id=t.id,
            project=t.project,
            code=reasons[t.id].code if t.id in reasons else None,
            reason=reasons[t.id].text if t.id in reasons else None,
        )
        for t in sorted(ready.values(), key=lambda t: t.id)
        if t.id not in placed
    ]
    view = ForecastView(
        at=facts.at,
        horizon_s=facts.horizon_s,
        lookahead=facts.lookahead,
        placed=facts.placed,
        cut=facts.cut,
        old=facts.old,
        line=line,
        waiting=waiting,
    )
    return redact_model(view)


def _seconds(value: float) -> timedelta:
    return timedelta(seconds=value)


# -------------------------------------------------------------------------------- the check


class CheckedForecast(ViewModel):
    """The first places of one past forecast and what became of them."""

    at: datetime
    tickets: list[int]
    """The tickets at places 1, 2 and 3 (fewer when fewer were placed)."""
    started: list[int]
    """Those of ``tickets`` that started since, in the order they did."""
    verdict: str
    """``in_order``: all started, in that order; ``out_of_order``: one started before a ticket
    placed ahead of it that started later or still can (whether or not all started);
    ``dropped``: another never started and can no longer start (cancelled, held again,
    finished without a submit, or gone), and the rest started in order so far; ``open``: not
    all of them started yet, and the rest still can."""


class ForecastCheck(ViewModel):
    """How often the first places of the forecasts of the last days started in that order."""

    since: datetime
    days: int
    places: int = TOP_PLACES
    forecasts: int = 0
    """Forecasts kept since ``since`` (a pass whose first places did not change keeps none)."""
    in_order: int = 0
    out_of_order: int = 0
    dropped: int = 0
    open: int = 0
    in_order_pct: float | None = None
    """``in_order`` of the forecasts that can be judged (all but ``open``); ``None`` without
    one."""
    checked: list[CheckedForecast] = Field(default_factory=list)


_CAN_START = frozenset({ItemState.READY, ItemState.CLAIMED, ItemState.RUNNING, ItemState.RETRY})
"""The states of a ticket that may still start (``retry`` waits for its next try)."""


def check_tops(
    tops: Sequence[ForecastTop],
    submits: Sequence[tuple[int, int, datetime]],
    *,
    since: datetime,
    days: int,
    states: Mapping[int, ItemState] | None = None,
) -> ForecastCheck:
    """Judge each of ``tops`` by the first submit of each of its tickets at or after its time
    (``submits``: ticket id, event id, time, oldest first); a later submit of the same ticket (a
    retry) does not count. ``states`` holds each ticket's present state: a ticket that did not
    start and is missing there, or in a state that cannot start, has dropped out and is left
    out of the order. No I/O."""
    states = {} if states is None else states
    checked: list[CheckedForecast] = []
    for top in tops:
        first: dict[int, int] = {}
        for ticket_id, event_id, ts in submits:
            if ts >= top.at and ticket_id in top.tickets and ticket_id not in first:
                first[ticket_id] = event_id
        started = sorted(first, key=first.__getitem__)
        # A ticket that never started and no longer can (cancelled, held again, gone) is a
        # person's doing, not the forecast's: leave it out before comparing the order.
        gone = {t for t in top.tickets if t not in first and states.get(t) not in _CAN_START}
        kept = [t for t in top.tickets if t not in gone]
        if started != kept[: len(started)]:
            verdict = "out_of_order"
        elif gone:
            verdict = "dropped"
        elif len(started) == len(top.tickets):
            verdict = "in_order"
        else:
            verdict = "open"
        checked.append(
            CheckedForecast(at=top.at, tickets=list(top.tickets), started=started, verdict=verdict)
        )
    counts = {
        v: sum(1 for c in checked if c.verdict == v)
        for v in ("in_order", "out_of_order", "dropped", "open")
    }
    done = counts["in_order"] + counts["out_of_order"] + counts["dropped"]
    return ForecastCheck(
        since=since,
        days=days,
        forecasts=len(checked),
        in_order=counts["in_order"],
        out_of_order=counts["out_of_order"],
        dropped=counts["dropped"],
        open=counts["open"],
        in_order_pct=None if not done else round(100 * counts["in_order"] / done, 1),
        checked=checked,
    )


def check(config_path: StrPath | None, *, now: datetime | None = None) -> ForecastCheck:
    """``torca plan --check``: the forecasts of the last 7 days against the starts. Raises
    :class:`NotFound` when there is no store yet."""
    cfg = load_config(config_path)
    path = paths.data_dir(cfg.bridge.data_dir) / DB_NAME
    if not path.is_file():
        raise NotFound(f"there is no store at {path}")
    store = Store(path)
    since = (now or store.clock()) - TOP_KEEP
    tops = store.forecast_tops(since)
    ids = {t for top in tops for t in top.tickets}
    submits = store.submits(ids, tops[0].at) if tops else []
    states = store.ticket_states(ids)
    return check_tops(tops, submits, since=since, days=TOP_KEEP.days, states=states)
