"""``torca plan``: the forecast of the last intake pass, read out of the Bridge store, and
``torca plan --check``: how often the first places of past forecasts started in that order."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

from pydantic import Field

from torca import paths
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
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
    ticket: int | None = None
    """The ticket the reason names (an overlap, a prerequisite); ``None`` when none or several."""
    path: str | None = None
    """The file of an overlap; ``None`` for any other reason."""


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
            ticket=_named(reasons[t.id].args.get("ticket")) if t.id in reasons else None,
            path=_text(reasons[t.id].args.get("path")) if t.id in reasons else None,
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


def _named(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _seconds(value: float) -> timedelta:
    return timedelta(seconds=value)


# ------------------------------------------------------------------------------------ the plan

PLAN_LIMIT_DEFAULT = 20
PLAN_LIMIT_MAX = 100


class PlanStart(ViewModel):
    position: int
    ticket_id: int
    repo: str | None
    queue: str | None
    likely_host: str | None
    eta_s: float | None
    starts_at: datetime | None


class PlanReason(ViewModel):
    code: str | None
    text: str | None
    ticket: int | None
    path: str | None


class PlanHeld(ViewModel):
    ticket_id: int
    repo: str
    queue: str | None
    reason: PlanReason


class PlanView(ViewModel):
    """What starts next and what is held back, as the last intake pass worked it out. Every field
    is always present; ``at`` is ``None`` before the first pass."""

    at: datetime | None
    age_s: float | None
    stale: bool | None
    """The last pass is older than ten polls of the intake (at least five minutes): the reasons
    and places are old too. ``None`` before the first pass."""
    old: bool
    """The last pass could not work out a forecast; the places are from an earlier pass."""
    repo: str | None
    queue: str | None
    limit: int
    starts_next: list[PlanStart]
    starts_next_total: int
    held_back: list[PlanHeld]
    held_back_total: int


BRIDGE_PATH_PLACEHOLDER = "<bridge>"


def _without_bridge_paths(text: str | None, cfg: TorcaConfig) -> str | None:
    """``text`` with the Bridge's data, state and config folders replaced by a placeholder."""
    if text is None:
        return None
    folders = {
        str(paths.data_dir(cfg.bridge.data_dir)),
        str(paths.state_dir(cfg.bridge.state_dir)),
        str(paths.config_dir()),
    }
    for folder in sorted(folders, key=len, reverse=True):
        if folder and folder != "/":
            text = text.replace(folder, BRIDGE_PATH_PLACEHOLDER)
    return text


def plan(
    config_path: StrPath | None,
    *,
    repo: str | None = None,
    queue: str | None = None,
    limit: int = PLAN_LIMIT_DEFAULT,
    now: datetime | None = None,
) -> PlanView:
    """The forecast with an optional ``repo`` or ``queue`` filter, at most ``limit`` of each
    list, and the total of each. Raises :class:`ControlError` for an unknown repository or queue
    (naming the valid ones) or a ``limit`` outside 1 to 100. Reads only; no store or no pass
    yet gives an empty plan with ``at`` ``None``."""
    from torca import queue_store
    from torca.control import ControlError

    if not 1 <= limit <= PLAN_LIMIT_MAX:
        raise ControlError(f"limit must be from 1 to {PLAN_LIMIT_MAX}; got {limit}")
    cfg = load_config(config_path)
    if repo is not None and repo not in cfg.projects:
        valid = ", ".join(sorted(cfg.projects)) or "none yet"
        raise ControlError(f"no repository {repo!r}; valid repositories: {valid}")
    empty = PlanView(
        at=None,
        age_s=None,
        stale=None,
        old=False,
        repo=repo,
        queue=queue,
        limit=limit,
        starts_next=[],
        starts_next_total=0,
        held_back=[],
        held_back_total=0,
    )
    path = paths.data_dir(cfg.bridge.data_dir) / DB_NAME
    if not path.is_file():
        return empty
    store = Store(path)
    queue_id: str | None = None
    try:
        lookup: queue_store.QueueMap | None = queue_store.queue_map(store, cfg)
    except queue_store.QueueNotFound:
        lookup = None
    if queue is not None:
        try:
            queue_id = queue_store.find_queue(store, queue)[0].id
        except queue_store.QueueNotFound:
            names = ", ".join(q.name for q in queue_store.list_queues(store)) or "none yet"
            raise ControlError(f"no queue {queue!r}; valid queues: {names}") from None
    view = forecast(config_path)
    if view.at is None:
        return empty
    tickets = {t.id: t for t in store.list_tickets([ItemState.READY])}

    def queue_of(ticket_id: int) -> tuple[str | None, str | None]:
        ticket = tickets.get(ticket_id)
        if ticket is None or lookup is None:
            return None, None
        found = lookup.of(ticket)
        return found.id, found.name

    def wanted(project: str, ticket_id: int) -> bool:
        return (repo is None or project == repo) and (
            queue_id is None or queue_of(ticket_id)[0] == queue_id
        )

    starts = [
        PlanStart(
            position=t.position,
            ticket_id=t.ticket_id,
            repo=t.project or None,
            queue=queue_of(t.ticket_id)[1],
            likely_host=t.likely_host,
            eta_s=t.eta_s,
            starts_at=t.starts_at,
        )
        for t in view.line
        if wanted(t.project, t.ticket_id)
    ]
    held = [
        PlanHeld(
            ticket_id=t.ticket_id,
            repo=t.project,
            queue=queue_of(t.ticket_id)[1],
            reason=PlanReason(
                code=t.code, text=_without_bridge_paths(t.reason, cfg), ticket=t.ticket, path=t.path
            ),
        )
        for t in view.waiting
        if wanted(t.project, t.ticket_id)
    ]
    age = ((now or store.clock()) - view.at).total_seconds()
    stale_after = max(300.0, 10.0 * cfg.intake.poll_interval_s)
    return redact_model(
        PlanView(
            at=view.at,
            age_s=max(0.0, age),
            stale=age > stale_after,
            old=view.old,
            repo=repo,
            queue=queue,
            limit=limit,
            starts_next=starts[:limit],
            starts_next_total=len(starts),
            held_back=held[:limit],
            held_back_total=len(held),
        )
    )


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
