"""``torca plan``: the forecast of the last intake pass, read out of the Bridge store."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from pydantic import Field

from torca import paths
from torca.config.load import load_config
from torca.control import NotFound, ViewModel
from torca.model import ItemState
from torca.redact import redact_model
from torca.store import DB_NAME, Store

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
