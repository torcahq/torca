"""What the four merger collectors share: the lanes of the projects that have the merger on, and
their rows that are still shown.

A project with the merger off sends nothing, even when its lane has rows from before: no config
key turned on means no read of the merger's tables at all. A row that is final (an entry landed,
reverted or closed, a finished run, a closed cause) is sent for :data:`KEEP_FINAL` after it became
final, then no longer, so the connector sends it as removed.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from torca import merger_store
from torca.cloud.collect._common import SourceUnavailable, config_of, open_store
from torca.cloud.collect._projects import shown_actor
from torca.cloud.registry import Context
from torca.config.schema import TorcaConfig
from torca.merger_store import Lane, Recent
from torca.store import StoreError

__all__ = ["KEEP_FINAL", "Shown", "shown_actor", "shown_lanes"]

KEEP_FINAL = timedelta(days=7)
"""How long a final row is still sent."""


@dataclass(frozen=True, slots=True)
class Shown:
    """One project's lane (``None`` before its first pass) and its rows still sent."""

    project: str
    lane: Lane | None
    rows: Recent


def shown_lanes(ctx: Context, *, since: timedelta = KEEP_FINAL) -> Iterator[Shown]:
    """The lanes of every project that has the merger on, with their rows final for less than
    ``since``; nothing (and no store opened) when no project has it on."""
    config: TorcaConfig = config_of(ctx)
    projects = config.merger_projects()
    if not projects:
        return
    store = open_store(config)
    cutoff: datetime = ctx.now() - since
    try:
        for project in projects:
            lane = merger_store.get_lane(store, project)
            yield Shown(project, lane, merger_store.recent(store, project, cutoff))
    except (StoreError, sqlite3.Error) as error:
        raise SourceUnavailable(f"store: {error}") from error
