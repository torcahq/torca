"""Reconcile step ``queue_idle``: one ``queue_idle`` notice per episode in which a ticket queue
has tickets that could start and starts none (:mod:`torca.core.queue_idle`)."""

from __future__ import annotations

import logging
import sqlite3
from datetime import datetime, timedelta

from torca.core.queue_idle import check
from torca.core.reconcile_steps import StepContext
from torca.prefect_io import PrefectError
from torca.queue_store import QueueNotFound
from torca.redact import redact

_log = logging.getLogger(__name__)

_first_pass: dict[str, datetime] = {}
"""Per store file the first pass of this Bridge process: no wait starts before it, so a Bridge
that was off (or just upgraded) does not count the time it did not look."""


def step(ctx: StepContext) -> None:
    """Send the notices that are due; a failed read of Prefect or the store sends nothing."""
    deps = ctx.deps
    running_since = _first_pass.setdefault(str(deps.store.path), ctx.now)
    after = timedelta(seconds=deps.config.reconcile.queue_idle_after_s)
    if after <= timedelta(0):
        return
    try:
        pauses = deps.prefect.read_pauses().pauses
    except PrefectError as error:  # a failed read is not evidence: look again next pass
        _log.warning("queue_idle: cannot read Prefect: %s", redact(str(error)))
        return
    try:
        notices = check(
            deps.store,
            deps.config,
            pauses=pauses,
            now=ctx.now,
            after=after,
            running_since=running_since,
        )
    except (sqlite3.Error, QueueNotFound) as error:
        _log.warning("queue_idle: cannot read the store: %s", redact(str(error)))
        return
    for notice in notices:
        ctx.notice(notice)
