"""Reconcile step ``queue_idle``: one ``queue_idle`` notice per episode in which a ticket queue
has tickets that could start and starts none (:mod:`torca.core.queue_idle`)."""

from __future__ import annotations

import logging
import sqlite3
from datetime import timedelta

from torca.core.queue_idle import check
from torca.core.reconcile_steps import StepContext
from torca.prefect_io import PrefectError
from torca.queue_store import QueueNotFound
from torca.redact import redact

_log = logging.getLogger(__name__)

GAP_PASSES = 3
GAP_MIN = timedelta(minutes=30)
"""A pass later than both (that many reconcile intervals, and this time) after the last one marks a
Bridge start: the Bridge was off in between. A long pass makes the next ones skip, and a pass that
cannot read Prefect leaves no mark, so a gap of a few minutes is no sign that it was off. Each pass
runs in a new process, so the mark is in the store."""


def step(ctx: StepContext) -> None:
    """Send the notices that are due; a failed read of Prefect or the store sends nothing."""
    deps = ctx.deps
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
            gap=max(timedelta(seconds=GAP_PASSES * deps.config.reconcile.interval_s), GAP_MIN),
        )
    except (sqlite3.Error, QueueNotFound) as error:
        _log.warning("queue_idle: cannot read the store: %s", redact(str(error)))
        return
    for notice in notices:
        ctx.notice(notice)
