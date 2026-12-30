"""Reconcile step ``queue_close``: a queue a hand-over made closes when its work is done, and opens
again when a ticket comes back to it (:func:`torca.queue_store.reconcile_closing`).

Each pass runs in a new process: the state is in the store, so a second run over the same state
changes nothing and writes no event.
"""

from __future__ import annotations

import logging
import sqlite3

from torca.core.reconcile_steps import StepContext
from torca.queue_store import QueueNotFound, reconcile_closing
from torca.redact import redact
from torca.store import StoreError

_log = logging.getLogger(__name__)


def step(ctx: StepContext) -> None:
    """Close the finished queues of hand-overs; a store that cannot be read changes nothing."""
    deps = ctx.deps
    try:
        closed, reopened = reconcile_closing(deps.store, deps.config)
    except (sqlite3.Error, StoreError, QueueNotFound) as error:
        _log.warning("queue_close: cannot use the store: %s", redact(str(error)))
        return
    for queue in closed:
        _log.info("queue_close: closed queue %s (%s): its work is done", queue.name, queue.id)
    for queue in reopened:
        _log.info("queue_close: opened queue %s (%s): it has tickets again", queue.name, queue.id)
