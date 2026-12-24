"""Reconcile step ``work_stuck``: one ``work_stuck`` notice per episode in which every ready ticket
waits for one that needs a person (:mod:`torca.core.work_stuck`)."""

from __future__ import annotations

import logging
from datetime import timedelta

from torca.core.reconcile_steps import StepContext
from torca.core.work_stuck import check
from torca.prefect_io import PrefectError, StateType
from torca.redact import redact

_log = logging.getLogger(__name__)

_UNFINISHED = (
    StateType.SCHEDULED,
    StateType.PENDING,
    StateType.RUNNING,
    StateType.PAUSED,
    StateType.CANCELLING,
)
_KEY_TAG = "torca-key:"


def step(ctx: StepContext) -> None:
    """Send the notice when it is due; a failed Prefect read sends nothing."""
    deps = ctx.deps
    try:
        runs = deps.prefect.find_runs(["torca"], _UNFINISHED)
        pauses = deps.prefect.read_pauses().pauses
        reports = deps.prefect.read_host_reports().values()
    except PrefectError as error:  # a failed read is not evidence: look again next pass
        _log.warning("work_stuck: cannot read Prefect: %s", redact(str(error)))
        return
    # Only job runs carry a job key; the intake and report flows do not.
    jobs = sum(1 for run in runs if any(t.startswith(_KEY_TAG) for t in run.tags))
    notice = check(
        deps.store,
        pauses=pauses,
        reports=reports,
        runs_unfinished=jobs,
        now=ctx.now,
        after=timedelta(seconds=deps.config.reconcile.work_stuck_after_s),
    )
    if notice is not None:
        ctx.notice(notice)
