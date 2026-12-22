"""Reconcile step ``disk_notice``: one ``disk_pressure`` notice per host and day
(:mod:`torca.core.disk_notice`)."""

from __future__ import annotations

import logging
from typing import cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca.core.disk_notice import DiskNoticePort, EventStore, disk_notices
from torca.core.reconcile_steps import StepContext
from torca.prefect_io import PrefectError
from torca.redact import redact

_log = logging.getLogger(__name__)


def step(ctx: StepContext) -> None:
    """Notice each host whose host report says ``disk_pressure``, once per day."""
    deps = ctx.deps
    try:
        disk_notices(
            cast("DiskNoticePort", deps.prefect),
            cast("EventStore", deps.store),
            ctx.now,
            ctx.notice,
        )
    except PrefectError as error:  # a failed read is not evidence: look again next pass
        _log.warning("disk_notice: cannot read the host reports: %s", redact(str(error)))
