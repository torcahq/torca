"""Reconcile step ``host_forget``: forget hosts silent longer than ``host_forget_after_s``."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import cast  # noqa: TID251 - existing cast; remove with the type it narrows

from torca.core.host_forget import ForgetPort, forget, known_hosts
from torca.core.reconcile_steps import StepContext
from torca.plugins import Notification
from torca.prefect_io import PrefectError
from torca.redact import redact

_log = logging.getLogger(__name__)


def step(ctx: StepContext) -> None:
    """Forget each long-silent host, with one ``host_forgotten`` notice each."""
    deps = ctx.deps
    prefect = cast("ForgetPort", deps.prefect)
    after = timedelta(seconds=deps.config.reconcile.host_forget_after_s)
    pool = deps.pool_name()
    try:
        hosts = known_hosts(prefect, pool)
    except PrefectError as error:  # a failed read is not evidence: look again next pass
        _log.warning("host_forget: cannot read the hosts: %s", redact(str(error)))
        return
    for host in hosts.values():
        # A host never seen at all has no silence to measure.
        if host.last_seen is None or ctx.now - host.last_seen <= after:
            continue
        forget(prefect, pool, host)
        seen = host.last_seen.isoformat(timespec="seconds")
        detail = f"not seen since {seen}"
        ctx.repair("host_forgotten", f"{host.name}:{seen}", detail)
        ctx.notice(
            Notification(
                kind="host_forgotten",
                severity="info",
                title=f"host {host.name} forgotten",
                body_md=(
                    f"{host.name} was {detail}, so its host report and worker record were "
                    "deleted. It is listed again if its worker starts."
                ),
                dedup_key=f"host_forgotten:{host.name}",
                facts={"host": host.name, "last_seen": seen},
            )
        )
