"""Disk pressure notices (SPEC §11.7 stage 5): one ``disk_pressure`` notice per host and day.

The Watchkeeper's host report says ``disk_pressure`` while its scratch is low on space (see
:func:`torca.host.janitor.disk_pressure`). The reconcile step ``disk_notice`` reads every host
report and, while one says so, sends one notice for that host per UTC day: the event
``reconcile.disk_pressure`` with dedup key ``disk:<host>:<date>`` remembers that it was sent.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Protocol

from torca.contracts.hostreport import HostReport
from torca.plugins import Notification

__all__ = ["EVENT", "DiskNoticePort", "EventStore", "dedup_key", "disk_notices", "notice_for"]

EVENT = "reconcile.disk_pressure"
"""The event that records a sent notice."""


class DiskNoticePort(Protocol):
    """The Prefect side the step needs."""

    def read_host_reports(self) -> Mapping[str, HostReport]: ...


class EventStore(Protocol):
    """The store side the step needs."""

    def append_event(
        self, type: str, *, dedup_key: str | None = None, data: Mapping[str, object] | None = None
    ) -> bool: ...


def dedup_key(host: str, now: datetime) -> str:
    """``disk:<host>:<yyyy-mm-dd>`` (UTC date of ``now``)."""
    return f"disk:{host}:{now.astimezone(UTC).date().isoformat()}"


def notice_for(report: HostReport, now: datetime) -> Notification:
    """The ``disk_pressure`` notice of ``report``."""
    facts = {"host": report.host}
    free = ""
    if report.scratch is not None:
        facts["free_gb"] = f"{report.scratch.free_gb:g}"
        facts["scratch"] = report.scratch.path
        free = f" It has {report.scratch.free_gb:g} GB free of {report.scratch.total_gb:g} GB."
    return Notification(
        kind="disk_pressure",
        severity="warning",
        title=f"host {report.host} is low on disk space",
        body_md=(
            f"The scratch disk of {report.host} is low on space.{free} The janitor deletes "
            "finished job folders, oldest first, while it is below `min_free_disk_gb`; free "
            "space or lower `job_keep_days` if this goes on."
        ),
        dedup_key=dedup_key(report.host, now),
        facts=facts,
    )


def disk_notices(
    prefect: DiskNoticePort,
    store: EventStore,
    now: datetime,
    send: Callable[[Notification], None],
) -> list[str]:
    """Send one notice per host whose report says ``disk_pressure`` and was not noticed today.

    Returns the hosts noticed. A failed read of the reports raises (it is not evidence).
    """
    noticed: list[str] = []
    for host, report in sorted(prefect.read_host_reports().items()):
        if not report.disk_pressure:
            continue
        key = dedup_key(report.host, now)
        if not store.append_event(EVENT, dedup_key=key, data={"host": report.host}):
            continue
        send(notice_for(report, now))
        noticed.append(host)
    return noticed
