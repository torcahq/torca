"""``HostReport`` (``torca.hostreport/1``): capabilities and health of one worker host (SPEC §4.4).

Published by each Watchkeeper as one Prefect variable. Prefect 3.9 refuses a variable value larger
than 5000 bytes of compact JSON (V6, ``docs/prefect-notes.md``), so :func:`fit_host_report` trims
``detail`` strings first and raises :class:`HostReportTooLarge` if the report still does not fit.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.base import Contract, ContractSizeError, WireModel, truncate_utf8
from torca.model import JobPhase

HOSTREPORT_MAX_BYTES = 5000
"""Largest host report, in bytes of compact JSON (Prefect 3.9 variable limit, V6)."""

_DETAIL_CAPS = (512, 256, 128, 64, 32, 16, 0)
_VARIABLE_UNSAFE = re.compile(r"[^a-z0-9_-]+")


class HostReportTooLarge(ContractSizeError):
    """The host report is over the limit even with every ``detail`` string emptied."""


class SlotInfo(WireModel):
    """Job slots of the host."""

    limit: int = Field(ge=0)
    """The slots in effect now: with ``slots = "auto"`` what fits on the machine (SLOTS-AUTO),
    never more than ``max``."""
    used: int = Field(ge=0)
    max: int | None = Field(default=None, ge=0)
    """``host.toml`` ``limit``, the most slots this host ever has; absent from older hosts."""


class RunningJob(WireModel):
    """A job that is not finished on this host."""

    job_key: str = Field(min_length=1)
    phase: JobPhase
    slot: int | None = Field(default=None, ge=0)


class GuardStatus(WireModel):
    """The last result of one guard (SPEC §5.5)."""

    name: str = Field(min_length=1)
    ok: bool
    detail: str = ""


class RunnerStatus(WireModel):
    """One configured runner on this host, keyed by runner name in :attr:`HostReport.runners`.

    ``auth_failed_at`` is the sticky per-machine flag set by an ``auth_expired`` outcome
    (SPEC §9.1).
    """

    type: str = Field(min_length=1)
    available: bool
    authenticated: bool
    auth_failed_at: datetime | None = None
    version: str | None = None
    detail: str = ""


class DiskInfo(WireModel):
    """Free and total space of the scratch file system."""

    path: str
    free_gb: float = Field(ge=0)
    total_gb: float = Field(ge=0)


class MemoryInfo(WireModel):
    """Free and total memory."""

    free_gb: float = Field(ge=0)
    total_gb: float = Field(ge=0)


class HostSettings(WireModel):
    """The effective settings of the host (WORKER-CONFIG-SHOW), for people to read.

    Only plain numbers and names: never a secret, token or secret file path. ``from_file`` lists
    the fields that ``host.toml`` sets; every other field is the default.
    """

    limit: int = Field(ge=1)
    slots_mode: str = ""
    busy_above_pct: float | None = None
    resume_below_pct: float | None = None
    min_free_disk_gb: float | None = None
    min_free_ram_gb: float | None = None
    start_step: int | None = None
    start_settle_s: int | None = None
    capabilities: list[str] = Field(default_factory=list)
    allowed_repos: list[str] = Field(default_factory=list)
    from_file: list[str] = Field(default_factory=list)


class HostReport(Contract):
    """One worker host's state (``torca.hostreport/1``); ``ts`` is the freshness signal."""

    contract_name: ClassVar[str] = "hostreport"

    schema_: str = Field(default="torca.hostreport/1", alias="schema")
    host: str = Field(min_length=1)
    version: str = ""
    ts: datetime
    accepting: bool
    draining: bool = False
    routes: list[str] = Field(default_factory=list)
    capabilities: list[str] = Field(default_factory=list)
    running: list[RunningJob] = Field(default_factory=list)
    slots: SlotInfo
    guards: list[GuardStatus] = Field(default_factory=list)
    runners: dict[str, RunnerStatus] = Field(default_factory=dict)
    scratch: DiskInfo | None = None
    memory: MemoryInfo | None = None
    #: The disk guard failed, or scratch has less than twice ``min_free_disk_gb`` free.
    disk_pressure: bool = False
    #: CPU and memory use of the whole host in percent (LOAD-MEASURE); ``None`` is unknown or an
    #: older worker. All four fields are optional, so older readers ignore them and older reports
    #: still parse.
    cpu_pct: float | None = Field(default=None, ge=0, le=100)
    mem_pct: float | None = Field(default=None, ge=0, le=100)
    busy: bool | None = None
    busy_reason: str | None = Field(default=None, max_length=64)
    #: Effective settings (WORKER-CONFIG-SHOW); ``None`` for an older worker.
    settings: HostSettings | None = None

    def compact_json(self) -> str:
        """The report as compact JSON with non-ASCII escaped (the larger, safe measure, V6)."""
        return json.dumps(self.model_dump(mode="json"), separators=(",", ":"))

    def compact_size(self) -> int:
        """Bytes of :meth:`compact_json`; compare with :data:`HOSTREPORT_MAX_BYTES`."""
        return len(self.compact_json().encode("utf-8"))


def _with_detail_cap(report: HostReport, cap: int) -> HostReport:
    guards = [g.model_copy(update={"detail": truncate_utf8(g.detail, cap)}) for g in report.guards]
    runners = {
        name: r.model_copy(update={"detail": truncate_utf8(r.detail, cap)})
        for name, r in report.runners.items()
    }
    return report.model_copy(update={"guards": guards, "runners": runners})


def fit_host_report(report: HostReport, limit: int = HOSTREPORT_MAX_BYTES) -> HostReport:
    """Return ``report`` if it fits in ``limit`` bytes, else a copy with shorter ``detail`` strings.

    Guard and runner ``detail`` strings are cut (with a truncation marker) to ever smaller caps,
    down to empty. Raises :class:`HostReportTooLarge` if even that is not enough.
    """
    if report.compact_size() <= limit:
        return report
    for cap in _DETAIL_CAPS:
        trimmed = _with_detail_cap(report, cap)
        if trimmed.compact_size() <= limit:
            return trimmed
    if trimmed.settings is not None:  # the settings are the least needed part: drop them
        bare = trimmed.model_copy(update={"settings": None})
        if bare.compact_size() <= limit:
            return bare
        trimmed = bare
    size = trimmed.compact_size()
    raise HostReportTooLarge(
        f"host report of {report.host!r} is {size} bytes without details; the limit is {limit}"
    )


def host_variable_name(host: str) -> str:
    """The Prefect variable name ``torca_host_<host>``, normalised to ``[a-z0-9_-]`` (V6)."""
    name = _VARIABLE_UNSAFE.sub("_", host.lower()).strip("_")
    if not name:
        raise ValueError(f"host name {host!r} has no usable character")
    return f"torca_host_{name}"
