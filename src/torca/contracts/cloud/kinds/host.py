"""Record kind ``host``: one worker host, from its ``HostReport`` (SPEC-R3-UI §5.2 ``hosts``)."""

from __future__ import annotations

from datetime import datetime
from typing import ClassVar

from pydantic import Field

from torca.contracts.cloud.base import CloudModel, KindData


class HostGuard(CloudModel):
    """The last result of one guard on the host."""

    name: str = Field(min_length=1)
    ok: bool
    detail: str = ""


class HostRunner(CloudModel):
    """One runner on the host. Login state is only yes or no (SPEC-R3-UI §7.1)."""

    name: str = Field(min_length=1)
    type: str = Field(min_length=1)
    available: bool
    authenticated: bool
    auth_failed_at: datetime | None = None
    version: str | None = None


class HostSettingsData(CloudModel):
    """Effective settings of the host; ``from_file`` names those ``host.toml`` sets, the rest are
    defaults. No secrets (WORKER-CONFIG-SHOW)."""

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


class HostData(KindData):
    """A worker host. Key: the host name.

    ``report_at`` is the time of the last report, not its age, so an idle host does not look
    changed on every sync (R3-COLPOOL).
    """

    KIND: ClassVar[str] = "host"

    host: str = Field(min_length=1)
    version: str | None = None
    report_at: datetime | None = None
    accepting: bool
    draining: bool = False
    slots_used: int = Field(ge=0)
    slots_limit: int = Field(ge=0)
    disk_free_gb: float | None = Field(default=None, ge=0)
    disk_total_gb: float | None = Field(default=None, ge=0)
    memory_free_gb: float | None = Field(default=None, ge=0)
    memory_total_gb: float | None = Field(default=None, ge=0)
    guards: list[HostGuard] = Field(default_factory=list)
    runners: list[HostRunner] = Field(default_factory=list)
    capabilities: list[str] = Field(default_factory=list)
    slots_max: int | None = Field(default=None, ge=0)
    """``host.toml`` ``limit``; ``slots_limit`` is the effective number (SLOTS-AUTO)."""
    cpu_pct: float | None = Field(default=None, ge=0, le=100)
    """CPU use of the whole host in percent; ``None`` is unknown or an older worker."""
    mem_pct: float | None = Field(default=None, ge=0, le=100)
    """Memory use of the whole host in percent; ``None`` is unknown or an older worker."""
    busy: bool | None = None
    """The host is busy and takes no new job (LOAD-GATE); ``None``: not measured or older."""
    busy_reason: str | None = None
    """Why it is busy, such as ``CPU 72 %``."""
    labels: list[str] = Field(
        default_factory=list, description="Labels a person gave the host (QUEUES-MACHINES)."
    )
    settings: HostSettingsData | None = None
    """Effective settings (WORKER-CONFIG-SHOW); ``None`` for an older worker."""

    def record_key(self) -> str:
        return self.host
