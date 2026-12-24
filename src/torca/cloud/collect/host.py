"""Collector for ``host``: one record per host report (R3-COLPOOL)."""

from __future__ import annotations

from collections.abc import Iterable

from torca import machine_store
from torca.cloud.allowlist import restrict
from torca.cloud.collect._common import config_of, open_store, prefect_errors, prefect_for
from torca.cloud.registry import Collector, Context
from torca.config.schema import TorcaConfig
from torca.contracts.cloud.base import KindData
from torca.contracts.cloud.kinds.host import HostData, HostGuard, HostRunner, HostSettingsData
from torca.contracts.hostreport import HostReport


def _data(report: HostReport, labels: tuple[str, ...] = ()) -> HostData:
    disk, memory = report.scratch, report.memory
    return HostData(
        host=report.host,
        version=report.version or None,
        report_at=report.ts,  # a time, not an age: an idle host does not look changed
        accepting=report.accepting,
        draining=report.draining,
        slots_used=report.slots.used,
        slots_limit=report.slots.limit,
        disk_free_gb=disk.free_gb if disk else None,
        disk_total_gb=disk.total_gb if disk else None,
        memory_free_gb=memory.free_gb if memory else None,
        memory_total_gb=memory.total_gb if memory else None,
        guards=[HostGuard(name=g.name, ok=g.ok, detail=g.detail) for g in report.guards],
        runners=[
            HostRunner(
                name=name,
                type=r.type,
                available=r.available,
                authenticated=r.authenticated,
                auth_failed_at=r.auth_failed_at,
                version=r.version,
            )
            for name, r in sorted(report.runners.items())
        ],
        capabilities=sorted(report.capabilities),
        slots_max=report.slots.max,
        cpu_pct=report.cpu_pct,
        mem_pct=report.mem_pct,
        busy=report.busy,
        busy_reason=report.busy_reason,
        labels=list(labels),
        settings=(
            HostSettingsData.model_validate(report.settings.model_dump())
            if report.settings
            else None
        ),
    )


class HostCollector(Collector):
    KIND = "host"

    def collect(self, ctx: Context) -> Iterable[KindData]:
        config = config_of(ctx)
        prefect = prefect_for(config)
        with prefect_errors():
            reports = prefect.read_host_reports()
        labels = _labels(config)
        return [
            restrict(_data(r, labels.get(r.host, ())), ctx.shared)
            for _, r in sorted(reports.items())
        ]


def _labels(config: TorcaConfig) -> dict[str, tuple[str, ...]]:
    """The labels of the hosts; none when the store cannot be read (the reports still go)."""
    try:
        return {h: v.labels for h, v in machine_store.host_labels(open_store(config)).items()}
    except Exception:
        return {}
