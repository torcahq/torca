"""Forgetting worker hosts that left for good (SPEC §11.8 R2).

What torca knows about a host's last sign of life is its report variable (``torca_host_<name>``)
and the heartbeat of its worker in the pool; forgetting a host deletes both. A host that comes
back creates them again. Hosts are told apart by their report variable name, so two spellings
that share a variable count as one host.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from torca.contracts.hostreport import HostReport, host_variable_name
from torca.prefect_io import WorkerInfo

__all__ = ["ForgetPort", "KnownHost", "forget", "known_hosts"]


class ForgetPort(Protocol):
    """What forgetting needs from :mod:`torca.prefect_io` (or its double)."""

    def read_host_reports(self) -> dict[str, HostReport]: ...

    def list_workers(self, pool: str) -> list[WorkerInfo]: ...

    def delete_worker(self, pool: str, name: str) -> bool: ...

    def delete_variable(self, name: str) -> bool: ...


@dataclass(frozen=True, slots=True)
class KnownHost:
    """One host: its name, report variable, pool workers and newest sign of life."""

    name: str
    variable: str
    workers: tuple[str, ...] = ()
    last_seen: datetime | None = None


def _merge(
    hosts: dict[str, KnownHost], name: str, seen: datetime | None, worker: str | None = None
) -> None:
    try:
        variable = host_variable_name(name)
    except ValueError:  # no usable character: not a torca host
        return
    host = hosts.get(variable, KnownHost(name, variable))
    if seen is not None and seen.tzinfo is None:
        seen = seen.replace(tzinfo=UTC)
    hosts[variable] = KnownHost(
        host.name,
        variable,
        host.workers if worker is None else (*host.workers, worker),
        max((t for t in (host.last_seen, seen) if t is not None), default=None),
    )


def known_hosts(prefect: ForgetPort, pool: str) -> Mapping[str, KnownHost]:
    """Every host with a readable report or a worker in ``pool``, by report variable name."""
    hosts: dict[str, KnownHost] = {}
    for report in prefect.read_host_reports().values():
        _merge(hosts, report.host, report.ts)
    for worker in prefect.list_workers(pool):
        _merge(hosts, worker.name, worker.last_heartbeat_time, worker.name)
    return hosts


def forget(prefect: ForgetPort, pool: str, host: KnownHost) -> None:
    """Delete the workers and the report variable of ``host``; safe to repeat."""
    for worker in host.workers:
        prefect.delete_worker(pool, worker)
    prefect.delete_variable(host.variable)
