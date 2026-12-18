"""Reads the inputs of SLOTS-AUTO (:mod:`torca.host.slots`) on this machine.

The Watchkeeper (for the host report) and the worker child (when it chooses runs) both build their
:class:`~torca.host.slots.Slots` with :func:`make_slots`, so they apply the same rule to the same
sources: memory from :mod:`torca.host.load` (which counts the ZFS cache that ZFS gives back as
available), running jobs from the ``meta.json`` files under ``<scratch>/jobs``, their present use
from :func:`torca.host.usage.read_now`, and the expected peak per project from the
:class:`~torca.host.usage.UsageStore` in the state folder. Whatever cannot be read makes
:meth:`Slots.update` fall back to ``limit``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path

from torca.host.load import LoadReading
from torca.host.slots import GIB, Inputs, Running, Settings, Slots
from torca.host.usage import UsageStore, expected_peak, read_now
from torca.model import JobPhase

__all__ = ["make_slots", "read_inputs", "running_jobs"]

_TERMINAL = frozenset({JobPhase.REPORTED.value, JobPhase.LOST.value})
"""As :data:`torca.host.watchkeeper.TERMINAL_PHASES`."""


def running_jobs(scratch: Path) -> list[Running]:
    """The jobs under ``<scratch>/jobs`` that are not finished, with their project and present use
    (an unreadable ``meta.json`` is skipped, as the Watchkeeper does)."""
    jobs_dir = scratch / "jobs"
    try:
        roots = sorted(p for p in jobs_dir.iterdir() if p.is_dir() and not p.is_symlink())
    except FileNotFoundError:
        return []
    found: list[Running] = []
    for root in roots:
        try:
            data = json.loads((root / "meta.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        if str(data.get("phase") or "") in _TERMINAL or data.get("outcome"):
            continue
        spec = data.get("spec")
        project = spec.get("project") if isinstance(spec, dict) else None
        found.append(Running(project if isinstance(project, str) else None, read_now(root)))
    return found


def read_inputs(
    settings: Settings, reading: LoadReading, held: int = 0, cpus: int | None = None
) -> Inputs:
    """The :class:`Inputs` now; raises when the memory is unknown.

    ``held`` is the slots the worker's Prefect worker holds: those beyond the job folders found are
    runs that are starting (their job has no ``meta.json`` yet)."""
    if reading.mem_free_gb is None or reading.mem_total_gb is None:
        raise ValueError("memory unknown")
    store = UsageStore(Path(settings.state_dir))
    peaks = {project: expected_peak(records) for project, records in store.all().items()}
    running = running_jobs(Path(settings.scratch))
    return Inputs(
        total_bytes=int(reading.mem_total_gb * GIB),
        available_bytes=int(reading.mem_free_gb * GIB),
        cpus=cpus if cpus is not None else os.cpu_count() or 1,
        running=running,
        peaks=peaks,
        starting=max(0, held - len(running)),
    )


def make_slots(settings: Settings, reading: Callable[[], LoadReading]) -> Slots:
    """The :class:`Slots` of this machine; ``reading()`` is the last memory measurement."""
    return Slots(
        settings.limit,
        settings.min_free_ram_gb,
        lambda held: read_inputs(settings, reading(), held),
    )
