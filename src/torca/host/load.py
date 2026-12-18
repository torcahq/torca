"""CPU and memory use of the whole host and the busy verdict made from them (LOAD-MEASURE).

No Prefect import. :class:`LoadSampler` reads the machine (Linux and WSL2: ``/proc/stat`` and
``/proc/meminfo``; macOS: ``top`` and ``vm_stat``) and gives percentages of the whole machine, other
programs included. :class:`BusyState` turns them into "busy" with two limits (hysteresis).
A source that cannot be read gives ``None`` ("unknown"), and unknown never makes a host busy.
This module only measures; nothing here changes which jobs are taken.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from torca.host.guards import read_arcstats, vm_stat_available_gb, zfs_reclaimable_gb

__all__ = [
    "TEST_READING_ENV",
    "BusyState",
    "LoadReading",
    "LoadSampler",
    "cpu_ticks",
    "mem_usage",
]

TEST_READING_ENV = "TORCA_TEST_LOAD_FILE"
"""For tests only: a :class:`LoadSampler` built without readers reads its measurement from this
JSON file (the fields of :class:`LoadReading`) at every :meth:`LoadSampler.sample`, instead of
from the machine, so a test with real workers can make a host busy without loading the machine.
A missing or unreadable file is an unknown reading."""

WINDOW_S = 30.0
"""The span CPU use is averaged over."""

_GB = 1024**3


@dataclass(frozen=True)
class LoadReading:
    """One measurement. ``None`` means unknown. Memory sizes are in GiB."""

    cpu_pct: float | None = None
    mem_pct: float | None = None
    mem_free_gb: float | None = None
    mem_total_gb: float | None = None


def cpu_ticks(stat: str) -> tuple[int, int] | None:
    """``(busy, total)`` ticks of the aggregate ``cpu`` line of a ``/proc/stat`` text, or ``None``.

    Idle time is ``idle`` plus ``iowait``. ``guest`` columns are already inside ``user``/``nice``.
    """
    for line in stat.splitlines():
        parts = line.split()
        if parts and parts[0] == "cpu":
            try:
                values = [int(p) for p in parts[1:9]]
            except ValueError:
                return None
            if len(values) < 4:
                return None
            total = sum(values)
            idle = values[3] + (values[4] if len(values) > 4 else 0)
            return total - idle, total
    return None


def _kib(meminfo: str, key: str) -> int | None:
    for line in meminfo.splitlines():
        if line.startswith(key + ":"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return int(parts[1])
    return None


def mem_usage(meminfo: str, arcstats: str = "") -> tuple[float, float, float] | None:
    """``(used percent, available GiB, total GiB)`` of a ``/proc/meminfo`` text, or ``None``.

    With the ``arcstats`` text of ZFS, the part of its cache it gives back counts as available
    (:func:`torca.host.guards.zfs_reclaimable_gb`)."""
    total = _kib(meminfo, "MemTotal")
    available = _kib(meminfo, "MemAvailable")
    if not total or available is None or available > total:
        return None
    total_gb = total / (1024 * 1024)
    available_gb = min(total_gb, available / (1024 * 1024) + zfs_reclaimable_gb(arcstats))
    return 100.0 * (total_gb - available_gb) / total_gb, available_gb, total_gb


_TOP_CPU = re.compile(r"CPU usage:.*?([\d.]+)%\s*idle")


def top_cpu_pct(top: str) -> float | None:
    """CPU percent (100 minus idle) of the last ``CPU usage`` line of macOS ``top`` output."""
    found = _TOP_CPU.findall(top)
    if not found:
        return None
    try:
        return max(0.0, min(100.0, 100.0 - float(found[-1])))
    except ValueError:
        return None


def _read_proc(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def _run(argv: list[str], timeout: float) -> str:
    return subprocess.run(  # noqa: S603 - fixed system commands
        argv, capture_output=True, text=True, timeout=timeout, check=True
    ).stdout


class LoadSampler:
    """Measures CPU and memory use of the whole machine.

    CPU use is an average over about :data:`WINDOW_S` seconds, from the readings kept so far; the
    first call has no window yet and gives ``cpu_pct=None``. Call :meth:`sample` regularly. Every
    reader is a parameter so tests give made-up texts: ``stat``, ``meminfo`` and ``arcstats``
    (Linux; ``arcstats`` is this machine's only when ``meminfo`` is too),
    ``top`` and ``vm_stat`` plus ``memsize`` (macOS; ``top`` is expected to cover a span itself).
    With none given the platform decides.
    """

    def __init__(
        self,
        *,
        stat: Callable[[], str] | None = None,
        meminfo: Callable[[], str] | None = None,
        arcstats: Callable[[], str] | None = None,
        top: Callable[[], str] | None = None,
        vm_stat: Callable[[], str] | None = None,
        memsize: Callable[[], int] | None = None,
        clock: Callable[[], float] = time.monotonic,
        window_s: float = WINDOW_S,
    ) -> None:
        injected = os.environ.get(TEST_READING_ENV)
        no_readers = all(r is None for r in (stat, meminfo, arcstats, top, vm_stat, memsize))
        self._injected = Path(injected) if injected and no_readers else None
        mac = (
            sys.platform == "darwin"
            and stat is None
            and meminfo is None
            and (top is None) == (vm_stat is None)
        ) or top is not None
        self._mac = mac
        if mac:
            self._top = top or (lambda: _run(["/usr/bin/top", "-l", "2", "-n", "0", "-s", "1"], 10))
            self._vm_stat = vm_stat or (lambda: _run(["/usr/bin/vm_stat"], 2))
            self._memsize = memsize or (
                lambda: int(_run(["/usr/sbin/sysctl", "-n", "hw.memsize"], 2).strip())
            )
        else:
            self._stat = stat or (lambda: _read_proc("/proc/stat"))
            self._arcstats = arcstats or (read_arcstats if meminfo is None else lambda: "")
            self._meminfo = meminfo or (lambda: _read_proc("/proc/meminfo"))
        self._clock = clock
        self._window_s = window_s
        self._ticks: list[tuple[float, int, int]] = []
        self._pcts: list[tuple[float, float]] = []

    def sample(self) -> LoadReading:
        """Read the machine now; never raises."""
        if self._injected is not None:
            return _injected_reading(self._injected)
        now = self._clock()
        cpu = self._cpu_mac(now) if self._mac else self._cpu_linux(now)
        mem = self._mem_mac() if self._mac else self._mem_linux()
        if mem is None:
            return LoadReading(cpu_pct=cpu)
        pct, free, total = mem
        return LoadReading(cpu_pct=cpu, mem_pct=round(pct, 1), mem_free_gb=free, mem_total_gb=total)

    # -- Linux

    def _cpu_linux(self, now: float) -> float | None:
        try:
            ticks = cpu_ticks(self._stat())
        except (OSError, ValueError):
            ticks = None
        if ticks is None:
            self._ticks.clear()
            return None
        busy, total = ticks
        if self._ticks and (busy < self._ticks[-1][1] or total < self._ticks[-1][2]):
            self._ticks.clear()  # a counter went backwards: start a new window
        self._ticks.append((now, busy, total))
        # Keep one reading at least a window old as the base, drop the older ones.
        while len(self._ticks) > 2 and self._ticks[1][0] <= now - self._window_s:
            del self._ticks[0]
        _, busy0, total0 = self._ticks[0]
        if len(self._ticks) < 2 or total <= total0:
            return None
        return round(max(0.0, min(100.0, 100.0 * (busy - busy0) / (total - total0))), 1)

    def _mem_linux(self) -> tuple[float, float, float] | None:
        try:
            return mem_usage(self._meminfo(), self._arcstats())
        except (OSError, ValueError):
            return None

    # -- macOS

    def _cpu_mac(self, now: float) -> float | None:
        try:
            pct = top_cpu_pct(self._top())
        except (OSError, ValueError, subprocess.SubprocessError):
            pct = None
        if pct is None:
            return None
        self._pcts.append((now, pct))
        self._pcts = [(t, p) for t, p in self._pcts if t > now - self._window_s]
        return round(sum(p for _, p in self._pcts) / len(self._pcts), 1)

    def _mem_mac(self) -> tuple[float, float, float] | None:
        try:
            available = vm_stat_available_gb(self._vm_stat())
            total = self._memsize() / _GB
        except (OSError, ValueError, subprocess.SubprocessError):
            return None
        if available is None or total <= 0 or available > total:
            return None
        return 100.0 * (total - available) / total, available, total


def _injected_reading(path: Path) -> LoadReading:
    """The reading in ``path`` (:data:`TEST_READING_ENV`); unknown when it cannot be read."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        values = {
            name: None if data.get(name) is None else float(data[name])
            for name in ("cpu_pct", "mem_pct", "mem_free_gb", "mem_total_gb")
        }
    except (OSError, ValueError, TypeError, AttributeError):
        return LoadReading()
    return LoadReading(**values)


class BusyState:
    """Busy when CPU **or** memory is above ``busy_above``; not busy again only when **both** are
    below ``resume_below`` (so a host does not flap around one limit).

    ``busy_above=None`` is "off": never busy. An unknown value (``None``) never makes the host busy
    and does not hold it busy either.
    """

    def __init__(self, busy_above: float | None, resume_below: float) -> None:
        if busy_above is not None and not resume_below < busy_above:
            raise ValueError("resume_below must be below busy_above")
        self.busy_above = busy_above
        self.resume_below = resume_below
        self.busy = False
        self.reason = ""
        """Why the host is busy, such as ``CPU 72 %``; empty when it is not."""

    def update(self, cpu_pct: float | None, mem_pct: float | None) -> bool:
        """Take a new measurement; returns whether the host is busy now."""
        if self.busy_above is None:
            self.busy, self.reason = False, ""
            return False
        # Busy: what is above the upper limit. Already busy: what is not yet below the lower one.
        limit = self.resume_below if self.busy else self.busy_above
        over = [
            (name, value)
            for name, value in (("CPU", cpu_pct), ("memory", mem_pct))
            if value is not None and (value >= limit if self.busy else value > limit)
        ]
        self.busy = bool(over)
        self.reason = ", ".join(f"{name} {value:.0f} %" for name, value in over)
        return self.busy
