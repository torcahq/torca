"""Host capabilities: detected facts plus declared ones (SPEC §4.4).

Release 1 detects ``os:``, ``arch:``, ``cpu:``, ``ram_gb:`` and ``wsl``; ``sandbox:<mode>`` is added
when the configured ``[sandbox] mode`` works here. Declared capabilities come from ``host.toml``.
Facts come from a :class:`FactSource` chosen by platform: ``/proc`` on Linux, ``sysctl`` on macOS.
The rule grammar for derived classes (``large-ram``) is Release 2.
"""

from __future__ import annotations

import os
import platform
import re
import subprocess
import sys
from collections.abc import Callable, Collection, Iterable, Sequence
from pathlib import Path
from typing import Protocol

from torca.config.schema import HostConfig
from torca.host.guards_sandbox import sandbox_capabilities

__all__ = [
    "FactSource",
    "LinuxFactSource",
    "MacFactSource",
    "capabilities_of",
    "detect",
    "missing",
    "satisfies",
]

_MEM_TOTAL = re.compile(r"^MemTotal:\s+(\d+)\s*kB", re.MULTILINE)
_SYSCTL = "/usr/sbin/sysctl"  # absolute: a service's PATH may lack /usr/sbin


class FactSource(Protocol):
    """Where detection reads its facts from; tests inject a fake."""

    def system(self) -> str:
        """Lower-case OS name (``linux``, ``darwin``, ``windows``)."""
        ...

    def machine(self) -> str:
        """CPU architecture (``x86_64``, ``aarch64``)."""
        ...

    def cpu_count(self) -> int:
        """Number of logical CPUs."""
        ...

    def ram_bytes(self) -> int | None:
        """Physical memory in bytes, or ``None`` if it cannot be read."""
        ...

    def read_text(self, path: str) -> str | None:
        """Text of a file such as ``/proc/version``, or ``None`` if it cannot be read."""
        ...


class LinuxFactSource:
    """The real source. ``root`` re-bases ``/proc`` paths, so fixtures can stand in for them."""

    def __init__(self, root: Path | None = None) -> None:
        self._root = root

    def system(self) -> str:
        return sys.platform if sys.platform != "win32" else "windows"

    def machine(self) -> str:
        return platform.machine()

    def cpu_count(self) -> int:
        return os.cpu_count() or 1

    def ram_bytes(self) -> int | None:
        meminfo = self.read_text("/proc/meminfo")
        match = _MEM_TOTAL.search(meminfo) if meminfo else None
        return int(match.group(1)) * 1024 if match else None

    def read_text(self, path: str) -> str | None:
        target = self._root / path.lstrip("/") if self._root is not None else Path(path)
        try:
            return target.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None


def _command_output(argv: Sequence[str]) -> str | None:
    try:
        done = subprocess.run(  # noqa: S603 - fixed commands, no shell
            list(argv), capture_output=True, text=True, timeout=5, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


class MacFactSource:
    """The macOS source, which asks ``sysctl``. ``run`` returns a command's output, or ``None``
    if it failed, so fixtures can stand in for the commands."""

    def __init__(self, run: Callable[[Sequence[str]], str | None] = _command_output) -> None:
        self._run = run

    def _sysctl(self, name: str) -> str:
        return (self._run([_SYSCTL, "-n", name]) or "").strip()

    def system(self) -> str:
        return "darwin"

    def machine(self) -> str:
        return self._sysctl("hw.machine") or platform.machine()

    def cpu_count(self) -> int:
        count = self._sysctl("hw.logicalcpu")
        return int(count) if count.isdigit() else os.cpu_count() or 1

    def ram_bytes(self) -> int | None:
        size = self._sysctl("hw.memsize")
        return int(size) if size.isdigit() else None

    def read_text(self, path: str) -> str | None:
        try:
            return Path(path).read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None


def _is_wsl(source: FactSource) -> bool:
    for path in ("/proc/sys/kernel/osrelease", "/proc/version"):
        text = source.read_text(path)
        if text is not None and re.search(r"microsoft|wsl", text, re.IGNORECASE):
            return True
    return False


def detect(source: FactSource | None = None) -> set[str]:
    """Detected capabilities, for example ``{"os:linux", "arch:x86_64", "cpu:8", "ram_gb:15"}``.

    ``ram_gb`` is the physical memory (``MemTotal``; ``hw.memsize`` on macOS) rounded to the
    nearest whole GiB. ``wsl`` is added under WSL.
    """
    if source is None:
        source = MacFactSource() if sys.platform == "darwin" else LinuxFactSource()
    system = source.system()
    system = "linux" if system.startswith("linux") else system
    found = {f"os:{system}", f"arch:{source.machine()}", f"cpu:{source.cpu_count()}"}
    ram = source.ram_bytes()
    if ram is not None:
        found.add(f"ram_gb:{round(ram / 1024**3)}")
    if system == "linux" and _is_wsl(source):
        found.add("wsl")
    return found


def capabilities_of(host: HostConfig, source: FactSource | None = None) -> set[str]:
    """Detected plus declared capabilities of ``host``, with ``sandbox:<mode>`` when it works.

    The sandbox probes run only for a mode other than ``none``
    (:func:`torca.host.guards_sandbox.sandbox_capabilities`). A ``sandbox:…`` declared by hand in
    ``capabilities`` is dropped: only a working probe may publish one.
    """
    declared = {c for c in host.capabilities if not c.startswith("sandbox:")}
    return detect(source) | declared | sandbox_capabilities(host.sandbox.mode)


def missing(requires: Iterable[str], caps: Collection[str]) -> list[str]:
    """What ``requires`` asks for that ``caps`` lacks, in the order asked."""
    have = set(caps)
    return [item for item in requires if item not in have]


def satisfies(requires: Iterable[str], caps: Collection[str]) -> bool:
    """True if every required capability is present (set inclusion)."""
    return not missing(requires, caps)
