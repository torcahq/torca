"""Whether a worker host takes new jobs, and if not why (LOAD-SHOW).

Pure: works on a :class:`~torca.contracts.hostreport.HostReport` and the pauses, reads nothing.
``torca status`` (text and ``--json``) and ``torca metrics`` both use :func:`host_state`, so they
show the same verdict. The states, in the order they are checked (the first that holds wins):

- ``draining``: the host finishes its jobs and takes no new one (``torca worker drain``).
- ``paused``: a pause covers the host (``all`` or ``host:<name>``), or its pause guard failed.
- ``broken``: the host is not accepting for another reason, such as a failed guard or a worker
  child that is not running. A worker too old for the Bridge (its ``version`` check failed) says
  so first, with the command that fixes it: ``too old: 1.5.1 < 1.6.0; run `torca worker upgrade```.
- ``busy``: CPU or memory use is above ``busy_above_pct`` (LOAD-GATE); the reason names which,
  such as ``busy: CPU 72 %``. A busy host with no job still takes one.
- ``full``: every effective slot is used (SLOTS-AUTO).
- ``free``: the host takes new jobs.

A report of an older worker has no load facts (``busy`` is ``None``), so it is never ``busy``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from torca.compat import UPGRADE_COMMAND
from torca.contracts.hostreport import GuardStatus, HostReport
from torca.model import Pause

__all__ = ["STATES", "HostState", "host_state"]

StateName = Literal["free", "full", "busy", "paused", "draining", "broken"]

STATES: tuple[StateName, ...] = ("free", "full", "busy", "paused", "draining", "broken")
"""Every state, for metrics that list each one."""

_REASON_MAX = 80
_NEEDS = re.compile(r"needs torca (\S+) or newer")


@dataclass(frozen=True, slots=True)
class HostState:
    """The verdict on one host: ``state`` is one word; ``reason`` says why the host takes no new
    job (empty when ``free``), short enough for one table cell."""

    state: StateName
    reason: str = ""


def _cut(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= _REASON_MAX else text[: _REASON_MAX - 1] + "…"


def _too_old(report: HostReport, guard: GuardStatus) -> str | None:
    """The reason of a host below the Bridge's minimum version, short enough to keep the command;
    ``None`` for any other failed check.

    The detail is the worker's own (:func:`torca.control.worker.check_compatibility`), of any
    release since 0.2, which names the minimum."""
    needs = _NEEDS.search(guard.detail) if guard.name == "version" else None
    if needs is None:  # another refusal, such as a contract major the Bridge does not speak
        return None
    have = report.version or "?"
    return f"too old: {have} < {needs.group(1).rstrip(';,')}; run `{UPGRADE_COMMAND}`"


def _pause(report: HostReport, pauses: Iterable[Pause], now: datetime) -> str | None:
    for pause in pauses:
        scope = pause.scope
        if not pause.active_at(now):
            continue
        if scope.kind == "all" or (scope.kind == "host" and scope.value == report.host):
            return f"paused ({scope}): {pause.reason.value}"
    for guard in report.guards:
        if guard.name == "pause" and not guard.ok:
            return guard.detail or "paused"
    return None


def host_state(report: HostReport, pauses: Iterable[Pause] = (), *, now: datetime) -> HostState:
    """The state of the host of ``report`` (see the module docstring); ``pauses`` are the
    pauses of the installation, ``now`` the time to judge them at."""
    if report.draining:
        return HostState("draining", "draining")
    paused = _pause(report, pauses, now)
    if paused is not None:
        return HostState("paused", _cut(paused))
    if not report.accepting:
        failed = [g for g in report.guards if not g.ok]
        # The version check first: no other fix helps while the worker is too old.
        failed.sort(key=lambda g: g.name != "version")
        if failed and (too_old := _too_old(report, failed[0])) is not None:
            return HostState("broken", _cut(too_old))
        why = f"{failed[0].name}: {failed[0].detail}" if failed else "not accepting"
        return HostState("broken", _cut(f"broken: {why}"))
    if report.busy:
        return HostState("busy", _cut(f"busy: {report.busy_reason or 'CPU or memory'}"))
    if report.slots.used >= report.slots.limit:
        return HostState("full", f"full: {report.slots.used} of {report.slots.limit} slots used")
    return HostState("free")
