"""The ``sandbox`` guard and capability (SPEC §10.3; M2-E6-S1b).

A host with ``[sandbox] mode`` other than ``none`` must be able to build that sandbox. The guard
runs the probes of :mod:`torca.host.sandbox` and fails hard when they fail, so the host declines
jobs instead of running them unsandboxed (fail closed: it never falls back to ``none``).
:func:`sandbox_capabilities` gives the ``sandbox:<mode>`` facts a host publishes, only when the
probes pass; a project that needs a sandbox uses a route whose ``requires`` names one.
"""

from __future__ import annotations

from collections.abc import Callable

from torca.host.guards import GuardContext, GuardResult
from torca.host.sandbox import SandboxMode, bwrap_works, systemd_user_works

__all__ = ["Probe", "SandboxGuard", "mode_works", "sandbox_capabilities"]

Probe = Callable[[], tuple[bool, str]]
"""A probe such as :func:`torca.host.sandbox.bwrap_works`: ``(ok, reason when not)``."""


def mode_works(
    mode: SandboxMode, *, bwrap: Probe = bwrap_works, systemd: Probe = systemd_user_works
) -> tuple[bool, str]:
    """Whether ``mode`` works on this host, with the reasons when not. ``none`` always works."""
    probes: list[Probe] = []
    if mode in ("systemd", "bwrap+systemd"):
        probes.append(systemd)
    if mode in ("bwrap", "bwrap+systemd"):
        probes.append(bwrap)
    reasons = [reason for ok, reason in (probe() for probe in probes) if not ok]
    return not reasons, "; ".join(reasons)


def sandbox_capabilities(
    mode: SandboxMode, *, bwrap: Probe = bwrap_works, systemd: Probe = systemd_user_works
) -> set[str]:
    """The ``sandbox:`` capabilities for ``mode``: none for ``none`` or a mode that does not work.

    ``bwrap+systemd`` also publishes ``sandbox:bwrap`` and ``sandbox:systemd``, so a route that
    requires one of them matches a host that has both.
    """
    if mode == "none" or not mode_works(mode, bwrap=bwrap, systemd=systemd)[0]:
        return set()
    return {f"sandbox:{part}" for part in (mode, *mode.split("+"))}


class SandboxGuard:
    """The configured ``[sandbox] mode`` must work here (hard; periodic check and per job)."""

    name = "sandbox"

    def __init__(self, *, bwrap: Probe = bwrap_works, systemd: Probe = systemd_user_works) -> None:
        self._bwrap = bwrap
        self._systemd = systemd

    def check(self, ctx: GuardContext) -> GuardResult:
        mode = ctx.host.sandbox.mode
        if mode == "none":
            return GuardResult(name=self.name, ok=True, detail="sandbox mode none")
        ok, reason = mode_works(mode, bwrap=self._bwrap, systemd=self._systemd)
        if not ok:
            return GuardResult(
                name=self.name, ok=False, detail=f"sandbox mode {mode} does not work: {reason}"
            )
        return GuardResult(name=self.name, ok=True, detail=f"sandbox mode {mode} works")
