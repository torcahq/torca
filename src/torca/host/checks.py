"""``host_checks()``: every check of a pool host in one function (SPEC §5.5, D8).

Used by ``worker check``, ``worker join`` and the Watchkeeper's guard loop, so that the three can
never disagree about what a healthy host is.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path

from torca import paths
from torca.config.schema import HostConfig
from torca.host.guards import (
    DiskFreeGuard,
    Guard,
    GuardContext,
    GuardResult,
    MemoryFreeGuard,
    PauseGuard,
    RunnerAuthGuard,
    SchemaGuard,
    run_guards,
)
from torca.model import Pause
from torca.plugins import CheckResult, RunnerProbe

__all__ = ["HostCheck", "accepting", "blocked_runners", "host_checks"]


class HostCheck(CheckResult):
    """One host check. ``hard`` failures stop intake; with ``runner`` set they stop only that
    runner's queues."""

    name: str
    hard: bool = True
    runner: str | None = None


def _ok(name: str, detail: str) -> HostCheck:
    return HostCheck(name=name, ok=True, detail=detail)


def _prefect(ping: Callable[[], bool | CheckResult]) -> HostCheck:
    try:
        answer = ping()
    except Exception as exc:
        return HostCheck(name="prefect", ok=False, detail=f"Prefect unreachable: {exc}")
    ok, detail = (answer.ok, answer.detail) if isinstance(answer, CheckResult) else (answer, "")
    if ok:
        return _ok("prefect", detail or "reachable")
    return HostCheck(name="prefect", ok=False, detail=detail or "Prefect unreachable")


def _scratch_writable(scratch: Path) -> HostCheck:
    try:
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=scratch):
            pass
    except OSError as exc:
        return HostCheck(name="scratch", ok=False, detail=f"{scratch} is not writable: {exc}")
    return _ok("scratch", f"{scratch} is writable")


def _git() -> HostCheck:
    found = shutil.which("git")
    if found is None:
        return HostCheck(name="git", ok=False, detail="git is not on PATH")
    return _ok("git", found)


def _from_guard(result: GuardResult, runner: str | None = None) -> HostCheck:
    return HostCheck(
        name=result.name, ok=result.ok, detail=result.detail, hard=result.hard, runner=runner
    )


def host_checks(
    host_cfg: HostConfig,
    *,
    prefect_ping: Callable[[], bool | CheckResult],
    probe: Mapping[str, Callable[[], RunnerProbe]],
    state_dir: Path | None = None,
    pauses: Iterable[Pause] = (),
    running_jobs: int = 0,
    guards: Iterable[Guard] | None = None,
    timeout_s: float = 2,
) -> list[CheckResult]:
    """Run every host check: Prefect, scratch, ``git``, each guard, and each runner.

    ``probe`` maps runner names to their ``Runner.probe``. Every failure here is hard, but a
    failure with ``runner`` set (a runner that is missing or logged out) blocks only that runner;
    see :func:`accepting` and :func:`blocked_runners`. ``guards`` replaces the host guards (disk,
    memory, pause, schema), for tests and plug-ins.
    """
    state = state_dir if state_dir is not None else paths.state_dir()
    scratch = Path(host_cfg.scratch) if host_cfg.scratch else paths.data_dir() / "work"
    results: list[HostCheck] = [_prefect(prefect_ping), _scratch_writable(scratch), _git()]

    ctx = GuardContext(
        host=host_cfg, scratch_path=scratch, running_jobs=running_jobs, pauses=list(pauses)
    )
    auth = RunnerAuthGuard(state, probe)
    host_guards: list[Guard] = (
        list(guards)
        if guards is not None
        else [DiskFreeGuard(), MemoryFreeGuard(), PauseGuard(probe), SchemaGuard()]
    )
    results += [_from_guard(r) for r in run_guards(ctx, host_guards, timeout_s)]

    for name in probe:
        present = _Present(auth, name)
        authed = _Authed(auth, name)
        present_r, auth_r = run_guards(ctx, [present, authed], timeout_s)
        results.append(_from_guard(present_r, name))
        if present_r.ok:
            results.append(_from_guard(auth_r, name))
    return list(results)


class _Present:
    def __init__(self, auth: RunnerAuthGuard, runner: str) -> None:
        self.name = f"runner_present:{runner}"
        self._auth, self._runner = auth, runner

    def check(self, ctx: GuardContext) -> GuardResult:
        probe = self._auth.probe(self._runner, ctx)
        if not probe.available:
            return GuardResult(name=self.name, ok=False, detail=probe.detail or "not installed")
        return GuardResult(name=self.name, ok=True, detail=probe.version or "present")


class _Authed:
    def __init__(self, auth: RunnerAuthGuard, runner: str) -> None:
        self.name = f"runner_auth:{runner}"
        self._auth, self._runner = auth, runner

    def check(self, ctx: GuardContext) -> GuardResult:
        return self._auth.check_runner(self._runner, ctx)


def accepting(results: Iterable[CheckResult]) -> bool:
    """True if no host-wide hard check failed (runner-scoped failures do not count)."""
    return not any(
        isinstance(r, HostCheck) and not r.ok and r.hard and r.runner is None for r in results
    )


def blocked_runners(results: Iterable[CheckResult]) -> set[str]:
    """Runners with a hard failure of their own."""
    return {
        r.runner
        for r in results
        if isinstance(r, HostCheck) and not r.ok and r.hard and r.runner is not None
    }
