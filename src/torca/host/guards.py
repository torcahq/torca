"""Guards of the pool host (SPEC §5.5): the interface and the Release 1 implementations.

A guard is local, fast and free of side effects. :func:`run_guards` runs them with a time limit and
turns a guard that raises or runs over time into a hard failure, so a stuck guard stops intake
instead of letting work through.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from torca.config.schema import HostConfig
from torca.contracts.base import CONTRACT_MAJOR, ContractVersionError, check_schema
from torca.contracts.jobresult import DECLINE_PAUSED
from torca.contracts.jobspec import JobSpec
from torca.model import Pause
from torca.pauses import covers
from torca.plugins import RunnerProbe

__all__ = [
    "DiskFreeGuard",
    "Guard",
    "GuardContext",
    "GuardResult",
    "MemoryFreeGuard",
    "PauseGuard",
    "RunnerAuthGuard",
    "SchemaGuard",
    "clear_auth_failed",
    "default_guards",
    "mark_auth_failed",
    "run_guards",
]

_GB = 1024**3
AUTH_FAILED_FILE = "auth_failed.json"
PROBE_CACHE_FILE = "runner_probes.json"
BAD_PROBE_TTL_S = 30.0
ARCSTATS_PATH = "/proc/spl/kstat/zfs/arcstats"


class GuardContext(BaseModel):
    """What a guard may look at. ``job`` is ``None`` for the periodic check and set for the
    per-job pre-flight."""

    model_config = ConfigDict(frozen=True)

    host: HostConfig
    scratch_path: Path
    running_jobs: int = Field(ge=0)
    job: JobSpec | None = None
    pauses: list[Pause] = Field(default_factory=list)


class GuardResult(BaseModel):
    """The verdict of one guard. A hard failure stops intake on this host; a soft one is only
    reported."""

    model_config = ConfigDict(frozen=True)

    name: str
    ok: bool
    detail: str = ""
    hard: bool = True
    code: str | None = None
    """A machine-readable cause of a failure, for ``JobResult.decline_reason``."""
    scope: str | None = None
    """With ``code`` :data:`DECLINE_PAUSED`: the kind of the pause's scope (``host``, ``all``,
    ...), for ``JobResult.decline_scope``."""


@runtime_checkable
class Guard(Protocol):
    """A local, fast (under 2 s), side-effect-free check on a pool host."""

    name: str

    def check(self, ctx: GuardContext) -> GuardResult:
        """Run the check."""
        ...


def _result(name: str, ok: bool, detail: str) -> GuardResult:
    return GuardResult(name=name, ok=ok, detail=detail)


# ------------------------------------------------------------------------------------- disk_free


class DiskFreeGuard:
    """Free space on scratch and on every ``guards.extra_disk_paths`` (for example the Windows
    drive under WSL2) must be at least ``min_free_disk_gb``."""

    name = "disk_free"

    def __init__(self, free_bytes: Callable[[Path], int] | None = None) -> None:
        self._free_bytes = free_bytes or (lambda path: shutil.disk_usage(path).free)

    def check(self, ctx: GuardContext) -> GuardResult:
        limit = ctx.host.guards.min_free_disk_gb
        paths = [ctx.scratch_path, *(Path(p) for p in ctx.host.guards.extra_disk_paths)]
        low: list[str] = []
        for path in paths:
            try:
                free = self._free_bytes(_existing_parent(path)) / _GB
            except OSError as exc:
                return _result(self.name, False, f"cannot read free space of {path}: {exc}")
            if free < limit:
                low.append(f"{path}: {free:.1f} GB free, need {limit:g}")
        if low:
            return _result(self.name, False, "; ".join(low))
        return _result(self.name, True, f"{len(paths)} path(s) have at least {limit:g} GB free")


def _existing_parent(path: Path) -> Path:
    """The path itself or its nearest existing parent (scratch may not exist yet)."""
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


# ----------------------------------------------------------------------------------- memory_free


def mem_available_gb(meminfo: str) -> float | None:
    """``MemAvailable`` of a ``/proc/meminfo`` text in GiB, or ``None`` if it has none."""
    for line in meminfo.splitlines():
        if line.startswith("MemAvailable:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return int(parts[1]) / (1024 * 1024)
    return None


def zfs_reclaimable_gb(arcstats: str) -> float:
    """What ZFS gives back under memory pressure, in GiB, from its ``arcstats`` text: the size of
    its cache (ARC) above the minimum it keeps. ``0.0`` if the text lacks either value.

    Linux counts the ARC as used memory, unlike the page cache, and ``MemAvailable`` leaves it
    out. It may grow to nearly all of the memory (a scrub, a large read) on an idle machine."""
    values: dict[str, int] = {}
    for line in arcstats.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[0] in ("size", "c_min") and parts[2].isdigit():
            values[parts[0]] = int(parts[2])
    if len(values) < 2:
        return 0.0
    return max(0, values["size"] - values["c_min"]) / _GB


def read_arcstats() -> str:
    """The ``arcstats`` text of this machine; empty without ZFS or when it cannot be read."""
    try:
        return Path(ARCSTATS_PATH).read_text(encoding="utf-8")
    except (OSError, ValueError):
        return ""


def vm_stat_available_gb(vm_stat: str) -> float | None:
    """Free plus inactive pages of a macOS ``vm_stat`` output in GiB, or ``None`` if the text
    lacks the page size or either count."""
    size = re.search(r"page size of (\d+) bytes", vm_stat)
    free = re.search(r"^Pages free:\s+(\d+)\.", vm_stat, re.MULTILINE)
    inactive = re.search(r"^Pages inactive:\s+(\d+)\.", vm_stat, re.MULTILINE)
    if size is None or free is None or inactive is None:
        return None
    return (int(free.group(1)) + int(inactive.group(1))) * int(size.group(1)) / _GB


def _run_vm_stat() -> str:
    return subprocess.run(
        ["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=1, check=True
    ).stdout


class MemoryFreeGuard:
    """Available memory must be at least ``min_free_ram_gb`` (the WSL2 out-of-memory crash, F7).

    Linux reads ``MemAvailable`` and adds what the ZFS cache gives back
    (:func:`zfs_reclaimable_gb`); macOS counts the free and inactive pages of ``vm_stat``.
    Passing ``meminfo`` or ``vm_stat`` picks that reader; with neither, the platform does.
    ``arcstats`` is this machine's only when ``meminfo`` is too.
    """

    name = "memory_free"

    def __init__(
        self,
        meminfo: Callable[[], str] | None = None,
        *,
        vm_stat: Callable[[], str] | None = None,
        arcstats: Callable[[], str] | None = None,
    ) -> None:
        self._arcstats = arcstats or (read_arcstats if meminfo is None else lambda: "")
        if meminfo is None and vm_stat is None and sys.platform == "darwin":
            vm_stat = _run_vm_stat
        self._vm_stat = vm_stat
        self._meminfo = meminfo or (lambda: Path("/proc/meminfo").read_text(encoding="utf-8"))

    def check(self, ctx: GuardContext) -> GuardResult:
        limit = ctx.host.guards.min_free_ram_gb
        source = "/proc/meminfo" if self._vm_stat is None else "vm_stat"
        try:
            if self._vm_stat is None:
                available = mem_available_gb(self._meminfo())
                if available is not None:
                    available += zfs_reclaimable_gb(self._arcstats())
            else:
                available = vm_stat_available_gb(self._vm_stat())
        except (OSError, subprocess.SubprocessError) as exc:
            return _result(self.name, False, f"cannot read {source}: {exc}")
        if available is None:
            missing = "MemAvailable" if self._vm_stat is None else "free and inactive pages"
            return _result(self.name, False, f"{missing} not found in {source}")
        if available < limit:
            return _result(self.name, False, f"{available:.1f} GB available, need {limit:g}")
        return _result(self.name, True, f"{available:.1f} GB available, need {limit:g}")


# ----------------------------------------------------------------------------------- runner_auth


def _read_json(path: Path) -> dict[str, object]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_json(path: Path, data: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def mark_auth_failed(state_dir: Path, runner: str, *, now: datetime | None = None) -> None:
    """Set the sticky auth flag of ``runner`` (an ``auth_expired`` outcome, SPEC §9.1)."""
    path = state_dir / AUTH_FAILED_FILE
    flags = _read_json(path)
    flags[runner] = (now or datetime.now(UTC)).isoformat()
    _write_json(path, flags)


def clear_auth_failed(state_dir: Path, runner: str) -> None:
    """Clear the sticky auth flag of ``runner`` (after a login and a good probe)."""
    path = state_dir / AUTH_FAILED_FILE
    flags = _read_json(path)
    if flags.pop(runner, None) is not None:
        _write_json(path, flags)


def auth_failed_at(state_dir: Path, runner: str) -> str | None:
    """When the sticky flag of ``runner`` was set, or ``None``."""
    value = _read_json(state_dir / AUTH_FAILED_FILE).get(runner)
    return value if isinstance(value, str) else None


def cached_probe(
    state_dir: Path,
    runner: str,
    probe: Callable[[], RunnerProbe],
    *,
    ttl_s: float,
    now: Callable[[], float] = time.time,
) -> RunnerProbe:
    """The probe of ``runner``, cached in ``state_dir`` for ``ttl_s`` seconds; a bad one for at most
    ``BAD_PROBE_TTL_S``, so that a login is noticed soon after it was made."""
    path = state_dir / PROBE_CACHE_FILE
    cache = _read_json(path)
    entry = cache.get(runner)
    if isinstance(entry, dict):
        at = entry.get("at")
        age = now() - at if isinstance(at, int | float) else -1
        if 0 <= age < ttl_s:
            try:
                known = RunnerProbe.model_validate(entry.get("probe"))
            except ValueError:
                known = None
            good = known is not None and known.available and known.authenticated is not False
            if known is not None and (good or age < BAD_PROBE_TTL_S):
                return known
    fresh = probe()
    cache[runner] = {"at": now(), "probe": fresh.model_dump(mode="json")}
    _write_json(path, cache)
    return fresh


class RunnerAuthGuard:
    """Every configured runner must be present and logged in; fails while the sticky auth flag is
    set. Probes are cached per runner for ``guards.probe_ttl_s`` in a file in ``state_dir``.

    With ``runners`` empty the guard passes. The failure is hard for the whole host only through
    :func:`torca.host.checks.host_checks`, which reports one result per runner.
    """

    name = "runner_auth"

    def __init__(
        self,
        state_dir: Path,
        probes: Mapping[str, Callable[[], RunnerProbe]],
        *,
        keys: Mapping[str, str] | None = None,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._state_dir = state_dir
        self._probes = probes
        self._keys = keys or {}
        self._now = now

    def probe(self, runner: str, ctx: GuardContext) -> RunnerProbe:
        """The (cached) probe of ``runner``; keyed by the runner and, with an API key reference,
        that reference."""
        return cached_probe(
            self._state_dir,
            self._keys.get(runner, runner),
            self._probes[runner],
            ttl_s=ctx.host.guards.probe_ttl_s,
            now=self._now,
        )

    def check_runner(self, runner: str, ctx: GuardContext) -> GuardResult:
        """The verdict for one runner, named ``runner_auth:<runner>``."""
        name = f"{self.name}:{runner}"
        key = self._keys.get(runner, runner)
        failed = auth_failed_at(self._state_dir, key)
        if failed is not None:
            what, fix = ("API key", "replace it") if key != runner else ("login", "log in again")
            return _result(name, False, f"{what} of {runner} failed at {failed}; {fix}")
        probe = self.probe(runner, ctx)
        if not probe.available:
            return _result(name, False, f"runner {runner} is not available: {probe.detail}")
        if probe.authenticated is False:
            return _result(name, False, f"runner {runner} is not logged in: {probe.detail}")
        return _result(name, True, probe.detail or "ok")

    def check(self, ctx: GuardContext) -> GuardResult:
        job = ctx.job
        names = [job.runner.name] if job is not None else list(self._probes)
        names = [n for n in names if n in self._probes]
        bad = [r for r in (self.check_runner(n, ctx) for n in names) if not r.ok]
        if bad:
            return _result(self.name, False, "; ".join(r.detail for r in bad))
        return _result(self.name, True, f"{len(names)} runner(s) usable")


# ----------------------------------------------------------------------------------------- pause


class PauseGuard:
    """No active pause may cover this host, one of its runners, or the job's project.

    With a job, :func:`torca.pauses.covers` decides (``all``, ``host:<this host's name>``,
    ``runner:<r>``, ``repo:<r>``, ``account:<provider>/<label>``). In the periodic check
    without a job: ``all``, this host, or ``runner:<r>`` for any of ``runners``.
    """

    name = "pause"

    def __init__(
        self, runners: Iterable[str] = (), *, now: Callable[[], datetime] | None = None
    ) -> None:
        self._runners = frozenset(runners)
        self._now = now or (lambda: datetime.now(UTC))

    def check(self, ctx: GuardContext) -> GuardResult:
        now = self._now()
        job = ctx.job
        runners = {job.runner.name} if job is not None else set(self._runners)
        hits: list[Pause] = []
        for pause in ctx.pauses:
            if not pause.active_at(now):
                continue
            scope = pause.scope
            if job is not None:
                hit = covers(pause, job, ctx.host.name)
            else:
                hit = (
                    scope.kind == "all"
                    or (scope.kind == "host" and scope.value == ctx.host.name)
                    or (scope.kind == "runner" and scope.value in runners)
                )
            if hit:
                hits.append(pause)
        if hits:
            # A pause intake knows of (`all`, project, runner, account) wins over a host pause:
            # the run then waits in `ready` while that pause holds.
            pause = next((p for p in hits if p.scope.kind != "host"), hits[0])
            # Every pause refusal counts nowhere (DECLINE_PAUSED). Intake skips paused projects,
            # runners, accounts and `all`, so such a run is not offered again. It does not skip
            # host pauses: a run declined for one is submitted again only after
            # `decline_delay_s` (policy), and the paused host's worker child takes no new run
            # meanwhile (the Watchkeeper's hold file), so it cannot loop fast.
            return GuardResult(
                name=self.name,
                ok=False,
                detail=f"paused ({pause.scope}): {pause.reason}",
                code=DECLINE_PAUSED,
                scope=pause.scope.kind,
            )
        return _result(self.name, True, "no active pause applies")


# ---------------------------------------------------------------------------------------- schema


class SchemaGuard:
    """The job's ``schema`` major must be one this torca speaks (job pre-flight only)."""

    name = "schema"

    def check(self, ctx: GuardContext) -> GuardResult:
        if ctx.job is None:
            return _result(self.name, True, f"contract major {CONTRACT_MAJOR}")
        try:
            check_schema(ctx.job.schema_, "jobspec")
        except ContractVersionError as exc:
            return _result(self.name, False, str(exc))
        except ValueError as exc:
            return _result(self.name, False, str(exc))
        return _result(self.name, True, f"contract major {CONTRACT_MAJOR}")


# -------------------------------------------------------------------------------------- running


def default_guards(
    state_dir: Path,
    probes: Mapping[str, Callable[[], RunnerProbe]] | None = None,
    probe_keys: Mapping[str, str] | None = None,
) -> list[Guard]:
    """The guards of a job pre-flight, in report order."""
    # here: those modules import this one
    from torca.host.guards_extra import ClockGuard, LoadGuard
    from torca.host.guards_sandbox import SandboxGuard

    probes = probes or {}
    return [
        DiskFreeGuard(),
        MemoryFreeGuard(),
        LoadGuard(),
        ClockGuard(state_dir),
        RunnerAuthGuard(state_dir, probes, keys=probe_keys),
        PauseGuard(probes),
        SchemaGuard(),
        SandboxGuard(),
    ]


def run_guards(
    ctx: GuardContext, guards: Iterable[Guard], timeout_s: float = 2
) -> list[GuardResult]:
    """Run every guard and return one result each, in order.

    A guard that raises, or does not answer within ``timeout_s``, is a hard failure. A timed-out
    guard keeps running in a daemon thread; it is side-effect-free, so that is harmless.
    """
    guards = list(guards)
    slots: list[GuardResult | None] = [None] * len(guards)

    def work(i: int, guard: Guard) -> None:
        try:
            slots[i] = guard.check(ctx)
        except Exception as exc:
            slots[i] = _result(guard.name, False, f"guard raised {type(exc).__name__}: {exc}")

    threads = [
        threading.Thread(target=work, args=(i, g), daemon=True, name=f"guard-{g.name}")
        for i, g in enumerate(guards)
    ]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + timeout_s
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))
    out: list[GuardResult] = []
    for guard, slot in zip(guards, slots, strict=True):
        out.append(slot or _result(guard.name, False, f"guard timed out after {timeout_s:g} s"))
    return out
