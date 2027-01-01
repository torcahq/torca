"""The Watchkeeper (``torca worker run``): keeps one Prefect worker child alive while the host is
healthy (SPEC §3.2, §8.5, R31).

What it does, in order:

- **At start** it kills what a previous instance left behind: the process group of its old worker
  child (recorded in ``<state_dir>/worker-child.json``) and the agent process groups recorded in
  non-terminal ``meta.json`` files, which it then marks ``lost``. Then the **orphan sweep** sets
  every run tagged ``torca-host:<me>`` that is Running or Pending to Crashed (their processes
  belonged to the previous instance; V5 is confirmed, so the tag is there). Then clean-up stage 2.
- **Routes** are computed once at start: ``routes = "auto"`` takes every route queue whose
  ``requires`` is a subset of the host's capabilities (:func:`select_routes`), else the explicit
  list. The child polls ``<route>@<runner>`` (:func:`torca.prefect_io.queue_for`) for every
  runner configured here whose probe says available, and the bare ``<route>`` queue of Release 1
  while ``bridge apply`` keeps it (read again at each child start; docs/queues.md). When the set of
  available runners changes, the child keeps taking work on its old queues until no job runs, or
  for at most :data:`RUNNER_SET_WAIT_S`; then it is held and restarted like a failed check stops
  it (below), so a busy host does not put the new queues off for ever.
- **One child** ``prefect worker start --pool torca --type process --name <host> --limit <limit>
  --work-queue …`` (run as ``python -m torca.host.worker_child``, so that its process worker takes
  only its share of the waiting runs: :mod:`torca.host.spread`) runs in its own process group,
  with an environment that has no inherited ``PREFECT_*`` variable except torca's own
  (:func:`torca.prefect_io.isolated_env`). When it exits on its own it is restarted with
  exponential backoff (:data:`BACKOFF_START_S` doubling up to :data:`BACKOFF_MAX_S`; reset after
  it ran :data:`STABLE_AFTER_S`), and the host checks run again first, so a cause they see keeps
  it stopped.
- **Every 30 s** :func:`torca.host.checks.host_checks` runs. A hard failure writes
  ``<state_dir>/hold`` (:data:`torca.paths.HOLD_FILE`), so the child takes no new run, and stops
  the child once no job is running and no run it may be starting is left (the same test as a
  drain: stopping it while it starts a run would leave that run Pending until
  ``pending_timeout_s``). The file is removed and the child started again once the checks pass.
  The checks also run once at start-up, before any child, so a file left behind never holds a
  healthy host. A pause of this host is such a failure (HOST-PAUSE-SAFE): its waiting runs go to
  other hosts of the route instead of being declined here. Then the host report
  ``torca_host_<name>`` is published.
- **A refused token** (the gateway answers 401, ``torca hosts token revoke``): the child exits on
  its first refused poll (Prefect's worker gives up on a 4xx), and the ``prefect`` check fails with
  :data:`REFUSED_DETAIL`, so the child is not started again; the Watchkeeper logs it and keeps
  calling only every :data:`CHECK_INTERVAL_S`, always refused. The host report cannot be
  published, so ``torca status`` shows the host going stale.
- **Clean-up stage 2** (SPEC §11.7, R24) at start and hourly: a kept ``repo/`` of a finished job is
  deleted once it is older than the job's ``keep_failed_h``; never one of an active job.
- **Sticky auth flag** per runner, ``<state_dir>/auth_failed/<runner>`` (SPEC §9.1): while it is
  set, ``runner_auth:<runner>`` fails. It is cleared by :func:`clear_auth_flag` (what
  ``torca worker check --probe`` calls when the deep probe passes) and, for a ``claude_agent``
  runner with a host login, when ``~/.claude/.credentials.json`` changed since the flag was first
  seen **and** holds a non-empty access token that has not expired (M0 spike, F17: the file also
  changes on routine refreshes, so a change alone is not enough).
- **Version check** at the start of every tick (the variable is read at most every
  :data:`INSTALL_CHECK_TTL_S`): when ``torca_install`` asks for a newer torca than this one
  (:func:`torca.control.worker.check_compatibility`), the child is held at once and stopped like
  for a failed check (once drained), and not started again while the check fails; running jobs
  carry on. The host check ``version`` reports the refusal in the same tick, also while the child
  still waits. An unreadable variable (Prefect down) changes nothing: the last verdict stays.
- **Planned stops** (a failed check, a refused version, a new runner set) all go one way: the hold
  file names every reason left, one a line, and goes only once none is.
- **Drain** (``torca worker drain``): while ``<state_dir>/drain`` exists the host reports
  ``draining`` with no free slot, and no child is started. A running child takes no new run
  (:mod:`torca.host.worker_child` looks at the same file) and is stopped only once no
  job, no flow run of this host and no run of its queues that it may be starting is left (checked
  every :data:`CHECK_INTERVAL_S`), because stopping it kills them (``docs/drain.md``).
- A warning is logged when the wall clock moves backwards or jumps by more than
  ``lease_timeout_s`` against the monotonic clock (WSL2 after sleep).

The V16 fallback (kill the ``pgid`` of a run that turns Cancelling) is not built: V16 is confirmed,
the job flow kills its agent itself (``docs/prefect-notes.md``).
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import torca
from torca import paths
from torca import prefect_io as _prefect_io
from torca.config.schema import HostConfig, RunnerConfig
from torca.contracts.hostreport import (
    DiskInfo,
    GuardStatus,
    HostReport,
    HostSettings,
    MemoryInfo,
    RunnerStatus,
    RunningJob,
    SlotInfo,
)
from torca.contracts.pauses import PausesEnvelope
from torca.core.repo_allow import public_entries
from torca.host import guards as _guards
from torca.host import janitor
from torca.host.capabilities import capabilities_of, satisfies
from torca.host.checks import (
    HostCheck,
    accepting,
    blocked_runners,
    host_checks,
    route_tools,
)
from torca.host.load import BusyState, LoadReading, LoadSampler
from torca.host.load_gate import ENV_VAR as LOAD_GATE_ENV
from torca.host.load_gate import GateSettings
from torca.host.process import kill_group as _kill_group
from torca.host.slots import ENV_VAR as SLOTS_ENV
from torca.host.slots import Settings as SlotsSettings
from torca.host.slots_io import make_slots
from torca.host.workspace import read_job_meta
from torca.model import JobPhase, Outcome, Pause
from torca.paths import DRAIN_FILE, HOLD_FILE
from torca.plugins import CheckResult, RunnerProbe, auth_flag_name, auth_key
from torca.plugins import load as load_plugin
from torca.prefect_io import RouteInfo, RunInfo, StateInfo, StateType, TerminalState

__all__ = [
    "AUTH_FLAG_DIR",
    "BACKOFF_MAX_S",
    "BACKOFF_START_S",
    "CHECK_INTERVAL_S",
    "CLEANUP_INTERVAL_S",
    "DRAIN_FILE",
    "INSTALL_CHECK_TTL_S",
    "INSTANCE_LOCK",
    "REFUSED_DETAIL",
    "STABLE_AFTER_S",
    "AlreadyRunning",
    "Child",
    "Clock",
    "JobMeta",
    "PopenChild",
    "PrefectPort",
    "SystemClock",
    "Watchkeeper",
    "auth_flag_at",
    "auth_flag_path",
    "child_env",
    "clear_auth_flag",
    "credential_file",
    "load_gate_env",
    "read_jobs",
    "select_routes",
    "set_auth_flag",
    "slots_env",
    "slots_settings",
    "spawn_child",
    "worker_command",
    "worker_queues",
]

log = logging.getLogger(__name__)

REFS_INTERVAL_S = 60.0
"""How often the Watchkeeper reads the runners' ``credentials`` references from the route queues."""

CHECK_INTERVAL_S = 30.0
"""How often the host checks run and the host report is published (``host_report_interval``)."""

CLEANUP_INTERVAL_S = 3600.0
"""How often clean-up stage 2 runs."""

INSTALL_CHECK_TTL_S = 60.0
"""How long the Watchkeeper reuses its last read of ``torca_install``."""

TICK_S = 1.0
"""How often the loop looks at the child."""

BACKOFF_START_S = 2.0
"""Delay before the first restart of a child that exited on its own."""

BACKOFF_MAX_S = 60.0
"""Longest delay between two restarts."""

STABLE_AFTER_S = 60.0
"""A child that ran this long resets the backoff when it exits."""

STOP_GRACE_S = 10.0
"""Time a stopped child gets between SIGTERM and SIGKILL."""

RUNNER_SET_WAIT_S = 900.0
"""How long a new runner set waits for a busy host to become idle by itself (the child keeps
taking work meanwhile); then the child takes nothing new, and restarts once it is drained."""

STOP_POLL_S = 5.0
"""Between two questions to Prefect whether a held child may be stopped, outside the checks.
While Prefect cannot answer, only the checks ask: each question can take its whole time-out."""

HOLD_SETTLE_S = 15.0
"""How long the hold must have been in force before "nothing is starting" is believed. The child
looks at the hold file once per poll (Prefect's default of 10 s plus up to 30 % jitter; it inherits
no ``PREFECT_*`` setting), so a poll that began before the hold may still take a run."""

REFUSED_DETAIL = (
    "the gateway refuses this host's token (401); is it revoked? Put a new one "
    "(`torca hosts token add`) in host.toml [bridge] token and restart `torca worker run`"
)
"""Detail of the ``prefect`` check while the gateway answers 401: the child stays stopped."""

AUTH_FLAG_DIR = "auth_failed"
"""``<state_dir>/auth_failed/<runner>``: the sticky per-machine auth flag (SPEC §9.1)."""

CHILD_STATE_FILE = "worker-child.json"
"""Records the running child's process group, so a restarted Watchkeeper can kill a survivor."""

TERMINAL_PHASES = frozenset({JobPhase.REPORTED.value, JobPhase.LOST.value})

_SEEN_SUFFIX = ".seen"
_GB = 1024**3


# ------------------------------------------------------------------------------------ the ports


class PrefectPort(Protocol):
    """The part of :mod:`torca.prefect_io` the Watchkeeper uses (the module or a
    :class:`~torca_testing.fake_prefect_io.FakePrefectIO`)."""

    def find_runs(
        self,
        tags: Iterable[str],
        states: Iterable[StateType] | None = None,
        *,
        limit: int = ...,
        queues: Iterable[str] | None = ...,
    ) -> list[RunInfo]: ...

    def set_run_state(
        self,
        run_id: str,
        state: StateType | TerminalState | StateInfo,
        force: bool = False,
        *,
        message: str | None = None,
    ) -> bool: ...

    def publish_host_report(self, report: HostReport) -> HostReport: ...

    def read_pauses(self) -> PausesEnvelope: ...

    def read_variable(self, name: str) -> Any: ...  # noqa: ANN401 - any JSON value


class Clock(Protocol):
    """Wall and monotonic time, in seconds."""

    def time(self) -> float: ...

    def monotonic(self) -> float: ...


class SystemClock:
    """The real clocks."""

    def time(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.monotonic()


class Child(Protocol):
    """A started worker child."""

    @property
    def pid(self) -> int: ...

    def poll(self) -> int | None:
        """The exit code, or ``None`` while it runs."""
        ...

    def stop(self, grace_s: float) -> None:
        """SIGTERM to its process group, SIGKILL after ``grace_s`` seconds; waits for it."""
        ...


class PopenChild:
    """A child started by :func:`spawn_child`; it leads its own process group."""

    def __init__(self, popen: subprocess.Popen[bytes]) -> None:
        self._popen = popen

    @property
    def pid(self) -> int:
        return self._popen.pid

    def poll(self) -> int | None:
        return self._popen.poll()

    def stop(self, grace_s: float) -> None:
        if self._popen.poll() is not None:
            return
        # Only the child's own group: flow-run processes run in groups of their own (V11) and
        # are left to finish; a restarted Watchkeeper deals with survivors.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self._popen.pid, signal.SIGTERM)
        try:
            self._popen.wait(grace_s)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self._popen.pid, signal.SIGKILL)
            self._popen.wait()


def spawn_child(argv: Sequence[str], env: Mapping[str, str]) -> Child:
    """Start ``argv`` with exactly ``env``, in a new session (its own process group)."""
    popen = subprocess.Popen(  # noqa: S603 - argv built by worker_command(), no shell
        list(argv), env=dict(env), stdin=subprocess.DEVNULL, start_new_session=True
    )
    return PopenChild(popen)


Spawn = Callable[[Sequence[str], Mapping[str, str]], Child]
Checks = Callable[[int], list[CheckResult]]


# --------------------------------------------------------------------------- routes and command


def select_routes(
    host: HostConfig, capabilities: Iterable[str], routes: Mapping[str, RouteInfo]
) -> list[str]:
    """The routes this host subscribes to.

    ``routes = "auto"``: every route in ``routes`` (as :func:`torca.prefect_io.read_routes`
    returns them, in priority order) whose ``requires`` is a subset of ``capabilities``. An
    explicit list is used as it is.
    """
    if host.routes != "auto":
        return list(host.routes)
    caps = set(capabilities)
    return [name for name, info in routes.items() if satisfies(info.requires, caps)]


def worker_queues(
    routes: Iterable[str], runners: Iterable[str], bare: Iterable[str] = ()
) -> list[str]:
    """The work queues of ``routes`` for ``runners`` (``<route>@<runner>``), in order and without
    duplicates; a route in ``bare`` also gets its bare ``<route>`` queue (Release 1, kept by
    ``bridge apply`` while it has runs)."""
    names = list(runners)
    kept = set(bare)
    queues: list[str] = []
    for route in routes:
        candidates = [_prefect_io.queue_for(route, runner) for runner in names]
        if route in kept:
            candidates.append(route)
        for queue in candidates:
            if queue not in queues:
                queues.append(queue)
    return queues


def bare_queues(routes: Mapping[str, RouteInfo]) -> set[str]:
    """The bare ``<route>`` queues (Release 1) among the queues of ``routes``."""
    return {
        name
        for info in routes.values()
        for name in info.queues
        if _prefect_io.parse_queue(name)[1] is None
    }


def prefect_command() -> list[str]:
    """Prefect's CLI with torca's process worker (:mod:`torca.host.worker_child`), in this Python
    environment: ``prefect worker start --type process`` then takes only its share of the waiting
    runs (docs/queues.md)."""
    return [sys.executable, "-m", "torca.host.worker_child"]


def worker_command(
    host: HostConfig,
    queues: Sequence[str],
    *,
    pool: str = _prefect_io.POOL,
    prefect: Sequence[str] | None = None,
) -> list[str]:
    """``prefect worker start --pool <pool> --type process --name <host> --limit <limit>
    --work-queue <q> …`` (SPEC §8.5)."""
    argv = [
        *(prefect if prefect is not None else prefect_command()),
        "worker",
        "start",
        "--pool",
        pool,
        "--type",
        _prefect_io.POOL_TYPE,
        "--name",
        host.name,
        "--limit",
        str(host.limit),
    ]
    for queue in queues:
        argv += ["--work-queue", queue]
    return argv


def child_env(
    api_url: str,
    prefect_home: Path | str,
    parent: Mapping[str, str] | None = None,
    *,
    api_key: str | None = None,
) -> dict[str, str]:
    """The child's environment: ``parent`` without any ``PREFECT_*`` variable, plus torca's own
    Prefect settings (SPEC §8.5, R23, R30).

    ``api_key`` is the host's gateway token (``host.toml [bridge] token``), set as
    ``PREFECT_API_KEY`` so the Prefect worker and its flow runs reach the Bridge through the
    gateway (SPEC §10.1). The job's agent and verify commands never get it: their environment is
    built by :func:`torca.host.process.scrub_env`, which drops every ``PREFECT_*`` variable.
    """
    return _prefect_io.isolated_env(api_url, prefect_home, parent, api_key=api_key)


def load_gate_env(host: HostConfig) -> dict[str, str]:
    """The child's load gate settings (LOAD-GATE, :mod:`torca.host.load_gate`) from
    ``[guards]``; none (gate off) when ``busy_above_pct`` is ``"off"``."""
    g = host.guards
    if g.busy_above_pct is None:
        return {}
    settings = GateSettings(
        busy_above_pct=g.busy_above_pct,
        resume_below_pct=g.resume_below_pct,
        start_step=g.start_step,
        start_settle_s=float(g.start_settle_s),
    )
    return {LOAD_GATE_ENV: settings.to_env()}


def slots_settings(host: HostConfig, scratch: Path, state_dir: Path) -> SlotsSettings | None:
    """The SLOTS-AUTO settings (:mod:`torca.host.slots`); ``None`` with ``slots = "fixed"``."""
    if host.slots != "auto":
        return None
    return SlotsSettings(
        limit=host.limit,
        min_free_ram_gb=host.guards.min_free_ram_gb,
        scratch=str(scratch),
        state_dir=str(state_dir),
    )


def slots_env(host: HostConfig, scratch: Path, state_dir: Path) -> dict[str, str]:
    """The child's SLOTS-AUTO settings; none (it uses ``limit``) with ``slots = "fixed"``."""
    settings = slots_settings(host, scratch, state_dir)
    return {} if settings is None else {SLOTS_ENV: settings.to_env()}


# ------------------------------------------------------------------------------------ job metas


@dataclass(frozen=True)
class JobMeta:
    """What the Watchkeeper reads from one ``<scratch>/jobs/<job>/meta.json``."""

    root: Path
    job_key: str
    phase: JobPhase | str
    """A phase that this version does not know stays as written; the job then counts as running."""
    pgid: int | None
    outcome: Outcome | str | None
    updated_at: float
    """Wall time of the last update (``updated_at``, else the file's mtime)."""
    created_at: float | None
    keep_failed_h: float
    slot: int | None
    data: dict[str, Any] = field(repr=False)

    @property
    def active(self) -> bool:
        """Not finished: the phase is not terminal and no outcome is recorded yet."""
        return self.phase not in TERMINAL_PHASES and self.outcome is None

    @property
    def meta_path(self) -> Path:
        return self.root / "meta.json"


def _iso_ts(value: object) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


def _read_meta(root: Path) -> JobMeta | None:
    path = root / "meta.json"
    try:
        meta = read_job_meta(path)
        mtime = path.stat().st_mtime
    except (OSError, ValueError):
        return None
    keep = meta.keep_failed_h
    return JobMeta(
        root=root,
        job_key=meta.job_key or root.name,
        phase=meta.phase,
        pgid=meta.pgid,
        outcome=meta.outcome or None,
        updated_at=_iso_ts(meta.updated_at) or mtime,
        created_at=_iso_ts(meta.created_at),
        keep_failed_h=keep if keep is not None and keep >= 0 else 48.0,
        slot=meta.slot,
        data=meta.data,
    )


def read_jobs(scratch: Path) -> list[JobMeta]:
    """Every readable ``meta.json`` under ``<scratch>/jobs``, by folder name."""
    jobs_dir = scratch / "jobs"
    try:
        roots = sorted(p for p in jobs_dir.iterdir() if p.is_dir() and not p.is_symlink())
    except OSError:
        return []
    return [meta for root in roots if (meta := _read_meta(root)) is not None]


def _write_meta(job: JobMeta, **fields: object) -> None:
    data = dict(job.data)
    data.update(fields)
    data["updated_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    tmp = job.root / f".meta-{os.getpid()}.json"
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, job.meta_path)


def _boot_time() -> float | None:
    """When this machine booted (``btime`` of ``/proc/stat``), or ``None``."""
    try:
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("btime "):
                return float(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


# ----------------------------------------------------------------------------- sticky auth flag


def auth_flag_path(state_dir: Path, runner: str, credentials: str | None = None) -> Path:
    """``<state_dir>/auth_failed/<runner>``; with an API key reference ``credentials``, the flag of
    that reference (a bad key never blocks the runner's host-login jobs, nor the reverse)."""
    return state_dir / AUTH_FLAG_DIR / auth_flag_name(runner, credentials)


def set_auth_flag(
    state_dir: Path,
    runner: str,
    credentials: str | None = None,
    *,
    now: datetime | None = None,
) -> None:
    """Set the sticky auth flag of ``runner`` (the job core does this on ``auth_expired``)."""
    path = auth_flag_path(state_dir, runner, credentials)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text((now or datetime.now(UTC)).isoformat(timespec="seconds") + "\n", "utf-8")


def auth_flag_at(state_dir: Path, runner: str, credentials: str | None = None) -> datetime | None:
    """When the sticky flag of ``runner`` was set, or ``None`` if it is not set.

    Also honours the flag store of :mod:`torca.host.guards` (``auth_failed.json``).
    """
    path = auth_flag_path(state_dir, runner, credentials)
    if path.is_file():
        with contextlib.suppress(OSError, ValueError):
            text = path.read_text(encoding="utf-8").strip()
            if text:
                parsed = datetime.fromisoformat(text)
                return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
        try:
            return datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
        except OSError:
            return datetime.now(UTC)
    legacy = _guards.auth_failed_at(state_dir, auth_key(runner, credentials))
    if legacy is not None:
        try:
            parsed = datetime.fromisoformat(legacy)
        except ValueError:
            return datetime.now(UTC)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def clear_auth_flag(state_dir: Path, runner: str, credentials: str | None = None) -> bool:
    """Clear the sticky auth flag of ``runner``; True if it was set.

    ``torca worker check --probe`` calls this when the runner's deep probe passes.
    """
    was_set = auth_flag_at(state_dir, runner, credentials) is not None
    path = auth_flag_path(state_dir, runner, credentials)
    path.unlink(missing_ok=True)
    path.with_name(path.name + _SEEN_SUFFIX).unlink(missing_ok=True)
    _guards.clear_auth_failed(state_dir, auth_key(runner, credentials))
    return was_set


def credential_file(cfg: RunnerConfig, environ: Mapping[str, str] | None = None) -> Path | None:
    """The login file whose change may clear the flag, or ``None`` (only a probe clears it).

    Release 1: a ``claude_agent`` runner with ``credentials = "host_login"`` uses
    ``~/.claude/.credentials.json`` (M0 spike, F17).
    """
    if cfg.type != "claude_agent" or cfg.credentials != "host_login":
        return None
    env = os.environ if environ is None else environ
    home = Path(env.get("HOME") or Path.home())
    return home / ".claude" / ".credentials.json"


def _fingerprint(path: Path) -> str:
    try:
        st = path.stat()
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "absent"
    return f"{st.st_mtime_ns}:{digest}"


def _logged_in(path: Path, now: float) -> bool:
    """``claudeAiOauth.accessToken`` is set and ``expiresAt`` (ms) is in the future."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        oauth = data.get("claudeAiOauth") or {}
        token = oauth.get("accessToken")
        expires = oauth.get("expiresAt")
    except (OSError, ValueError, AttributeError):
        return False
    return bool(token) and isinstance(expires, int | float) and expires / 1000 > now


# ---------------------------------------------------------------------------------- watchkeeper


def _default_probe(
    name: str,
    cfg: RunnerConfig,
    state_dir: Path,
    credentials: Callable[[], str] | None = None,
) -> Callable[[], RunnerProbe]:
    """The probe of runner ``name``. ``credentials`` gives the runner's API key REFERENCE as the
    Bridge published it (``host_login`` when none): the probe then looks for that key, not for the
    machine's login."""

    def probe() -> RunnerProbe:
        ref = credentials() if credentials is not None else cfg.credentials
        use = cfg if ref == cfg.credentials else cfg.model_copy(update={"credentials": ref})
        try:
            cls = load_plugin("runner", cfg.type)
        except (ValueError, ImportError) as exc:
            return RunnerProbe(available=False, detail=str(exc))
        try:
            runner: Any = cls(name, use, state_dir=state_dir)
        except TypeError:  # a runner without config (the built-in ``fake``)
            runner = cls()
        result = runner.probe()
        if not isinstance(result, RunnerProbe):
            return RunnerProbe(available=False, detail="probe() returned no RunnerProbe")
        return result

    return probe


INSTANCE_LOCK = "watchkeeper.lock"
"""File in the state folder that one running Watchkeeper holds an ``flock`` on."""


class AlreadyRunning(RuntimeError):
    """Another Watchkeeper holds this host's instance lock."""


class Watchkeeper:
    """One host's Watchkeeper. Drive it with :meth:`run` (or :meth:`start` and :meth:`tick`).

    Every outside effect is a parameter, so that unit tests use fakes: ``io`` (Prefect),
    ``read_routes``, ``spawn`` (the child), ``kill_group`` (surviving process groups),
    ``checks`` (``running_jobs -> results``; default :func:`host_checks`), ``clock``.
    """

    def __init__(
        self,
        host: HostConfig,
        *,
        io: PrefectPort,
        read_routes: Callable[[], Mapping[str, RouteInfo]],
        api_url: str,
        prefect_home: Path,
        state_dir: Path,
        runners: Mapping[str, RunnerConfig] | None = None,
        scratch: Path | None = None,
        capabilities: Iterable[str] | None = None,
        probes: Mapping[str, Callable[[], RunnerProbe]] | None = None,
        spawn: Spawn = spawn_child,
        kill_group: Callable[[int], bool] = _kill_group,
        checks: Checks | None = None,
        clock: Clock | None = None,
        environ: Mapping[str, str] | None = None,
        pool: str = _prefect_io.POOL,
        prefect: Sequence[str] | None = None,
        lease_timeout_s: float = 300,
        check_interval_s: float = CHECK_INTERVAL_S,
        cleanup_interval_s: float = CLEANUP_INTERVAL_S,
        boot_time: Callable[[], float | None] = _boot_time,
        load: LoadSampler | None = None,
        api_key: str | None = None,
        runner_set_wait_s: float = RUNNER_SET_WAIT_S,
    ) -> None:
        self.host = host
        self._api_key = api_key or None
        self.io = io
        self._read_routes = read_routes
        self.api_url = api_url
        self.prefect_home = Path(prefect_home)
        self.state_dir = Path(state_dir)
        self.runners: dict[str, RunnerConfig] = dict(runners or {})
        self.scratch = (
            Path(scratch)
            if scratch is not None
            else Path(host.scratch)
            if host.scratch
            else paths.data_dir() / "work"
        )
        self.capabilities = sorted(
            set(capabilities) if capabilities is not None else capabilities_of(host)
        )
        self.probes: dict[str, Callable[[], RunnerProbe]] = (
            dict(probes)
            if probes is not None
            else {
                n: _default_probe(n, c, self.state_dir, lambda n=n: self.credentials_of(n))  # type: ignore[misc]
                for n, c in self.runners.items()
            }
        )
        self._refs: dict[str, str] = {}
        """Runner → its ``credentials`` reference; the Bridge publishes it in the queues."""
        self._refs_next = 0.0
        self._spawn = spawn
        self._kill_group = kill_group
        self._checks = checks or self._host_checks
        self.clock: Clock = clock or SystemClock()
        self._environ = dict(os.environ if environ is None else environ)
        self.pool = pool
        self._prefect = prefect
        self.lease_timeout_s = lease_timeout_s
        self.check_interval_s = check_interval_s
        self.cleanup_interval_s = cleanup_interval_s
        self.runner_set_wait_s = runner_set_wait_s
        self._boot_time = boot_time
        self._load = load or LoadSampler()
        self._busy = BusyState(host.guards.busy_above_pct, host.guards.resume_below_pct)
        self.load_reading = LoadReading()
        """The last CPU and memory measurement, for the host report. The worker child measures for
        itself before it takes a run (LOAD-GATE, :mod:`torca.host.load_gate`)."""
        slots = slots_settings(host, self.scratch, self.state_dir)
        self._slots = None if slots is None else make_slots(slots, lambda: self.load_reading)
        """SLOTS-AUTO: the same rule the worker child applies; ``None`` with fixed slots."""
        self.slots_limit = host.limit
        """The effective number of slots, updated by :meth:`measure_load`."""

        self.routes: list[str] = []
        self.queues: list[str] = []
        self.runner_set: list[str] = []
        """The runners whose queues the child polls: configured here and available."""
        self._bare: set[str] = set()
        self._tools: dict[str, tuple[str, ...]] = {}
        """The commands each route of this host needs (``[routes.<r>] tools``)."""
        self._runners_pending: list[str] | None = None
        self._runners_since = 0.0
        """When :attr:`_runners_pending` was first seen (monotonic)."""
        self._runners_hold = False
        """Whether the pending runner set holds the child so that it can restart."""
        self._next_stop_poll = 0.0
        self._held_since: float | None = None
        """When the present hold began (monotonic); ``None`` while the child may take work."""
        self.child: Child | None = None
        self.healthy = False
        self._checks_fail = True
        """Until the first check: no child may take work before it."""
        self.results: list[CheckResult] = []
        self.swept = False
        self.last_report: HostReport | None = None
        self._child_started = 0.0
        self._backoff = 0.0
        self._next_start = 0.0
        self._next_check = 0.0
        self._next_cleanup = 0.0
        self._clock_offset: float | None = None
        self._routes_known = False
        self._lock_fd: int | None = None
        self.disk_pressure = False
        """What the janitor last said about free space (``HostReport.disk_pressure``)."""
        self.version_refusal: str | None = None
        """Why ``torca_install`` refuses this torca, or ``None`` while it is compatible."""
        self._next_install_check: float | None = None
        self._was_draining = False
        self._drain_read_failed = False

    # --------------------------------------------------------------------------------- start

    def acquire_instance_lock(self) -> None:
        """Hold ``<state_dir>/watchkeeper.lock`` (an ``flock``) for the life of this object.

        Start-up kills the process groups of unfinished jobs and sets this host's runs to
        Crashed; a second Watchkeeper on the host would do that to the first one's live jobs.
        Raises :class:`AlreadyRunning` when another process holds the lock."""
        if self._lock_fd is not None:
            return
        self.state_dir.mkdir(parents=True, exist_ok=True)
        path = self.state_dir / INSTANCE_LOCK
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise AlreadyRunning(
                f"another Watchkeeper is running on this host (lock {path})"
            ) from None
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode())
        self._lock_fd = fd

    def release_instance_lock(self) -> None:
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None

    def start(self) -> None:
        """Start-up: take the instance lock, kill survivors, orphan sweep, clean-up stage 2,
        compute routes, and set or clear the hold file."""
        self.acquire_instance_lock()
        self.kill_survivors()
        self.sweep_orphans()
        self.cleanup_stage2()
        self._next_cleanup = self.clock.monotonic() + self.cleanup_interval_s
        self.compute_routes()
        # A hold file left by an earlier Watchkeeper must not stop a healthy host, nor may a
        # missing one let a paused host take work: the checks decide it now, before any child
        # starts (HOST-PAUSE-SAFE). The first tick checks again and reports.
        self.check()

    def compute_routes(self) -> list[str]:
        """Compute :attr:`routes` and :attr:`queues` (once, at start)."""
        if self.host.routes == "auto":
            try:
                available = self._read_routes()
            except _prefect_io.PrefectError as exc:
                log.warning("cannot read the routes yet: %s", exc)
                return self.routes
        else:
            available = {}
        self.routes = select_routes(self.host, self.capabilities, available)
        self._bare = bare_queues(available)
        self._tools = {n: i.tools for n, i in available.items() if n in self.routes}
        self.runner_set = self.available_runners()
        self.queues = worker_queues(self.routes, self.runner_set, self._bare)
        if not self.routes:
            log.warning(
                "host %s matches no route (capabilities: %s); the worker will not start",
                self.host.name,
                ", ".join(self.capabilities) or "none",
            )
        elif not self.queues:
            log.warning(
                "no runner is available on host %s; the worker will not start", self.host.name
            )
        else:
            log.info("host %s polls queue(s) %s", self.host.name, ", ".join(self.queues))
        self._routes_known = True
        return self.routes

    def kill_survivors(self) -> list[int]:
        """Kill the old child's group and the agent groups of non-terminal ``meta.json`` files;
        mark those jobs ``lost``. Returns the process groups signalled."""
        killed: list[int] = []
        old = self._read_child_state()
        if old is not None and self._try_kill(old):
            killed.append(old)
        self._child_state_path().unlink(missing_ok=True)
        boot = self._boot_time()
        for job in read_jobs(self.scratch):
            if job.phase in TERMINAL_PHASES:
                continue
            if job.pgid is not None and job.outcome is None:
                # A pgid recorded before the last boot cannot be alive; its number may be reused.
                stale = boot is not None and job.updated_at < boot
                if not stale and self._try_kill(job.pgid):
                    killed.append(job.pgid)
            try:
                _write_meta(job, phase=JobPhase.LOST.value, lost_reason="watchkeeper restarted")
            except OSError as exc:
                log.warning("cannot update %s: %s", job.meta_path, exc)
        return killed

    def _try_kill(self, pgid: int) -> bool:
        try:
            done = self._kill_group(pgid)
        except (ValueError, OSError) as exc:
            log.warning("cannot kill process group %d: %s", pgid, exc)
            return False
        if done:
            log.warning("killed surviving process group %d", pgid)
        return done

    def sweep_orphans(self) -> list[str]:
        """Set every Running or Pending run tagged ``torca-host:<me>`` to Crashed (SPEC §8.5).

        Until this has worked once, the child is not started (a new child's runs would be swept
        too). Returns the run ids.
        """
        crashed = TerminalState(StateType.CRASHED, "Crashed")
        try:
            runs = self.io.find_runs(
                [_prefect_io.host_tag(self.host.name)], [StateType.RUNNING, StateType.PENDING]
            )
            swept: list[str] = []
            for run in runs:
                if self.io.set_run_state(
                    run.id,
                    crashed,
                    force=True,
                    message=f"orphan: the Watchkeeper of {self.host.name} restarted",
                ):
                    swept.append(run.id)
        except _prefect_io.PrefectError as exc:
            log.warning("orphan sweep failed, will retry: %s", exc)
            return []
        if swept:
            log.warning("orphan sweep: %d run(s) set to Crashed", len(swept))
        self.swept = True
        return swept

    def cleanup_stage2(self) -> list[Path]:
        """Delete kept ``repo/`` folders of finished jobs older than their ``keep_failed_h``
        (SPEC §11.7 stage 2). Never touches an active job. Returns the folders deleted."""
        now = self.clock.time()
        deleted: list[Path] = []
        for job in read_jobs(self.scratch):
            repo = job.root / "repo"
            if job.active or not (repo.exists() or repo.is_symlink()):
                continue
            if now - job.updated_at < job.keep_failed_h * 3600:
                continue
            try:
                janitor.rmtree(repo)
            except OSError as exc:
                log.warning("cannot delete %s: %s", repo, exc)
                continue
            deleted.append(repo)
            with contextlib.suppress(OSError):
                _write_meta(job, cleaned_stage2_at=datetime.now(UTC).isoformat(timespec="seconds"))
        if deleted:
            log.info("clean-up stage 2 deleted %d kept checkout(s)", len(deleted))
        return deleted

    # --------------------------------------------------------------------------------- checks

    def running_jobs(self) -> list[JobMeta]:
        """Jobs of this host that are not finished (from ``meta.json``)."""
        return [job for job in read_jobs(self.scratch) if job.active]

    def draining(self) -> bool:
        """Whether the stop file of ``torca worker drain`` exists."""
        return (self.state_dir / DRAIN_FILE).exists()

    def _prefect_ping(self) -> bool | CheckResult:
        try:
            self.io.read_variable(_prefect_io.INSTALL_VARIABLE)
        except _prefect_io.PrefectAuthRefused:
            return CheckResult(ok=False, detail=REFUSED_DETAIL)
        return True

    def _pauses(self) -> list[Pause]:
        try:
            return list(self.io.read_pauses().pauses)
        except (_prefect_io.PrefectError, ValueError):
            return []

    def _host_checks(self, running: int) -> list[CheckResult]:
        return host_checks(
            self.host,
            prefect_ping=self._prefect_ping,
            probe=self.probes,
            probe_keys=self._keyed(),
            state_dir=self.state_dir,
            pauses=self._pauses(),
            running_jobs=running,
        )

    def credentials_of(self, name: str) -> str:
        """The ``credentials`` of runner ``name``: the reference the Bridge published for it, else
        what the local config says (``host_login`` by default). Never a value."""
        return self._refs.get(name) or self.runners[name].credentials

    def _auth_key(self, name: str) -> str:
        return auth_key(name, self.credentials_of(name))

    def _keyed(self) -> dict[str, str]:
        """``runner → probe/flag key`` of the runners with an API key reference."""
        return {n: k for n in self.runners if (k := self._auth_key(n)) != n}

    def _refresh_credentials(self, now: float) -> None:
        """Read the runners' references from the route queues, at most once a minute. A failed
        read keeps the last ones."""
        if now < self._refs_next:
            return
        self._refs_next = now + REFS_INTERVAL_S
        try:
            routes = self._read_routes()
        except _prefect_io.PrefectError as exc:
            log.warning("cannot read the runners' credentials, keeping the last: %s", exc)
            return
        refs: dict[str, str] = {}
        for info in routes.values():
            refs.update({n: r for n, r in info.credentials.items() if n in self.runners})
        self._refs = refs

    def update_auth_flags(self) -> list[str]:
        """Clear flags whose login file changed to a valid login; returns the runners cleared."""
        cleared: list[str] = []
        now = self.clock.time()
        for name, cfg in self.runners.items():
            ref = self.credentials_of(name)
            if auth_flag_at(self.state_dir, name, ref) is None:
                continue
            # An API key has no login file: only a probe clears its flag.
            cred = credential_file(cfg.model_copy(update={"credentials": ref}), self._environ)
            if cred is None:
                continue
            seen_path = auth_flag_path(self.state_dir, name, ref)
            seen_path = seen_path.with_name(seen_path.name + _SEEN_SUFFIX)
            current = _fingerprint(cred)
            try:
                seen = seen_path.read_text(encoding="utf-8").strip()
            except OSError:
                seen_path.parent.mkdir(parents=True, exist_ok=True)
                seen_path.write_text(current + "\n", encoding="utf-8")
                continue
            if current != seen and _logged_in(cred, now):
                clear_auth_flag(self.state_dir, name, ref)
                log.warning("login of runner %s changed and is valid: auth flag cleared", name)
                cleared.append(name)
        return cleared

    def _with_auth_flags(self, results: list[CheckResult]) -> list[CheckResult]:
        out = list(results)
        for name in self.runners:
            ref = self.credentials_of(name)
            at = auth_flag_at(self.state_dir, name, ref)
            if at is None:
                continue
            check_name = f"runner_auth:{name}"
            what, fix = (
                ("login", "log in again")
                if ref == "host_login"
                else ("API key", "replace the API key the runner's `credentials` points to")
            )
            out = [r for r in out if not (isinstance(r, HostCheck) and r.name == check_name)]
            out.append(
                HostCheck(
                    name=check_name,
                    ok=False,
                    runner=name,
                    detail=f"{what} of {name} failed at {at.isoformat(timespec='seconds')}; "
                    f"{fix}, then run `torca worker check --probe`",
                )
            )
        return out

    def check(self) -> bool:
        """Run the host checks and decide whether the child should run; returns that."""
        self.measure_load()
        self._refresh_credentials(self.clock.monotonic())
        self.update_auth_flags()
        running = len(self.running_jobs())
        try:
            results = self._checks(running)
        except Exception as exc:  # a broken check must stop intake, not the Watchkeeper
            log.exception("host checks raised")
            results = [HostCheck(name="checks", ok=False, detail=f"checks raised: {exc}")]
        self.results = self._with_auth_flags(results)
        if (tools := route_tools(self._tools, self._environ.get("PATH"))) is not None:
            self.results.append(tools)
        blocked = blocked_runners(self.results)
        all_blocked = bool(self.runners) and set(self.runners) <= blocked
        # A hard check other than `version` fails: a hold reason of its own.
        self._checks_fail = not accepting(self.results) or all_blocked
        if self.version_refusal is not None:
            self.results.append(HostCheck(name="version", ok=False, detail=self.version_refusal))
        healthy = accepting(self.results) and not all_blocked
        if healthy != self.healthy:
            failed = [
                f"{getattr(r, 'name', '?')}: {r.detail}"
                for r in self.results
                if not r.ok and getattr(r, "hard", True)
            ]
            if healthy:
                log.info("host checks pass")
            else:
                log.warning("host checks fail: %s", "; ".join(failed))
        self.healthy = healthy
        self._sync_hold()
        return healthy

    def _hold_reasons(self) -> list[str]:
        """Why the child must take no new run and stop once it is drained; empty while it may
        work. A pause of this host is a failed hard check (HOST-PAUSE-SAFE)."""
        reasons: list[str] = []
        if self._checks_fail:
            reasons.append("a hard host check fails")
        if self.version_refusal is not None:
            reasons.append(f"this torca is too old for the Bridge: {self.version_refusal}")
        if self._runners_hold:
            reasons.append("the worker restarts for new runner queues")
        return reasons

    def _sync_hold(self) -> list[str]:
        """Write :data:`~torca.paths.HOLD_FILE` (one reason a line) while a reason is left and
        remove it once none is; returns the reasons."""
        reasons = self._hold_reasons()
        if not reasons:
            self._held_since = None
        elif self._held_since is None:
            self._held_since = self.clock.monotonic()
        path = self.state_dir / HOLD_FILE
        text = "".join(r + "\n" for r in reasons)
        try:
            if reasons:
                with contextlib.suppress(OSError):
                    if path.read_text(encoding="utf-8") == text:
                        return reasons
                self.state_dir.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding="utf-8")
            else:
                path.unlink(missing_ok=True)
        except OSError as exc:
            log.warning("cannot %s %s: %s", "write" if reasons else "remove", path, exc)
        return reasons

    def _planned_stop(self, now: float, *, due: bool) -> None:
        """The one way the Watchkeeper stops its child on purpose (a failed hard check, a
        refused version, a new runner set): hold, then stop once :meth:`_drained`. Stopping it
        while it starts a run would leave that run Pending until ``pending_timeout_s`` and its
        ticket ``claimed`` (C5-RETRY-STUCK). The hold must be :data:`HOLD_SETTLE_S` old first, so
        that the child has seen it. Outside the checks (``due``) Prefect is asked at
        most every :data:`STOP_POLL_S`."""
        self._update_runner_hold(now)
        reasons = self._sync_hold()
        if reasons and self.child is not None:
            if self.running_jobs():
                return  # they finish first; no need to ask Prefect
            if self._held_since is None or now < self._held_since + HOLD_SETTLE_S:
                return  # a poll that began before the hold may still take a run
            if not due and now < self._next_stop_poll:
                return
            if not self._drained():
                # A run the child has just taken has no meta.json yet.
                self._next_stop_poll = now + (
                    self.check_interval_s if self._drain_read_failed else STOP_POLL_S
                )
                log.debug("held (%s); the child may be starting a run", "; ".join(reasons))
                return
            log.warning("stopping the worker child: %s", "; ".join(reasons))
            self.stop_child()
        if self._runners_pending is not None and self.child is None:
            self.runner_set, self._runners_pending = self._runners_pending, None
            self._runners_hold = False
            self.queues = worker_queues(self.routes, self.runner_set, self._bare)
            self._sync_hold()

    # ---------------------------------------------------------------------------------- child

    @property
    def child_running(self) -> bool:
        return self.child is not None and self.child.poll() is None

    def _child_state_path(self) -> Path:
        return self.state_dir / CHILD_STATE_FILE

    def _read_child_state(self) -> int | None:
        try:
            data = json.loads(self._child_state_path().read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        pgid = data.get("pgid") if isinstance(data, dict) else None
        return pgid if isinstance(pgid, int) and pgid > 1 else None

    def available_runners(self) -> list[str]:
        """The runners configured here whose (cached) probe says available. A runner whose auth
        flag is set stays: the auth guard declines its jobs."""
        return [name for name in self.runners if self._probe(name).available]

    def _refresh_bare_queues(self) -> None:
        """Read the pool's queues again: the bare ``<route>`` queues ``bridge apply`` keeps, and
        the tools each route needs."""
        try:
            available = self._read_routes()
            self._bare = bare_queues(available)
            self._tools = {n: i.tools for n, i in available.items() if n in self.routes}
        except _prefect_io.PrefectError as exc:
            log.warning("cannot read the queues, keeping the last list: %s", exc)
        self.queues = worker_queues(self.routes, self.runner_set, self._bare)

    def _check_runner_set(self) -> None:
        """Note a change of :meth:`available_runners`; apply it (restart the child on the new
        queues) only while no job runs, else at a later tick."""
        runners = self.available_runners()
        if runners != self.runner_set:
            if self._runners_pending != runners:
                log.info(
                    "available runners changed: %s -> %s",
                    ", ".join(self.runner_set) or "none",
                    ", ".join(runners) or "none",
                )
            if self._runners_pending is None:
                self._runners_since = self.clock.monotonic()
            self._runners_pending = runners
        else:
            self._runners_pending = None
            self._runners_hold = False

    def _update_runner_hold(self, now: float) -> None:
        """Hold the child for a pending runner set once no job runs, or once the set has waited
        :attr:`runner_set_wait_s`, so that a busy host does not put it off for ever. Until then
        the child keeps taking work on its old queues, as before."""
        if self._runners_pending is None or self._runners_hold or self.child is None:
            return
        if not self.running_jobs():
            log.info("restarting the worker child for the new runner queues once it is drained")
        elif now - self._runners_since >= self.runner_set_wait_s:
            log.info(
                "the new runner queues waited %.0f s for a busy host: the child takes nothing "
                "new and restarts once it is drained",
                now - self._runners_since,
            )
        else:
            return
        self._runners_hold = True

    def start_child(self) -> Child | None:
        """Start the worker child now (``None`` if no queue is left to poll)."""
        self._refresh_bare_queues()
        if not self.queues:
            log.warning("no work queue to poll (no runner available); the worker does not start")
            return None
        argv = worker_command(self.host, self.queues, pool=self.pool, prefect=self._prefect)
        env = child_env(self.api_url, self.prefect_home, self._environ, api_key=self._api_key)
        env.pop(LOAD_GATE_ENV, None)
        env.update(load_gate_env(self.host))
        # A stray TORCA_SLOTS (service unit, or a worker started from a job) must not turn on
        # auto slots in the child when this host says slots = "fixed".
        env.pop(SLOTS_ENV, None)
        env.update(slots_env(self.host, self.scratch, self.state_dir))
        child = self._spawn(argv, env)
        self.child = child
        self._child_started = self.clock.monotonic()
        log.info("started the worker child (pid %d)", child.pid)
        try:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            self._child_state_path().write_text(
                json.dumps({"pgid": child.pid, "started_at": self.clock.time()}), "utf-8"
            )
        except OSError as exc:
            log.warning("cannot record the child: %s", exc)
        return child

    def stop_child(self) -> None:
        """Stop the child (not counted as a crash)."""
        child, self.child = self.child, None
        if child is not None:
            child.stop(STOP_GRACE_S)
            log.info("stopped the worker child (pid %d)", child.pid)
        self._child_state_path().unlink(missing_ok=True)

    def _watch_child(self, now: float) -> None:
        child = self.child
        if child is None:
            return
        code = child.poll()
        if code is None:
            return
        self.child = None
        self._child_state_path().unlink(missing_ok=True)
        ran = now - self._child_started
        if ran >= STABLE_AFTER_S or self._backoff == 0:
            self._backoff = BACKOFF_START_S
        else:
            self._backoff = min(self._backoff * 2, BACKOFF_MAX_S)
        self._next_start = now + self._backoff
        self._next_check = now  # check before the restart: a refused token stops it here
        log.warning(
            "the worker child exited with code %s after %.0f s; restart in %.0f s",
            code,
            ran,
            self._backoff,
        )

    def _want_child(self) -> bool:
        return (
            self.healthy
            and self.swept
            and bool(self.queues)
            and self.version_refusal is None
            and not self.draining()
        )

    def _drained(self) -> bool:
        """Whether the child can be stopped without killing anything: no unfinished job, no
        flow run of this host (a job's run still works after its outcome is in ``meta.json``)
        and no run of its queues that the child may be starting. False while Prefect cannot say.
        Used by a drain and when a hard check fails."""
        if self.running_jobs():
            return False
        states = [StateType.PENDING, StateType.RUNNING, StateType.CANCELLING]
        own = _prefect_io.host_tag(self.host.name)
        try:
            busy = bool(self.io.find_runs([own], states)) or (
                bool(self.queues)
                and any(
                    self._may_be_starting_here(run)
                    for run in self.io.find_runs([], states, queues=self.queues)
                )
            )
        except _prefect_io.PrefectError as exc:
            if not self._drain_read_failed:
                log.warning("cannot read the flow runs, the child stays: %s", exc)
                self._drain_read_failed = True
            return False
        self._drain_read_failed = False
        return not busy

    def _may_be_starting_here(self, run: RunInfo) -> bool:
        """Whether a run of this host's queues can be one the child has just claimed. The job
        flow adds the host tag only once it runs, and a run that starts again still carries the
        tag of its earlier host."""
        prefix = _prefect_io.host_tag("")
        if not any(tag.startswith(prefix) for tag in run.tags):
            return True
        if run.state is not None and run.state.type is StateType.PENDING:
            return True
        return run.run_count > 1

    def _check_install(self, now: float) -> None:
        """Read ``torca_install`` (at most every :data:`INSTALL_CHECK_TTL_S`) and refuse to run
        a worker child while it asks for a newer torca than this one."""
        if self._next_install_check is not None and now < self._next_install_check:
            return
        self._next_install_check = now + INSTALL_CHECK_TTL_S
        # Imported here: torca.control.worker imports this module.
        from torca.control import PolicyRefused
        from torca.control.worker import check_compatibility

        try:
            install = self.io.read_variable(_prefect_io.INSTALL_VARIABLE)
        except (_prefect_io.PrefectError, ValueError) as exc:
            log.warning(
                "cannot read %s, keeping the last verdict: %s", _prefect_io.INSTALL_VARIABLE, exc
            )
            return
        if not isinstance(install, dict):
            return  # not published (yet): nothing to check against
        try:
            check_compatibility(install, own_version=torca.__version__)
        except PolicyRefused as exc:
            refusal: str | None = str(exc)
        else:
            refusal = None
        previous, self.version_refusal = self.version_refusal, refusal
        if refusal is not None:
            if previous is None:
                log.error(
                    "this torca is too old for the Bridge, the worker takes nothing new and "
                    "stops once it is drained: %s",
                    refusal,
                )
            if previous != refusal:
                self._next_check = now  # report the refusal in this tick
        elif previous is not None:
            log.info("the Bridge accepts this torca again; the worker starts")
            self._next_check = now

    # ---------------------------------------------------------------------------------- report

    def measure_load(self) -> None:
        """Read CPU and memory use and update the busy state; a failure means unknown."""
        try:
            self.load_reading = self._load.sample()
        except Exception:
            log.exception("cannot measure the host load")
            self.load_reading = LoadReading()
        self._busy.update(self.load_reading.cpu_pct, self.load_reading.mem_pct)
        if self._slots is not None:
            before = self.slots_limit
            self.slots_limit = self._slots.update(self.clock.monotonic())
            if self._slots.error:
                log.debug("slots: using limit %d: %s", self.host.limit, self._slots.error)
            if self.slots_limit != before:
                log.info("slots: %d of at most %d", self.slots_limit, self.host.limit)

    def _memory(self) -> MemoryInfo | None:
        r = self.load_reading
        if r.mem_free_gb is None or r.mem_total_gb is None:
            return None
        return MemoryInfo(free_gb=round(r.mem_free_gb, 2), total_gb=round(r.mem_total_gb, 2))

    def build_report(self) -> HostReport:
        """The host report (SPEC §4.4) from the last check."""
        running = self.running_jobs()
        draining = self.draining()
        # No free slot while draining: every slot counts as used.
        used = max(self.slots_limit, len(running)) if draining else len(running)
        jobs: list[RunningJob] = []
        for job in running:
            with contextlib.suppress(ValueError):
                jobs.append(
                    RunningJob(job_key=job.job_key, phase=JobPhase(job.phase), slot=job.slot)
                )
        guards = [
            GuardStatus(name=str(getattr(r, "name", "check")), ok=r.ok, detail=r.detail)
            for r in self.results
        ]
        runners: dict[str, RunnerStatus] = {}
        for name, cfg in self.runners.items():
            flagged = auth_flag_at(self.state_dir, name, self.credentials_of(name))
            probe = self._probe(name)
            runners[name] = RunnerStatus(
                type=cfg.type,
                available=probe.available,
                # None: this runner cannot tell (a shell command). Not a failure, as in the guard.
                authenticated=(
                    probe.available if probe.authenticated is None else probe.authenticated
                )
                and flagged is None,
                auth_failed_at=flagged,
                version=probe.version,
                detail=probe.detail,
            )
        return HostReport(
            host=self.host.name,
            version=torca.__version__,
            ts=datetime.fromtimestamp(self.clock.time(), tz=UTC),
            accepting=self.healthy and self.child_running and not draining,
            draining=draining,
            routes=list(self.routes),
            capabilities=list(self.capabilities),
            running=jobs,
            slots=SlotInfo(limit=self.slots_limit, used=used, max=self.host.limit),
            guards=guards,
            runners=runners,
            scratch=self._disk(),
            disk_pressure=self.disk_pressure,
            memory=self._memory(),
            cpu_pct=self.load_reading.cpu_pct,
            mem_pct=self.load_reading.mem_pct,
            busy=self._busy.busy if self.host.guards.busy_above_pct is not None else None,
            busy_reason=(self._busy.reason[:64] or None) if self._busy.busy else None,
            settings=self._settings(),
        )

    def _settings(self) -> HostSettings:
        """The effective settings for the report; ``from_file`` names those ``host.toml`` sets."""
        host, guards = self.host, self.host.guards
        from_file: list[str] = [
            k
            for k in ("limit", "slots", "capabilities", "allowed_repos")
            if k in host.model_fields_set
        ]
        from_file += [
            k
            for k in (
                "min_free_disk_gb",
                "min_free_ram_gb",
                "busy_above_pct",
                "resume_below_pct",
                "start_step",
                "start_settle_s",
            )
            if k in guards.model_fields_set
        ]
        return HostSettings(
            limit=host.limit,
            slots_mode=host.slots,
            busy_above_pct=guards.busy_above_pct,
            resume_below_pct=guards.resume_below_pct,
            min_free_disk_gb=guards.min_free_disk_gb,
            min_free_ram_gb=guards.min_free_ram_gb,
            start_step=guards.start_step,
            start_settle_s=int(guards.start_settle_s),
            # Only what host.toml declares: the detected ones are in the report's capabilities.
            capabilities=list(host.capabilities),
            # Never as written: an entry may carry a token (user:token@) or a personal path.
            allowed_repos=public_entries(host.allowed_repos),
            from_file=from_file,
        )

    def _probe(self, name: str) -> RunnerProbe:
        probe = self.probes.get(name)
        if probe is None:
            return RunnerProbe(available=False, detail="no probe")
        try:
            return _guards.cached_probe(
                self.state_dir, self._auth_key(name), probe, ttl_s=self.host.guards.probe_ttl_s
            )
        except Exception as exc:
            return RunnerProbe(available=False, detail=f"probe raised {type(exc).__name__}")

    def _disk(self) -> DiskInfo | None:
        path = self.scratch
        while not path.exists() and path != path.parent:
            path = path.parent
        try:
            usage = shutil.disk_usage(path)
        except OSError:
            return None
        return DiskInfo(
            path=str(self.scratch),
            free_gb=round(usage.free / _GB, 1),
            total_gb=round(usage.total / _GB, 1),
        )

    def publish(self) -> HostReport | None:
        """Build and publish the host report; ``None`` if Prefect refused or is down."""
        report = self.build_report()
        try:
            self.last_report = self.io.publish_host_report(report)
        except (_prefect_io.PrefectError, ValueError) as exc:
            log.warning("cannot publish the host report: %s", exc)
            return None
        return self.last_report

    # ------------------------------------------------------------------------------------ loop

    def _check_clock(self) -> None:
        offset = self.clock.time() - self.clock.monotonic()
        previous, self._clock_offset = self._clock_offset, offset
        if previous is None:
            return
        jump = offset - previous
        if jump < -1.0 or jump > self.lease_timeout_s:
            log.warning(
                "the host clock jumped by %+.0f s (sleep or clock change); "
                "leases and report times may look stale",
                jump,
            )

    def tick(self) -> None:
        """One step of the loop: watch the child, check and report when due, clean up hourly,
        start or stop the child."""
        now = self.clock.monotonic()
        self._check_install(now)
        self._check_clock()
        self._watch_child(now)
        draining = self.draining()
        if draining != self._was_draining:
            self._was_draining = draining
            log.info("drain started" if draining else "drain ended")
            self._next_check = now  # tell the Bridge in this tick
        if now >= self._next_cleanup:
            self.cleanup_stage2()
            self._next_cleanup = now + self.cleanup_interval_s
        if now >= self._next_check:
            self._refresh_credentials(self.clock.monotonic())
            if not self.swept:
                self.sweep_orphans()
            if not self._routes_known:
                self.compute_routes()
            else:
                self._check_runner_set()
            self.check()
            self.relieve_disk()
            self._next_check = now + self.check_interval_s
            due_report = True
        else:
            due_report = False
        self._planned_stop(now, due=due_report)
        if draining and due_report and self.child is not None and self._drained():
            log.info("drained: stopping the worker child")
            self.stop_child()
        if self.child is None and self._want_child() and now >= self._next_start:
            self.start_child()
        if due_report:
            self.publish()
        janitor.maybe_run(
            self.scratch.expanduser(),
            self.state_dir,
            self.clock.time(),
            keep_days=self.host.janitor.job_keep_days,
            console_keep_days=self.host.janitor.console_keep_days,
            interval_s=self.host.janitor.interval_s,
            active_keys=lambda: [job.job_key for job in self.running_jobs()],
            archive=janitor.archive_settings(self.host, self.state_dir),
        )

    def relieve_disk(self) -> bool:
        """Clean-up stage 5: evict finished job folders if scratch is low on space, and set
        :attr:`disk_pressure` for the host report."""
        guard_ok = all(r.ok for r in self.results if getattr(r, "name", "") == "disk_free")
        self.disk_pressure = janitor.relieve(
            self.scratch.expanduser(),
            self.host.guards.min_free_disk_gb,
            guard_ok=guard_ok,
            active_keys=lambda: [job.job_key for job in self.running_jobs()],
            archive=janitor.archive_settings(self.host, self.state_dir),
            mirrors=[Path(p) for p in self.host.janitor.evict_mirrors],
            now=self.clock.time(),
        )
        return self.disk_pressure

    def run_once(self) -> HostReport | None:
        """Start-up, one check and one report; no child is started (``worker run --once``)."""
        self.start()
        try:
            self.check()
            return self.publish()
        finally:
            self.release_instance_lock()

    def run(self, stop: threading.Event, tick_s: float = TICK_S) -> None:
        """Run until ``stop`` is set, then shut down cleanly."""
        self.start()
        try:
            while not stop.is_set():
                self.tick()
                stop.wait(tick_s)
        finally:
            self.shutdown()
            self.release_instance_lock()

    def shutdown(self) -> None:
        """Stop the child and publish a last report that says the host is not accepting."""
        log.info("Watchkeeper shutting down")
        self.stop_child()
        self.healthy = False
        self.publish()
