"""A throw-away Prefect server and subprocesses for integration tests.

What it gives a test:

- :class:`PrefectServer` starts ``prefect server start`` on ``127.0.0.1`` and a free port with a
  temporary ``PREFECT_HOME`` (SQLite), waits for ``/api/health`` and, on
  :meth:`~PrefectServer.stop`, kills every process it started, **including the flow-run
  processes a process worker started**
  (those run in their own process group, so killing the worker's group is not enough).
- :func:`start_process` (also :meth:`PrefectServer.start_process`) starts a worker, a Watchkeeper
  or any helper with its own environment: every inherited ``PREFECT_*`` variable is removed, then
  the server's settings are added, together with the host name and a scratch directory.
- :func:`wait_until` polls a condition and, on timeout, reports the last state it observed.

It never talks to a Prefect server it did not start, and never binds ports 4200, 4210 or 4300.
Logs are written to ``<home>/*.log``; :meth:`PrefectServer.keep_logs` copies them somewhere
that outlives the temporary home.
"""

from __future__ import annotations

import contextlib
import ctypes
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import httpx
from prefect.client.orchestration import PrefectClient

from torca import paths

# Ports other Prefect servers on a shared machine may use (Prefect default, torca default, a dev
# server). Never bind them.
FORBIDDEN_PORTS = frozenset({4200, 4210, 4300})

# Settings for every started process. Only the worker poll interval is shortened (it changes
# pick-up latency, nothing else); heartbeat and cancellation settings stay at Prefect's defaults.
BASE_SETTINGS: Mapping[str, str] = {
    "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
    "PREFECT_UI_ENABLED": "false",
    "PREFECT_LOGGING_LEVEL": "INFO",
    "PREFECT_WORKER_QUERY_SECONDS": "2",
}

HOST_NAME_VAR = "TORCA_HOST_NAME"
SCRATCH_DIR_VAR = "TORCA_SCRATCH_DIR"


_HANDED_OUT: set[int] = set()


def free_port() -> int:
    """A free port on 127.0.0.1, not in :data:`FORBIDDEN_PORTS` and not handed out before.

    (A server that has not bound its port yet must not get it a second time.)
    """
    for _ in range(50):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = int(s.getsockname()[1])
        if port not in FORBIDDEN_PORTS and port not in _HANDED_OUT:
            _HANDED_OUT.add(port)
            return port
    raise RuntimeError("could not find a free port")


def prefect_command() -> list[str]:
    exe = Path(sys.executable).with_name("prefect")
    return [str(exe)] if exe.exists() else [sys.executable, "-m", "prefect"]


def build_env(
    api_url: str,
    home: Path,
    *,
    host_name: str | None = None,
    scratch_dir: Path | None = None,
    extra_env: Mapping[str, str] | None = None,
    parent: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """The environment of a started process.

    Every ``PREFECT_*`` variable of ``parent`` (default: ``os.environ``) and ``TORCA_STATE_DIR``
    are dropped first, so that
    a planted API URL or profile never reaches a child. Then torca's settings are set.
    ``extra_env`` is applied last and must not set ``PREFECT_*`` variables of its own except
    ``PREFECT_*`` tuning knobs a test chooses on purpose.
    """
    source = os.environ if parent is None else parent
    # Nor the state folder a `prefect_io.configure` in this process exported: two workers would
    # share it (and its Watchkeeper lock).
    env = {
        k: v for k, v in source.items() if not k.startswith("PREFECT_") and k != paths.STATE_DIR_VAR
    }
    env.update(BASE_SETTINGS)
    env["PREFECT_API_URL"] = api_url
    env["PREFECT_HOME"] = str(home)
    env["PREFECT_PROFILES_PATH"] = str(home / "profiles.toml")
    env["PYTHONUNBUFFERED"] = "1"
    if host_name is not None:
        env[HOST_NAME_VAR] = host_name
    if scratch_dir is not None:
        env[SCRATCH_DIR_VAR] = str(scratch_dir)
    env.update(extra_env or {})
    return env


# ---------------------------------------------------------------------------- process handling


def _set_pdeathsig() -> None:
    """In the child: get SIGTERM when the test process dies, so nothing is left behind."""
    if sys.platform.startswith("linux"):
        with contextlib.suppress(Exception):
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.prctl(1, signal.SIGTERM)  # PR_SET_PDEATHSIG


def _parent_map() -> dict[int, list[int]]:
    """``{ppid: [pid, ...]}`` of every live process (``/proc`` on Linux, ``ps`` elsewhere)."""
    children: dict[int, list[int]] = {}
    proc = Path("/proc")
    if proc.exists():
        for entry in proc.iterdir():
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_text()
            except OSError:
                continue
            # Field 4 (ppid) comes after the ")" that ends the command name.
            ppid = int(stat.rsplit(")", 1)[1].split()[1])
            children.setdefault(ppid, []).append(int(entry.name))
        return children
    out = subprocess.run(
        ["ps", "-A", "-o", "pid=,ppid="],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    for line in out.splitlines():
        pid_text, ppid_text = line.split()
        children.setdefault(int(ppid_text), []).append(int(pid_text))
    return children


def descendants(pid: int) -> list[int]:
    """All live descendants of ``pid``."""
    children = _parent_map()
    found: list[int] = []
    stack = [pid]
    while stack:
        for child in children.get(stack.pop(), []):
            found.append(child)
            stack.append(child)
    return found


def pid_alive(pid: int) -> bool:
    """True if ``pid`` is a live process (a zombie counts as dead)."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    with contextlib.suppress(OSError, IndexError):
        stat = Path(f"/proc/{pid}/stat").read_text()
        if stat.rsplit(")", 1)[1].split()[0] == "Z":
            return False
    return True


@dataclass
class ManagedProcess:
    """A subprocess started by the harness, in its own process group."""

    name: str
    popen: subprocess.Popen[Any]
    log_path: Path
    # Every pid seen in this process's tree (itself and descendants), for the leak check.
    seen_pids: set[int] = field(default_factory=set)

    @property
    def pid(self) -> int:
        return self.popen.pid

    def poll(self) -> int | None:
        return self.popen.poll()

    def wait(self, timeout: float | None = None) -> int:
        return self.popen.wait(timeout=timeout)

    def log(self) -> str:
        return self.log_path.read_text(errors="replace") if self.log_path.exists() else ""

    def snapshot(self) -> set[int]:
        """Record the pids in this process's tree now; call before it can orphan its children."""
        self.seen_pids.add(self.pid)
        self.seen_pids.update(descendants(self.pid))
        return self.seen_pids

    def stop(self, grace: float = 10.0) -> None:
        """SIGTERM then SIGKILL the whole tree: own group, and the group of every descendant."""
        pids = set(self.snapshot())
        groups: set[int] = set()
        for pid in pids:
            with contextlib.suppress(OSError):
                groups.add(os.getpgid(pid))
        groups.discard(os.getpgid(0))  # never signal the test process's own group
        for sig in (signal.SIGTERM, signal.SIGKILL):
            for pgid in groups:
                with contextlib.suppress(OSError):
                    os.killpg(pgid, sig)
            if sig == signal.SIGTERM:
                with contextlib.suppress(subprocess.TimeoutExpired):
                    self.popen.wait(timeout=grace)
                deadline = time.monotonic() + grace
                while time.monotonic() < deadline and any(pid_alive(p) for p in pids):
                    time.sleep(0.1)
        with contextlib.suppress(subprocess.TimeoutExpired):
            self.popen.wait(timeout=5)

    def alive_pids(self) -> list[int]:
        return sorted(p for p in self.seen_pids if pid_alive(p))


def start_process(
    args: Sequence[str],
    *,
    name: str,
    api_url: str,
    home: Path,
    host_name: str | None = None,
    scratch_dir: Path | None = None,
    extra_env: Mapping[str, str] | None = None,
    cwd: Path | None = None,
) -> ManagedProcess:
    """Start ``args`` in its own process group with torca's environment.

    No ``PREFECT_*`` variable is inherited.

    The log goes to ``<home>/<name>.log``. ``scratch_dir`` (created if missing) is the child's own
    working area and is passed as ``TORCA_SCRATCH_DIR``; the child starts in it unless ``cwd`` is
    given.
    """
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
    env = build_env(
        api_url, home, host_name=host_name, scratch_dir=scratch_dir, extra_env=extra_env
    )
    log_path = home / f"{name}.log"
    with log_path.open("ab") as log:
        popen = subprocess.Popen(  # noqa: S603
            list(args),
            env=env,
            cwd=cwd or scratch_dir or home,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            preexec_fn=_set_pdeathsig,
        )
    proc = ManagedProcess(name=name, popen=popen, log_path=log_path)
    proc.seen_pids.add(popen.pid)
    return proc


# ---------------------------------------------------------------------------- the server


class PrefectServer:
    """``prefect server start`` on 127.0.0.1, a free port, a temporary home and SQLite.

    Use it as a context manager, or call :meth:`start` and :meth:`stop`.
    """

    def __init__(self, *, startup_timeout: float = 90.0, name: str = "prefect") -> None:
        self.startup_timeout = startup_timeout
        self.name = name
        self.home = Path(tempfile.mkdtemp(prefix=f"torca-{name}-")).resolve()
        self.port = free_port()
        self.api_url = f"http://127.0.0.1:{self.port}/api"
        self.processes: list[ManagedProcess] = []
        self._server: ManagedProcess | None = None
        self._stopped = False

    # -- lifecycle

    def start(self, *, wait: bool = True) -> Self:
        """Launch the server; with ``wait=False`` return at once and call :meth:`wait_ready`.

        Launch from the main thread: a child's parent-death signal fires when the *thread* that
        started it exits.
        """
        env_extra = {
            "PREFECT_API_DATABASE_CONNECTION_URL": f"sqlite+aiosqlite:///{self.home / 'prefect.db'}"
        }
        self._server = self.start_process(
            [
                *prefect_command(),
                "server",
                "start",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            name="server",
            extra_env=env_extra,
        )
        if wait:
            self.wait_ready()
        return self

    def wait_ready(self) -> None:
        """Wait for ``/api/health``; stops everything and raises if the server does not come up."""
        assert self._server is not None, "start() first"  # noqa: S101
        deadline = time.monotonic() + self.startup_timeout
        try:
            while True:
                if self._server.poll() is not None:
                    raise RuntimeError(f"server exited early:\n{self._server.log()[-3000:]}")
                with contextlib.suppress(httpx.HTTPError):
                    if httpx.get(f"{self.api_url}/health", timeout=2).status_code == 200:
                        return
                if time.monotonic() > deadline:
                    raise RuntimeError(f"server not healthy:\n{self._server.log()[-3000:]}")
                time.sleep(0.25)
        except BaseException:
            self.stop()
            raise

    def stop(self) -> None:
        """Kill everything this server started (workers first, the server last); idempotent."""
        if self._stopped:
            return
        self._stopped = True
        for proc in reversed(self.processes):
            proc.stop()

    def close(self) -> None:
        """Stop, then remove the temporary home. Call :meth:`keep_logs` first if you want logs."""
        self.stop()
        shutil.rmtree(self.home, ignore_errors=True)

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    # -- processes

    def start_process(
        self,
        args: Sequence[str],
        *,
        name: str,
        host_name: str | None = None,
        scratch_dir: Path | None = None,
        extra_env: Mapping[str, str] | None = None,
        cwd: Path | None = None,
    ) -> ManagedProcess:
        """:func:`start_process` bound to this server; stopped with it."""
        proc = start_process(
            args,
            name=name,
            api_url=self.api_url,
            home=self.home,
            host_name=host_name,
            scratch_dir=scratch_dir,
            extra_env=extra_env,
            cwd=cwd,
        )
        self.processes.append(proc)
        return proc

    def start_worker(
        self,
        pool: str,
        *,
        name: str = "worker",
        host_name: str | None = None,
        extra_env: Mapping[str, str] | None = None,
    ) -> ManagedProcess:
        """``prefect worker start --type process`` with its own scratch dir under the home."""
        return self.start_process(
            [
                *prefect_command(),
                *("worker", "start", "--pool", pool, "--type", "process", "--name", name),
            ],
            name=f"worker-{name}",
            host_name=host_name or name,
            scratch_dir=self.home / "scratch" / name,
            extra_env=extra_env,
        )

    @property
    def env(self) -> dict[str, str]:
        """The environment a started process gets (for a test that sets up the parent process)."""
        return build_env(self.api_url, self.home)

    def all_seen_pids(self) -> set[int]:
        return set().union(*(p.seen_pids for p in self.processes)) if self.processes else set()

    def alive_pids(self) -> list[int]:
        return sorted(p for p in self.all_seen_pids() if pid_alive(p))

    # -- logs

    def log_files(self) -> list[Path]:
        return sorted(self.home.rglob("*.log"))

    def keep_logs(self, dest: Path) -> Path:
        """Copy every ``*.log`` of this server to ``dest`` (created)."""
        dest.mkdir(parents=True, exist_ok=True)
        for path in self.log_files():
            shutil.copy2(path, dest / path.name)
        return dest

    def client(self) -> PrefectClient:
        """A ``PrefectClient`` bound to this server (use as an async context manager)."""
        return PrefectClient(api=self.api_url)


# ---------------------------------------------------------------------------- polling

TIME_SCALE_ENV = "TORCA_TEST_TIME_SCALE"
"""Stretches every wait limit of the slow tests (``wait_until``, the test deadlines and pytest's
per-test limits) by this factor; CI sets 2 because its runners are slower and busier than a
workstation. Values below 1 or not a number count as 1."""


def time_scale() -> float:
    """The factor from :data:`TIME_SCALE_ENV` (at least 1)."""
    try:
        return max(1.0, float(os.environ.get(TIME_SCALE_ENV, "1")))
    except ValueError:
        return 1.0


def scaled(seconds: float) -> float:
    """A wait limit stretched by :func:`time_scale`."""
    return seconds * time_scale()


def wait_until[T](
    predicate: Callable[[], T],
    timeout: float,
    interval: float = 0.5,
    *,
    what: str = "condition",
) -> T:
    """Poll ``predicate`` until it returns a truthy value and return it.

    On timeout, raises ``TimeoutError`` that shows the last observed value (or exception), so a
    failing wait says what the state was, not only that it did not change. ``timeout`` is
    stretched by :func:`time_scale`.
    """
    timeout = scaled(timeout)
    deadline = time.monotonic() + timeout
    last = "<predicate never ran>"
    while True:
        try:
            value = predicate()
        except Exception as exc:
            last = f"raised {exc!r}"
        else:
            if value:
                return value
            last = f"returned {value!r}"
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out after {timeout:g} s waiting for {what}; last: {last}")
        time.sleep(interval)
