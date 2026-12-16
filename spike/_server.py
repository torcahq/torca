"""Temporary Prefect server and process workers for the M0 spike scripts.

Shared interface (every spike script, and later the M1 integration harness, codes against it):

- ``prefect_server()`` is a context manager that yields a :class:`Server`. It creates a temporary
  ``PREFECT_HOME`` (SQLite), runs ``prefect server start --host 127.0.0.1 --port <free port>``,
  waits for ``/api/health`` and, on exit, stops every process it started (process-group kill)
  and removes the temporary home.
- ``Server.env`` is a scrubbed copy of ``os.environ``: every ``PREFECT_*`` variable is removed,
  then ``PREFECT_API_URL`` and ``PREFECT_HOME`` point at this server. Every child process gets it.
- ``Server.start_worker(pool, name=None, extra_env=None)`` runs
  ``prefect worker start --pool <pool> --type process`` in its own process group and logs to
  ``home/worker-<name>.log``. ``PYTHONPATH`` is the ``spike/`` directory, so a deployment
  entrypoint ``v<nn>_<name>:<flow>`` resolves with no pull steps.
- ``Server.client()`` returns a ``PrefectClient`` (async context manager) bound to ``api_url``.

The current process is also pointed at the server while the context is open (environment and
``temporary_settings``), so that ``run_deployment`` and ``Variable`` calls made by the spike script
itself can never reach a server from the user's environment or profile.

Extras that are not part of the fixed interface but are handy for every script: ``wait_until``,
``deploy`` and ``write_result``.
"""

from __future__ import annotations

import contextlib
import ctypes
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

SPIKE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = SPIKE_DIR / "results"
# Ports other Prefect servers on a shared machine may use (Prefect default, torca default, a dev
# server). Never bind them, never talk to them.
FORBIDDEN_PORTS = {4200, 4210, 4300}

# Settings for every child process (and this process). Only the worker poll interval is shortened
# (it changes pick-up latency, not any timing the results record). Heartbeat, prefetch, foreman and
# cancellation settings stay at their 3.9.8 defaults, so measured timings are the real ones.
BASE_SETTINGS = {
    "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
    "PREFECT_UI_ENABLED": "false",
    "PREFECT_LOGGING_LEVEL": "INFO",
    "PREFECT_WORKER_QUERY_SECONDS": "2",
}


def _free_port() -> int:
    for _ in range(20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = int(s.getsockname()[1])
        if port not in FORBIDDEN_PORTS:
            return port
    raise RuntimeError("could not find a free port")


def _set_pdeathsig() -> None:
    """In the child: get SIGTERM when the spike script dies, so nothing is left behind."""
    if sys.platform.startswith("linux"):
        with contextlib.suppress(Exception):
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.prctl(1, signal.SIGTERM)  # PR_SET_PDEATHSIG


def _descendants(pid: int) -> list[int]:
    """All live descendants of ``pid`` (Linux /proc walk; empty elsewhere)."""
    children: dict[int, list[int]] = {}
    proc = Path("/proc")
    if not proc.exists():
        return []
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
    out: list[int] = []
    stack = [pid]
    while stack:
        for child in children.get(stack.pop(), []):
            out.append(child)
            stack.append(child)
    return out


def _kill_tree(proc: subprocess.Popen[Any], grace: float = 10.0) -> None:
    """SIGTERM the process group (and groups of any descendants), then SIGKILL what is left."""
    if proc.poll() is not None and not _descendants(proc.pid):
        return
    pids = [proc.pid, *_descendants(proc.pid)]
    groups = set()
    for pid in pids:
        with contextlib.suppress(OSError):
            groups.add(os.getpgid(pid))
    own_group = os.getpgid(0)
    groups.discard(own_group)  # never signal the spike script's own group
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for pgid in groups:
            with contextlib.suppress(OSError):
                os.killpg(pgid, sig)
        if sig == signal.SIGTERM:
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=grace)
            deadline = time.monotonic() + grace
            while time.monotonic() < deadline and any(_alive(p) for p in pids[1:]):
                time.sleep(0.2)
    with contextlib.suppress(subprocess.TimeoutExpired):
        proc.wait(timeout=5)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    stat = Path(f"/proc/{pid}/stat")
    with contextlib.suppress(OSError):
        if stat.read_text().rsplit(")", 1)[1].split()[0] == "Z":
            return False
    return True


def scrubbed_env(api_url: str, home: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("PREFECT_")}
    env.update(BASE_SETTINGS)
    env["PREFECT_API_URL"] = api_url
    env["PREFECT_HOME"] = str(home)
    env["PREFECT_PROFILES_PATH"] = str(home / "profiles.toml")
    env["PYTHONUNBUFFERED"] = "1"
    # Spike flows are imported by module name (``v04_self_reschedule:decline_flow``), the way an
    # installed package is: no pull steps, no working directory.
    env["PYTHONPATH"] = str(SPIKE_DIR)
    return env


@dataclass
class Server:
    api_url: str
    home: Path
    env: dict[str, str]
    _procs: list[subprocess.Popen[Any]] = field(default_factory=list, repr=False)

    def popen(
        self, args: list[str], log_name: str, extra_env: dict[str, str] | None = None
    ) -> subprocess.Popen[Any]:
        """Start a child in its own process group with this server's env; stopped on exit."""
        env = {**self.env, **(extra_env or {})}
        log = (self.home / log_name).open("ab")
        proc = subprocess.Popen(
            args,
            env=env,
            cwd=self.home,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            preexec_fn=_set_pdeathsig,
        )
        log.close()
        self._procs.append(proc)
        return proc

    def start_worker(
        self, pool: str, name: str | None = None, extra_env: dict[str, str] | None = None
    ) -> subprocess.Popen[Any]:
        name = name or f"worker-{uuid.uuid4().hex[:6]}"
        args = [
            *_prefect_cmd(),
            "worker",
            "start",
            "--pool",
            pool,
            "--type",
            "process",
            "--name",
            name,
        ]
        return self.popen(args, f"worker-{name}.log", extra_env)

    def stop(self, proc: subprocess.Popen[Any]) -> None:
        _kill_tree(proc)

    def client(self) -> Any:
        from prefect.client.orchestration import PrefectClient

        return PrefectClient(api=self.api_url)

    def log(self, name: str) -> str:
        path = self.home / name
        return path.read_text(errors="replace") if path.exists() else ""

    def stop_all(self) -> None:
        for proc in reversed(self._procs):
            _kill_tree(proc)


def _prefect_cmd() -> list[str]:
    exe = Path(sys.executable).with_name("prefect")
    return [str(exe)] if exe.exists() else [sys.executable, "-m", "prefect"]


def _raise_on_sigterm(signum: int, frame: object) -> None:
    raise SystemExit(128 + signum)


@contextlib.contextmanager
def prefect_server(startup_timeout: float = 90.0) -> Iterator[Server]:
    """Start a throw-away Prefect server on 127.0.0.1 and a free port; clean up on exit."""
    signal.signal(signal.SIGTERM, _raise_on_sigterm)
    home = Path(tempfile.mkdtemp(prefix="torca-spike-"))
    port = _free_port()
    api_url = f"http://127.0.0.1:{port}/api"
    server = Server(api_url=api_url, home=home, env=scrubbed_env(api_url, home))
    saved_env = dict(os.environ)
    try:
        proc = server.popen(
            [*_prefect_cmd(), "server", "start", "--host", "127.0.0.1", "--port", str(port)],
            "server.log",
        )
        deadline = time.monotonic() + startup_timeout
        while True:
            if proc.poll() is not None:
                raise RuntimeError(f"server exited early:\n{server.log('server.log')[-3000:]}")
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"{api_url}/health", timeout=2).status_code == 200:
                    break
            if time.monotonic() > deadline:
                raise RuntimeError(f"server not healthy:\n{server.log('server.log')[-3000:]}")
            time.sleep(0.5)

        # Point this process at the server too (never at the user's environment or profile).
        for key in [k for k in os.environ if k.startswith("PREFECT_")]:
            del os.environ[key]
        os.environ.update(server.env)
        from prefect.settings import PREFECT_API_URL, PREFECT_HOME, temporary_settings

        with temporary_settings(updates={PREFECT_API_URL: api_url, PREFECT_HOME: home}):
            yield server
    finally:
        server.stop_all()
        os.environ.clear()
        os.environ.update(saved_env)
        keep = os.environ.get("SPIKE_KEEP_HOME")
        if keep:
            dest = Path(keep) / home.name
            shutil.copytree(home, dest, ignore=shutil.ignore_patterns("*.db*"))
            print(f"(logs kept in {dest})", file=sys.stderr)
        shutil.rmtree(home, ignore_errors=True)


# ---------------------------------------------------------------------------- helpers


def wait_until(
    predicate: Callable[[], Any], timeout: float, interval: float = 0.5, what: str = "condition"
) -> Any:
    """Poll ``predicate`` until it returns a truthy value; raise TimeoutError otherwise."""
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out after {timeout:.0f} s waiting for {what}")
        time.sleep(interval)


async def await_until(
    predicate: Callable[[], Any], timeout: float, interval: float = 0.5, what: str = "condition"
) -> Any:
    """Async ``wait_until``: ``predicate`` is a coroutine function."""
    import asyncio

    deadline = time.monotonic() + timeout
    while True:
        value = await predicate()
        if value:
            return value
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out after {timeout:.0f} s waiting for {what}")
        await asyncio.sleep(interval)


async def ensure_pool(client: Any, pool: str, queues: list[str] | None = None) -> None:
    """Create a ``process`` work pool (and extra queues) through the client."""
    from prefect.client.schemas.actions import WorkPoolCreate

    await client.create_work_pool(WorkPoolCreate(name=pool, type="process"))
    for queue in queues or []:
        await client.create_work_queue(name=queue, work_pool_name=pool)


async def deploy(
    client: Any,
    flow_name: str,
    deployment_name: str,
    entrypoint: str,
    pool: str,
    **kwargs: Any,
) -> uuid.UUID:
    """Register a deployment with a module entrypoint and no pull steps."""
    flow_id = await client.create_flow_from_name(flow_name)
    return await client.create_deployment(
        flow_id=flow_id,
        name=deployment_name,
        entrypoint=entrypoint,
        work_pool_name=pool,
        pull_steps=[],
        **kwargs,
    )


def prefect_version() -> str:
    import prefect

    return str(prefect.__version__)


def excerpt(text: str, limit: int = 60) -> str:
    lines = text.strip().splitlines()
    if len(lines) > limit:
        lines = [*lines[:limit], f"... ({len(lines) - limit} more lines)"]
    return "\n".join(lines)


def write_result(
    vid: str,
    title: str,
    verdict: str,
    *,
    assumption: str,
    what_was_run: str,
    calls: str,
    observed: str,
    evidence: str,
    fallback: str | None,
    notes: str = "",
) -> Path:
    """Write ``spike/results/<vid>.md`` in the common format."""
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / f"{vid}.md"
    import datetime as _dt

    status = "NOT CONFIRMED" if verdict == "FAILED" else verdict
    settings = ", ".join(f"`{k}={v}`" for k, v in BASE_SETTINGS.items())
    parts = [
        f"# {vid} — {title}",
        "",
        f"- **Verdict**: {status}",
        f"- **Prefect version**: {prefect_version()} "
        "(server and client, SQLite, `process` work pool)",
        f"- **Python**: {sys.version.split()[0]} on {sys.platform}",
        f"- **Run at**: {_dt.datetime.now(_dt.UTC).strftime('%Y-%m-%d %H:%M UTC')}",
        f"- **Settings in every process**: {settings}; everything else at its default",
        f"- **Script**: `spike/{Path(sys.argv[0]).name}` "
        f"(re-run: `uv run python spike/run.py {vid}`)",
        "",
        "## Assumption (SPEC §8.9)",
        "",
        assumption.strip(),
        "",
        "## What was run",
        "",
        what_was_run.strip(),
        "",
        "## Exact client calls",
        "",
        calls.strip(),
        "",
        "## Observed behaviour",
        "",
        observed.strip(),
        "",
        "## Evidence (output excerpt)",
        "",
        "```text",
        excerpt(evidence, 80),
        "```",
        "",
        "## Fallback",
        "",
        (fallback.strip() if fallback else "Not needed: the assumption holds."),
        "",
    ]
    if notes.strip():
        parts += ["## Notes", "", notes.strip(), ""]
    path.write_text("\n".join(parts))
    return path


def table(header: list[str], rows: list[list[Any]]) -> str:
    """A Markdown table (keeps long table rows out of the source lines)."""
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def one_line(text: str, limit: int = 300) -> str:
    """Squash ``text`` into one line for the verdict line that ``run.py`` prints."""
    return " ".join(text.split())[:limit]


class Recorder:
    """Collects evidence lines and echoes them to stdout."""

    def __init__(self) -> None:
        self.lines: list[str] = []

    def __call__(self, *items: Any) -> None:
        line = " ".join(i if isinstance(i, str) else json.dumps(i, default=str) for i in items)
        print(line, flush=True)
        self.lines.append(line)

    @property
    def text(self) -> str:
        return "\n".join(self.lines)
