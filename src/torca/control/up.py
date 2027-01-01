"""``torca up`` and ``torca down``: the whole Bridge on one machine (SPEC §7 ``up``, J0, R6, R23).

``up`` writes a minimal ``torca.toml`` when there is none, starts torca's own Prefect server
(:mod:`torca.prefect_server`) unless an external one is named, runs ``bridge apply`` and starts
``torca bridge run`` and ``torca worker run`` as detached children. Each child gets torca's
isolated Prefect environment, logs to ``<state dir>/<name>.log`` and has its pid in
``<state dir>/<name>.pid``. ``down`` stops what those pid files name; it never signals a process
that is not the torca command the pid file was written for. Both are safe to run again.

With ``[gateway] enabled`` (SPEC §10.1), ``up`` also starts ``torca gateway run`` and refuses a
Prefect bind that is not loopback: worker hosts reach Prefect only through the gateway, each with
its own token.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import FrameType
from urllib.parse import urlsplit

import httpx

from torca import bridge, paths, prefect_server
from torca.cloud.loop import LOCK_FILE as CONNECTOR_LOCK
from torca.cloud.state import STATE_FILE as CONNECTOR_STATE
from torca.cloud.state import load_state
from torca.config.load import (
    CONFIG_VAR,
    HOST_CONFIG_VAR,
    ConfigError,
    load_config,
    load_host_config,
)
from torca.config.schema import HostBridge, TorcaConfig
from torca.config.secrets import SecretError, SecretResolver
from torca.control import ChecksFailed, PrefectUnavailable, ViewModel
from torca.control import bridge as bridge_control
from torca.host import capabilities
from torca.prefect_io import isolated_env

# Process helpers of the server module: the same liveness and group-kill rules for every child.
from torca.prefect_server import (
    _alive,
    _cmdline,
    _is_loopback,
    _kill_group,
    _read_pid,
    _set_pdeathsig,
)
from torca.redact import get_redactor
from torca.store import DB_NAME, Store

__all__ = ["DownView", "StartError", "UpView", "down", "up"]

STOP_TIMEOUT_S = 20.0
"""How long ``down`` waits after SIGTERM before it sends SIGKILL."""

READY_TIMEOUT_S = 120.0
"""How long ``up`` waits for a child to take its lock (the Bridge or the Watchkeeper lock)."""

WEB_SETTLE_S = 10.0
"""How long ``up`` waits for the web app to answer a new connector, or for the connector to exit."""

WATCHKEEPER_LOCK = "watchkeeper.lock"  # torca.host.watchkeeper.INSTANCE_LOCK

DOCS_URL = "https://github.com/torcahq/torca/blob/main/docs"

CONFIG_TEMPLATE = """\
# torca configuration, written by `torca up`. torca changes it again only when you run
# `torca up --bind <another address>` or `torca web connect`.
# Every key: {docs}/configuration.md
# Setting up and running torca: {docs}/operations.md

[bridge]
# Part of every job key: do not change it once tickets have run.
installation = "{installation}"

[prefect]
# The Prefect server of this Bridge (`torca up --bind` serves it).
api_url = "{api_url}"

# Next: add a [publishers.<name>] table and a [projects.<name>] table, see operations.md.
"""

HOST_TEMPLATE = """\
# This machine's worker, written by `torca up`. Every key is in the configuration reference.

[bridge]
api_url = "{api_url}"
"""


class StartError(RuntimeError):
    """A child (the Bridge or the worker) exited before it was ready; the CLI exits 1."""


class UpView(ViewModel):
    """The result of ``up``."""

    config: str
    config_written: bool
    api_url: str
    server: str
    """``started``, ``running`` or ``external``."""
    bridge: str
    """``started`` or ``running``."""
    worker: str
    """``started``, ``running``, ``skipped`` or ``disabled``."""
    gateway: str = "disabled"
    """``started``, ``running`` or ``disabled`` (``[gateway] enabled`` is false)."""
    web: str = "not configured"
    """The connector (``torca web run``): ``started`` (the web app answered it), ``waiting`` (it
    runs, but the web app has not answered yet), ``running`` (also one somebody else runs),
    ``failed`` (it exited, e.g. on a refused token; a note names the log), ``skipped``
    (``--no-web``) or ``not configured`` (no ``[cloud]`` table)."""
    web_url: str | None = None
    """The ``[cloud] url``; ``None`` when not configured."""
    dashboard_url: str
    join_command: str | None
    """What to run on another machine; ``None`` while only this machine reaches the server (a note
    says how to open it)."""
    logs: str
    notes: list[str]


class DownView(ViewModel):
    """The result of ``down``; each part is ``stopped`` or ``not running``."""

    worker: str
    bridge: str
    server: str
    notes: list[str]
    gateway: str = "not running"
    web: str = "not running"


# ----------------------------------------------------------------------------- the config


def config_file(config_path: str | os.PathLike[str] | None) -> Path:
    """The ``torca.toml`` that :func:`torca.config.load.load_config` would read."""
    named = config_path or os.environ.get(CONFIG_VAR)
    return Path(named).expanduser() if named else paths.config_dir() / "torca.toml"


def _api_url(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ConfigError(Path("--external"), [("", "expected an http:// or https:// address")])
    base = url.rstrip("/")
    return base if base.endswith("/api") else base + "/api"


def _bind_of(api_url: str, source: Path) -> str:
    """``HOST:PORT`` that serves ``api_url`` (``[prefect] api_url`` of an existing file)."""
    parts = urlsplit(api_url)
    try:
        port = parts.port
    except ValueError:
        port = None
    if parts.scheme != "http" or not parts.hostname or port is None:
        raise ConfigError(
            source,
            [
                (
                    "prefect.api_url",
                    f"{api_url} is not an http://HOST:PORT address this machine can serve; "
                    "pass --external URL to use that server",
                )
            ],
        )
    host = parts.hostname
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def _check_loopback(bind: str, source: Path) -> None:
    """With ``[gateway] enabled``, Prefect must listen on loopback only (SPEC §10.1)."""
    host = prefect_server.ServerSpec(home=Path(), bind=bind).host
    if not _is_loopback(host):
        raise ConfigError(
            source,
            [
                (
                    "gateway.enabled",
                    f"Prefect would listen on {bind}, but with the gateway enabled it must listen "
                    "on loopback only (worker hosts go through the gateway); use "
                    "`--bind 127.0.0.1:<port>` and set [prefect] api_url to match",
                )
            ],
        )


def _gateway_url(listen: str) -> str:
    return f"http://{listen}"


def gateway_ready(listen: str) -> bool:
    """The gateway at ``listen`` answers ``/healthz``."""
    try:
        return httpx.get(_gateway_url(listen) + "/healthz", timeout=1.0).status_code == 200
    except httpx.HTTPError:
        return False


def _same(a: str, b: str) -> bool:
    return a.rstrip("/") == b.rstrip("/")


def _write_config(path: Path, api_url: str) -> None:
    data = paths.data_dir()
    installation = paths.installation_id(data)
    text = CONFIG_TEMPLATE.format(docs=DOCS_URL, installation=installation, api_url=api_url)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as handle:  # never overwrites
        handle.write(text)


# ---------------------------------------------------------------------------- the children


@dataclass(frozen=True)
class _Child:
    """One torca command ``up`` runs: ``torca <args>``, with ``<name>.pid`` and ``<name>.log``."""

    name: str
    args: tuple[str, ...]
    state: Path

    @property
    def pid_path(self) -> Path:
        return self.state / f"{self.name}.pid"

    @property
    def log_path(self) -> Path:
        return self.state / f"{self.name}.log"

    def is_ours(self, pid: int) -> bool:
        """``pid`` is alive and runs ``torca <args>``."""
        if not _alive(pid):
            return False
        cmd = _cmdline(pid) or []
        n = len(self.args)
        return any(tuple(cmd[i : i + n]) == self.args for i in range(len(cmd) - n + 1))

    def running_pid(self) -> int | None:
        """The pid from the pid file if it is still this command; a stale file is removed."""
        pid = _read_pid(self.pid_path)
        if pid is not None and self.is_ours(pid):
            return pid
        self.pid_path.unlink(missing_ok=True)
        return None


def torca_command() -> list[str]:
    """The ``torca`` script of this interpreter's environment, never one from ``PATH``."""
    exe = Path(sys.executable).with_name("torca")
    if exe.is_file() and os.access(exe, os.X_OK):
        return [str(exe)]
    return [sys.executable, "-c", "from torca.cli.main import app; app()"]


def child_env(
    cfg: TorcaConfig, config_path: Path | None, host_config_path: Path | None
) -> dict[str, str]:
    """torca's isolated Prefect environment (SPEC R23) plus the chosen config files.

    Without the variable ``[prefect] database_url`` names: only the server needs that password.
    """
    env = isolated_env(cfg.prefect.api_url, bridge.prefect_home(cfg))
    ref = cfg.prefect.database_url or ""
    if ref.startswith("env:"):
        env.pop(ref.removeprefix("env:"), None)
    if config_path is not None:
        env[CONFIG_VAR] = str(config_path.expanduser().resolve())
    if host_config_path is not None:
        env[HOST_CONFIG_VAR] = str(host_config_path.expanduser().resolve())
    return env


def _log_tail(path: Path, limit: int = 3000) -> str:
    try:
        return path.read_text(errors="replace")[-limit:]
    except OSError:
        return ""


def _spawn(child: _Child, env: dict[str, str], *, foreground: bool) -> subprocess.Popen[bytes]:
    child.state.mkdir(parents=True, exist_ok=True)
    with child.log_path.open("ab") as log_file:
        popen = subprocess.Popen(  # noqa: S603
            [*torca_command(), *child.args],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=not foreground,
            preexec_fn=_set_pdeathsig if foreground else None,
        )
    tmp = child.pid_path.with_suffix(".pid.tmp")
    tmp.write_text(f"{popen.pid}\n", encoding="utf-8")
    tmp.replace(child.pid_path)
    return popen


def _wait_ready(
    child: _Child, popen: subprocess.Popen[bytes], ready: Callable[[], bool], timeout_s: float
) -> None:
    """Wait until ``ready()``; raise :class:`StartError` if the child exits first."""
    deadline = time.monotonic() + timeout_s
    while not ready():
        code = popen.poll()
        if code is not None:
            child.pid_path.unlink(missing_ok=True)
            raise StartError(
                f"`torca {' '.join(child.args)}` exited with code {code}; "
                f"see {child.log_path}:\n{_log_tail(child.log_path)}"
            )
        if time.monotonic() >= deadline:
            return  # still starting; it keeps running, `torca down` stops it
        time.sleep(0.25)


def lock_held(path: Path) -> bool:
    """Whether another process holds an ``flock`` on ``path``. Creates nothing."""
    try:
        handle = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(handle)
    return False


def _host_config_file(host_config_path: Path | None) -> Path:
    named = host_config_path or os.environ.get(HOST_CONFIG_VAR)
    return Path(named).expanduser() if named else paths.config_dir() / "host.toml"


def _other_bridge_note(host_file: Path, bind: str, api_url: str) -> str | None:
    """Why this machine's worker takes no job after ``torca up --bind <address>``: ``host.toml``
    still names loopback, where the server no longer listens. Any other address may be a name or a
    proxy for this Bridge, so nothing is said about it."""
    listens = bind.rpartition(":")[0].strip("[]")
    if not host_file.exists() or listens in ("0.0.0.0", "::", "") or _is_loopback(listens):  # noqa: S104
        return None
    try:
        theirs = load_host_config(host_file).bridge.api_url
    except ConfigError:
        return None  # the worker itself says so; a note must not stop `torca up`
    if not _is_loopback(urlsplit(theirs).hostname or ""):
        return None
    return (
        f"the worker of this machine connects to {theirs}, but the server listens on {bind} only, "
        f"so it takes no job; set [bridge] api_url to {api_url} in {host_file}, then run "
        "`torca down` and `torca up`"
    )


def _set_api_urls(
    edits: Sequence[tuple[Path, str, Callable[[str], object]]], api_url: str, notes: list[str]
) -> Callable[[], None]:
    """Write the new address into every ``(file, table, loader)``, or into none of them. Returns
    what puts the old files back."""
    from torca.control import cloud  # a cycle otherwise: cloud's users import this module

    texts: list[tuple[Path, str, str, str, Callable[[str], object]]] = []
    for path, table, load in edits:
        try:
            old = path.read_text(encoding="utf-8")
            texts.append((path, table, old, cloud.set_api_url(old, table, api_url), load))
        except (ChecksFailed, OSError) as error:
            raise ConfigError(path, [(f"{table}.api_url", str(error))]) from None
    written: list[tuple[Path, str]] = []

    def undo() -> None:
        for path, old in written:
            with contextlib.suppress(OSError):
                cloud.replace_checked(path, old, lambda _: None)
        written.clear()

    said = []
    for path, table, old, new, load in texts:
        try:
            cloud.replace_checked(path, new, load)
        except (ConfigError, OSError) as error:
            undo()
            if isinstance(error, ConfigError):
                raise
            problem = f"cannot be changed to {api_url}: {error}"
            raise ConfigError(path, [(f"{table}.api_url", problem)]) from None
        written.append((path, old))
        said.append(f"set [{table}] api_url to {api_url} in {path}")
    notes += said
    return undo


def _move_server(
    path: Path, host_file: Path, cfg: TorcaConfig, bind: str, api_url: str, notes: list[str]
) -> Callable[[], None]:
    """``torca up --bind`` with another address than ``torca.toml`` names: change it there, and in
    ``host.toml`` when this machine's worker used the old one. Refused while anything runs, since
    it would stay on the old address. Returns what undoes it."""
    data = paths.data_dir(cfg.bridge.data_dir)
    spec = prefect_server.ServerSpec(home=prefect_server.default_home(data), bind=bind)
    running = [
        name
        for name, runs in (
            ("the Prefect server", prefect_server.status(spec).running),
            ("the Bridge", bridge.bridge_running(data)),
            ("the worker", lock_held(paths.state_dir() / WATCHKEEPER_LOCK)),
        )
        if runs
    ]
    old = cfg.prefect.api_url
    if running:
        raise ConfigError(
            path,
            [
                (
                    "prefect.api_url",
                    f"is {old} and torca still uses it ({', '.join(running)} runs); run "
                    f"`torca down` (and stop any service of yours), then `torca up --bind {bind}`",
                )
            ],
        )
    edits: list[tuple[Path, str, Callable[[str], object]]] = [(path, "prefect", load_config)]
    # a broken host.toml stops here, with nothing changed
    if host_file.exists() and _same(load_host_config(host_file).bridge.api_url, old):
        edits.append((host_file, "bridge", load_host_config))
    return _set_api_urls(edits, api_url, notes)


def _write_host(host_file: Path, api_url: str, notes: list[str]) -> str | None:
    """Write a ``host.toml`` with this Bridge's address; the reason when that is not possible."""
    try:
        host_file.parent.mkdir(parents=True, exist_ok=True)
        host_file.write_text(HOST_TEMPLATE.format(api_url=api_url), encoding="utf-8")
    except OSError as error:
        return (
            f"{host_file} cannot be written ({error.strerror}); make its folder writable, or name "
            "another file with --host-config, then run `torca up` again"
        )
    notes.append(f"wrote {host_file}, so that the worker of this machine uses {api_url}")
    return None


def _agent_notes(cfg: TorcaConfig) -> list[str]:
    """One note per configured agent that is missing or not logged in: the worker takes none of its
    tickets, and nothing else on the terminal says why. It only looks, and never raises."""
    from torca.control.worker import make_runner  # that module imports this one

    notes: list[str] = []
    for name, runner in cfg.runners.items():
        try:
            probe = make_runner(name, runner, paths.state_dir()).probe()
            available, authenticated, detail = probe.available, probe.authenticated, probe.detail
        except Exception as error:  # a plug-in's fault must not stop `torca up`
            available, authenticated, detail = False, None, str(error)
        if available and authenticated is not False:
            continue
        state = "not logged in" if available else "not available"
        notes.append(
            f"the agent {name} is {state} on this machine, so this worker takes none of its "
            f"tickets yet: {detail}"
        )
    return notes


# ------------------------------------------------------------------------------------- up


def _database(cfg: TorcaConfig, source: Path) -> prefect_server.DatabaseUrl | None:
    """Resolve ``[prefect] database_url`` and register its password with the redactor."""
    ref = cfg.prefect.database_url
    if ref is None:
        return None
    try:
        database = prefect_server.parse_database_url(
            SecretResolver().resolve(ref).get_secret_value()
        )
    except (SecretError, ValueError) as error:
        raise ConfigError(source, [("prefect.database_url", str(error))]) from None
    for secret in prefect_server.database_secrets(database.url):
        get_redactor().register(secret)
    return database


def _server(
    cfg: TorcaConfig,
    bind: str,
    data: Path,
    source: Path,
    *,
    foreground: bool,
    progress: Callable[[str], None] | None,
) -> tuple[str, prefect_server.ServerSpec]:
    spec = prefect_server.ServerSpec(
        home=prefect_server.default_home(data), bind=bind, ui_url=cfg.prefect.ui_url
    )
    current = prefect_server.status(spec)
    timeout_s = (
        prefect_server.DATABASE_STARTUP_TIMEOUT_S
        if cfg.prefect.database_url
        else prefect_server.STARTUP_TIMEOUT_S
    )
    if current.running:
        deadline = time.monotonic() + timeout_s
        while not current.healthy:
            if time.monotonic() >= deadline or not current.running:
                raise PrefectUnavailable(
                    f"torca's Prefect server (pid {current.pid}) runs but {spec.health_url} "
                    f"does not answer; see {spec.log_path}"
                )
            time.sleep(0.5)
            current = prefect_server.status(spec)
        return "running", spec
    database = _database(cfg, source)
    try:
        if database is not None:
            tls = cfg.prefect.database_tls
            spec = replace(
                spec, database_url=database.url, database_tls=database.tls if tls is None else tls
            )
            if progress is not None:
                progress(f"waiting for the database at {database.shown}")
            prefect_server.wait_for_database(
                database.host, database.port, cfg.prefect.database_wait_s
            )
        prefect_server.start(spec, foreground=foreground, timeout_s=timeout_s)
    except prefect_server.ServerError as error:
        raise PrefectUnavailable(str(error)) from None
    return "started", spec


def up(
    config_path: Path | None,
    host_config_path: Path | None = None,
    *,
    bind: str | None = None,
    external: str | None = None,
    worker: bool = True,
    foreground: bool = False,
    web: bool = True,
    on_ready: Callable[[UpView], None] | None = None,
    progress: Callable[[str], None] | None = None,
) -> UpView:
    """Start the server, apply, start the Bridge and the worker; see the module docstring.

    With another ``bind`` than ``torca.toml`` names, the address is changed there and in
    ``host.toml``. Raises :class:`ConfigError` when torca still runs on the old address or
    ``api_url`` disagrees with ``external``, :class:`PrefectUnavailable` when the server cannot
    be started (a busy port) or the Prefect objects cannot be applied, and :class:`StartError`
    when a child exits at once.
    With ``foreground``, the server, the Bridge and the worker are stopped when this function
    returns: after ``on_ready`` it waits for Ctrl-C (or SIGTERM, or a child that exits).
    With ``[cloud]`` configured (and ``web``), it also starts ``torca web run``; that connector
    failing never stops the rest: the view says ``failed`` and a note names its log.
    """
    path = config_file(config_path)
    host_file = _host_config_file(host_config_path)
    notes: list[str] = []
    moving = bind is not None
    undo_move: Callable[[], None] | None = None
    if external is not None:
        api_url = _api_url(external)
        if bind is not None:
            raise ConfigError(Path("--bind"), [("", "cannot be used with --external")])
    else:
        if bind is None:
            bind = (
                _bind_of(load_config(path).prefect.api_url, path)
                if path.exists()
                else prefect_server.DEFAULT_BIND
            )
        try:
            api_url = prefect_server.ServerSpec(home=Path(), bind=bind).api_url
        except ValueError as error:
            raise ConfigError(Path("--bind"), [("", str(error))]) from None

    written = False
    if path.exists():
        current = load_config(path)
        existing = current.prefect.api_url
        if not _same(existing, api_url) and moving and bind is not None:
            if current.gateway.enabled:
                _check_loopback(bind, path)
            undo_move = _move_server(path, host_file, current, bind, api_url, notes)
        elif not _same(existing, api_url):
            if external is not None:
                problem = f"--external {external} means {api_url}; change one of them"
            else:
                problem = f"the server would answer at {api_url}; write it that way"
            raise ConfigError(path, [("prefect.api_url", f"is {existing}, but {problem}")])
    else:
        _write_config(path, api_url)
        written = True
    cfg = load_config(path)
    data = paths.data_dir(cfg.bridge.data_dir)
    state = paths.state_dir(cfg.bridge.state_dir)
    data.mkdir(parents=True, exist_ok=True)
    state.mkdir(parents=True, exist_ok=True)

    gateway_on = cfg.gateway.enabled
    if gateway_on and bind is not None:
        _check_loopback(bind, path)

    spec: prefect_server.ServerSpec | None = None
    if bind is not None:  # unset only with --external
        try:
            server, spec = _server(cfg, bind, data, path, foreground=foreground, progress=progress)
        except BaseException:  # the new address cannot be served: keep the one that worked
            if undo_move is not None:
                # none ran before the move, so this one is ours (Ctrl-C while it was starting)
                home = prefect_server.default_home(data)
                prefect_server.stop(prefect_server.ServerSpec(home=home, bind=bind))
                undo_move()
            raise
    else:
        server = "external"

    bridge_control.apply(path)

    env = child_env(cfg, path, host_config_path)
    started: list[tuple[_Child, subprocess.Popen[bytes]]] = []
    try:
        bridge_child = _Child("bridge", ("bridge", "run"), state)
        if bridge.bridge_running(data):
            bridge_state = "running"
        else:
            # A new Bridge makes its store up to a minute later, and the web connector, which only
            # reads it, exits without one.
            if not (data / DB_NAME).exists():
                Store(data / DB_NAME)
            popen = _spawn(bridge_child, env, foreground=foreground)
            started.append((bridge_child, popen))
            _wait_ready(bridge_child, popen, lambda: bridge.bridge_running(data), READY_TIMEOUT_S)
            bridge_state = "started"

        gateway_child = _Child("gateway", ("gateway", "run"), state)
        listen = cfg.gateway.listen
        if not gateway_on:
            gateway_state = "disabled"
        elif gateway_child.running_pid() is not None:
            gateway_state = "running"
        else:
            popen = _spawn(gateway_child, env, foreground=foreground)
            started.append((gateway_child, popen))
            _wait_ready(gateway_child, popen, lambda: gateway_ready(listen), READY_TIMEOUT_S)
            gateway_state = "started"

        worker_child = _Child("worker", ("worker", "run"), state)
        keeper_lock = paths.state_dir() / WATCHKEEPER_LOCK
        if not worker:
            worker_state = "disabled"
        elif worker_child.running_pid() is not None or lock_held(keeper_lock):
            worker_state = "running"
        else:
            skip = None
            if not host_file.exists() and not _same(api_url, HostBridge().api_url):
                if spec is not None:
                    skip = _write_host(host_file, api_url, notes)
                else:
                    # `worker join` refuses to guess a limit there
                    limit = " --limit 2" if "wsl" in capabilities.detect() else ""
                    skip = (
                        f"there is no {host_file} and its default Bridge address is not {api_url}; "
                        f"run `torca worker join {api_url.removesuffix('/api')} "
                        f"--no-service{limit}`, then `torca up` again"
                    )
            if skip is not None:
                worker_state = "skipped"
                notes.append(f"no worker started: {skip}")
            else:
                popen = _spawn(worker_child, env, foreground=foreground)
                started.append((worker_child, popen))
                _wait_ready(worker_child, popen, lambda: lock_held(keeper_lock), READY_TIMEOUT_S)
                worker_state = "started"

        if (
            worker
            and not gateway_on
            and spec is not None
            and (note := _other_bridge_note(host_file, f"{spec.host}:{spec.port}", api_url))
        ):
            notes.append(note)
        # A worker run as a service has an environment of its own, so nothing is said about it.
        if worker_state == "started" or (
            worker_state == "running" and worker_child.running_pid() is not None
        ):
            notes += _agent_notes(cfg)

        web_child = _Child("web", ("web", "run"), state)
        web_state = _start_web(cfg, web_child, env, web, foreground, started, notes)
    except BaseException:
        if foreground:  # detached children that started keep running; `torca up` again resumes
            _stop_started(started)
            if spec is not None and server == "started":
                prefect_server.stop(spec, STOP_TIMEOUT_S)
        raise

    base = api_url.removesuffix("/api")
    join_url = cfg.prefect.ui_url or base
    if _is_loopback(urlsplit(join_url).hostname or ""):
        join_url = base  # a dashboard address for this machine says nothing about the server
    reachable = gateway_on or not _is_loopback(urlsplit(join_url).hostname or "")
    if urlsplit(join_url).hostname in ("0.0.0.0", "::"):  # noqa: S104 - every address, none to dial
        join_url = f"http://<this-machine's-address>:{urlsplit(join_url).port}"
    if gateway_on:
        gateway_host = listen.rpartition(":")[0].strip("[]")
        join_url = (
            "https://<gateway-address>" if _is_loopback(gateway_host) else _gateway_url(listen)
        )
        notes.append(
            f"the gateway listens on {_gateway_url(listen)}; for each worker host, run "
            "`torca hosts token add <host>` here, then on that host the join line below with "
            "the gateway's public address and that token (TLS ends in front of the gateway)"
        )
    elif not reachable and spec is None:
        notes.append(
            f"workers on other machines cannot join yet: {api_url} works on this machine only; "
            "give --external (and [prefect] api_url) an address that they can reach"
        )
    elif not reachable and spec is not None:
        notes.append(
            "workers on other machines cannot join yet: the server answers on this machine only. "
            "To open it on a private network, run `torca down`, then "
            f"`torca up --bind <this-machine's-private-address>:{spec.port}`; never on a public "
            "address, the server has no login"
        )
    view = UpView(
        config=str(path),
        config_written=written,
        api_url=api_url,
        server=server,
        bridge=bridge_state,
        worker=worker_state,
        gateway=gateway_state,
        web=web_state,
        web_url=cfg.cloud.url if cfg.cloud is not None else None,
        dashboard_url=cfg.prefect.ui_url or base,
        join_command=(
            f"torca worker join {join_url}/api --token <run: torca hosts token add NAME> "
            "--no-service"
            if gateway_on
            else f"torca worker join {join_url} --no-service"
            if reachable
            else None
        ),
        logs=str(state),
        notes=notes,
    )
    if on_ready is not None:
        on_ready(view)
    if foreground:
        try:
            # A connector that exits is reported by its log; it never ends the foreground run.
            _wait_foreground([p for c, p in started if c.name != "web"])
        finally:
            _stop_started(started)
            if spec is not None and server == "started":
                prefect_server.stop(spec, STOP_TIMEOUT_S)
    return view


def _start_web(
    cfg: TorcaConfig,
    child: _Child,
    env: dict[str, str],
    wanted: bool,
    foreground: bool,
    started: list[tuple[_Child, subprocess.Popen[bytes]]],
    notes: list[str],
) -> str:
    """Start the connector when ``[cloud]`` is configured; never raises for its failure.

    Holding its lock says nothing: a refused token ends it just after. It is started once it has
    saved the web app's answer to its hello.
    """
    if cfg.cloud is None:
        return "not configured"
    if not wanted:
        return "skipped"
    state = child.state
    if child.running_pid() is not None or lock_held(state / CONNECTOR_LOCK):
        return "running"
    saved = state / CONNECTOR_STATE
    before = _stamp(saved)
    try:
        popen = _spawn(child, env, foreground=foreground)
    except OSError as error:
        notes.append(f"the web connector could not be started: {error}; see {child.log_path}")
        return "failed"
    deadline = time.monotonic() + WEB_SETTLE_S
    while True:
        code = popen.poll()
        if code is not None:
            child.pid_path.unlink(missing_ok=True)
            notes.append(
                f"the web connector exited with code {code}; the Bridge and the worker keep "
                f"running; see {child.log_path}. If the web app refused the token, make a new one "
                "there, run 'torca web connect', then 'torca up' again"
            )
            return "failed"
        if _stamp(saved) != before:
            now = load_state(saved)
            if now is not None and now.bridge_id is not None and now.stopped is None:
                result = "started"
                break
        if time.monotonic() >= deadline:
            notes.append(
                f"{cfg.cloud.url} has not answered yet; the web connector keeps trying; "
                f"see {child.log_path}"
            )
            result = "waiting"
            break
        time.sleep(0.1)
    started.append((child, popen))
    return result


def _stamp(path: Path) -> tuple[int, int] | None:
    """Changes whenever ``path`` is replaced; ``None`` when it is missing."""
    try:
        found = path.stat()
    except FileNotFoundError:
        return None
    return found.st_ino, found.st_mtime_ns


def _stop_started(started: Sequence[tuple[_Child, subprocess.Popen[bytes]]]) -> None:
    for child, popen in reversed(started):
        if popen.poll() is None:
            _kill_group(popen.pid, STOP_TIMEOUT_S, popen)
        child.pid_path.unlink(missing_ok=True)


@contextlib.contextmanager
def _sigterm_interrupts() -> Iterator[None]:
    """SIGTERM ends the foreground wait as Ctrl-C does."""

    def on_term(signum: int, _frame: FrameType | None) -> None:
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, on_term)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _wait_foreground(popens: Sequence[subprocess.Popen[bytes]]) -> None:
    """Until Ctrl-C or SIGTERM (raised as :class:`KeyboardInterrupt`) or a child exits."""
    with _sigterm_interrupts():
        while popens:
            for popen in popens:
                if popen.poll() is not None:
                    raise StartError(
                        f"a child (pid {popen.pid}) exited with code {popen.returncode}"
                    )
            time.sleep(0.5)


# ----------------------------------------------------------------------------------- down


def _stop_child(child: _Child) -> bool:
    pid = child.running_pid()
    if pid is None:
        return False
    _kill_group(pid, STOP_TIMEOUT_S)
    child.pid_path.unlink(missing_ok=True)
    return True


def down(config_path: Path | None) -> DownView:
    """Stop the web connector, worker, gateway, Bridge and server that ``up`` started. Idempotent.

    Only processes named by ``up``'s pid files (and torca's own server pid file) are signalled:
    SIGTERM to their process group, SIGKILL after 20 s. An external server is never touched.
    """
    cfg = load_config(config_file(config_path))
    data = paths.data_dir(cfg.bridge.data_dir)
    state = paths.state_dir(cfg.bridge.state_dir)
    notes: list[str] = []

    web = _stop_child(_Child("web", ("web", "run"), state))
    if lock_held(state / CONNECTOR_LOCK):
        notes.append(
            "a web connector that torca up did not start is still running; it was left alone"
        )
    worker = _stop_child(_Child("worker", ("worker", "run"), state))
    if lock_held(paths.state_dir() / WATCHKEEPER_LOCK):
        notes.append("a worker that torca up did not start is still running; it was left alone")
    gateway = _stop_child(_Child("gateway", ("gateway", "run"), state))
    bridge_stopped = _stop_child(_Child("bridge", ("bridge", "run"), state))
    if bridge.bridge_running(data):
        notes.append("a Bridge that torca up did not start is still running; it was left alone")
    spec = prefect_server.ServerSpec(home=prefect_server.default_home(data))
    server = prefect_server.stop(spec, STOP_TIMEOUT_S)

    def word(stopped: bool) -> str:
        return "stopped" if stopped else "not running"

    return DownView(
        worker=word(worker),
        bridge=word(bridge_stopped),
        server=word(server),
        notes=notes,
        gateway=word(gateway),
        web=word(web),
    )
