"""Start, check and stop torca's own embedded Prefect server (SPEC §8, R6, R23).

The server is ``prefect server start`` from the current interpreter's environment, run as a child
process in its own session with analytics off and SQLite, or the PostgreSQL the spec names. Its
environment comes from :func:`torca.prefect_io.isolated_env`, so no ``PREFECT_*`` variable of the
caller (a planted API URL, the user's profile) reaches it. Its files live in the spec's ``home``
(by default ``<data dir>/prefect``, see :func:`default_home`):

- ``prefect.db``: the SQLite database (unless the spec names a PostgreSQL one);
- ``server.log``: the server's standard output and error;
- ``server.pid``: the pid of the server process, which leads its own process group.

This module never imports ``prefect``; health is checked with ``GET /api/health`` over HTTP.
:func:`stop` only signals a process that is still a Prefect server with this ``home``; a stale
pid file is removed and its pid left alone.
"""

from __future__ import annotations

import contextlib
import ctypes
import ipaddress
import logging
import os
import signal
import socket
import subprocess
import sys
import sysconfig
import time
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import httpx

from torca import paths
from torca.prefect_io import isolated_env
from torca.redact import redact

__all__ = [
    "DATABASE_STARTUP_TIMEOUT_S",
    "DEFAULT_BIND",
    "STARTUP_TIMEOUT_S",
    "DatabaseUrl",
    "ServerError",
    "ServerHandle",
    "ServerSpec",
    "ServerStatus",
    "database_secrets",
    "default_home",
    "parse_database_url",
    "port_free",
    "prefect_command",
    "start",
    "status",
    "stop",
    "wait_for_database",
]

log = logging.getLogger(__name__)

DEFAULT_BIND = "127.0.0.1:4210"
"""torca's own port, apart from Prefect's default 4200 so the user's server is never in the way."""

STARTUP_TIMEOUT_S = 60.0
"""How long :func:`start` waits for ``/api/health`` before it stops the server and raises."""

DATABASE_STARTUP_TIMEOUT_S = 300.0
"""As :data:`STARTUP_TIMEOUT_S` with PostgreSQL: the first start creates the schema over the
network."""

LOG_NAME = "server.log"
PID_NAME = "server.pid"

_PROC = Path("/proc")
"""Where process state is read on Linux; elsewhere (macOS) it does not exist and ``ps`` is
used."""

_PS_TIMEOUT_S = 2.0
"""Longest wait for one ``ps`` call (where there is no ``/proc``)."""

_children: weakref.WeakValueDictionary[int, subprocess.Popen[Any]] = weakref.WeakValueDictionary()
"""The servers this process started, by pid: :func:`stop` reaps them through their ``Popen``."""


class ServerError(RuntimeError):
    """The server could not be started (busy port, already running, not healthy in time)."""


def default_home(data: Path | None = None) -> Path:
    """``<data dir>/prefect``: torca's ``PREFECT_HOME`` (``data`` defaults to
    :func:`torca.paths.data_dir`)."""
    return (data if data is not None else paths.data_dir()) / "prefect"


def _split_bind(bind: str) -> tuple[str, int]:
    """``"127.0.0.1:4210"`` or ``"[::1]:4210"`` → ``(host, port)``."""
    host, sep, port_text = bind.rpartition(":")
    if not sep or not host or not port_text.isdigit():
        raise ValueError(f"bind must be HOST:PORT, got {bind!r}")
    port = int(port_text)
    if not 0 < port < 65536:
        raise ValueError(f"port out of range in bind {bind!r}")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return host, port


def _url_host(host: str) -> str:
    return f"[{host}]" if ":" in host else host


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


# ------------------------------------------------------------------------------- the database


@dataclass(frozen=True)
class DatabaseUrl:
    """A PostgreSQL URL as the server takes it. Only ``shown`` may be printed."""

    url: str = field(repr=False)
    """``postgresql+asyncpg://…`` without query parameters; holds the password."""
    host: str
    port: int
    shown: str
    """``postgresql+asyncpg://user:***@host:port/db``."""
    tls: bool | None
    """What ``sslmode`` asked for; ``None`` without one."""


def parse_database_url(url: str) -> DatabaseUrl:
    """Check ``url`` and rewrite it for asyncpg.

    ``postgres://`` and ``postgresql://`` become ``postgresql+asyncpg://``. Every query parameter
    is removed (asyncpg does not accept ``sslmode``); ``sslmode`` sets ``tls``. Raises
    :class:`ValueError` for anything else; the message never repeats any part of the URL.
    """
    bad = (
        "not a PostgreSQL URL; expected postgresql://USER:PASSWORD@HOST:PORT/DATABASE "
        "(percent-encode special characters in the user name and password)"
    )
    try:
        parts = urlsplit(url.strip())
        host, port = parts.hostname, parts.port or 5432
    except ValueError:
        raise ValueError(bad) from None
    if parts.scheme not in ("postgres", "postgresql", "postgresql+asyncpg") or not host:
        raise ValueError(bad)
    # An unencoded "/", "?" or "#" in the password would move part of it out of the netloc.
    if parts.fragment or "@" in parts.path or "@" in parts.query:
        raise ValueError(bad)
    query = parse_qs(parts.query)
    modes = query.get("sslmode") or query.get("ssl")
    userinfo, at, _ = parts.netloc.rpartition("@")
    user, colon, _ = userinfo.partition(":")
    login = f"{user}{':***' if colon else ''}@" if at else ""
    scheme = "postgresql+asyncpg"
    return DatabaseUrl(
        url=f"{scheme}://{parts.netloc}{parts.path}",
        host=host,
        port=port,
        shown=f"{scheme}://{login}{_url_host(host)}:{port}{parts.path}",
        tls=None if modes is None else modes[-1].lower() not in ("disable", "false"),
    )


def database_secrets(url: str) -> list[str]:
    """What of a parsed URL the redactor must know: the URL and the password, both spellings."""
    password = urlsplit(url).password
    return [url, password, unquote(password)] if password else [url]


def wait_for_database(host: str, port: int, timeout_s: float) -> None:
    """Wait until a TCP connection to ``host:port`` opens; raise :class:`ServerError` if none
    does within ``timeout_s``."""
    deadline = time.monotonic() + timeout_s
    while True:
        left = deadline - time.monotonic()
        try:
            with socket.create_connection((host, port), timeout=min(max(left, 1.0), 5.0)):
                return
        except OSError as error:
            if time.monotonic() >= deadline:
                raise ServerError(
                    f"the database at {_url_host(host)}:{port} did not accept a connection "
                    f"within {timeout_s:g} s ({error.strerror or error}); check [prefect] "
                    "database_url, or raise [prefect] database_wait_s"
                ) from None
        time.sleep(1.0)


@dataclass(frozen=True)
class ServerSpec:
    """Where and how torca's Prefect server runs.

    ``home`` is the server's ``PREFECT_HOME`` (see :func:`default_home`); ``bind`` is
    ``HOST:PORT``; ``ui_url`` is the address the Prefect UI is opened at (``[prefect].ui_url``),
    when the browser reaches it at another address than ``bind``. ``database_url`` is a
    :attr:`DatabaseUrl.url` (unset means SQLite in ``home``); ``database_tls`` unset means TLS
    unless its host is loopback.
    """

    home: Path
    bind: str = DEFAULT_BIND
    ui_url: str | None = None
    database_url: str | None = field(default=None, repr=False)
    database_tls: bool | None = None

    def __post_init__(self) -> None:
        _split_bind(self.bind)

    @property
    def host(self) -> str:
        return _split_bind(self.bind)[0]

    @property
    def port(self) -> int:
        return _split_bind(self.bind)[1]

    @property
    def api_url(self) -> str:
        """``http://<bind>/api``."""
        return f"http://{_url_host(self.host)}:{self.port}/api"

    @property
    def ui_api_url(self) -> str:
        """``PREFECT_UI_API_URL``: the API under ``ui_url`` when set, else :attr:`api_url`."""
        if self.ui_url:
            return f"{self.ui_url.rstrip('/')}/api"
        return self.api_url

    @property
    def health_url(self) -> str:
        """The health endpoint, asked on loopback when the server binds every address."""
        host = self.host
        if host in ("0.0.0.0", ""):  # noqa: S104 - only rewritten to loopback here
            host = "127.0.0.1"
        elif host == "::":
            host = "::1"
        return f"http://{_url_host(host)}:{self.port}/api/health"

    @property
    def log_path(self) -> Path:
        return self.home / LOG_NAME

    @property
    def pid_path(self) -> Path:
        return self.home / PID_NAME

    def env(self, parent: dict[str, str] | None = None) -> dict[str, str]:
        """The server's environment: every inherited ``PREFECT_*`` removed, then torca's own."""
        env = isolated_env(self.api_url, self.home, parent)
        env.update(
            {
                "PREFECT_SERVER_API_HOST": self.host,
                "PREFECT_SERVER_API_PORT": str(self.port),
                "PREFECT_API_DATABASE_CONNECTION_URL": (
                    self.database_url or f"sqlite+aiosqlite:///{self.home / 'prefect.db'}"
                ),
                "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
                "PREFECT_UI_API_URL": self.ui_api_url,
                "PYTHONUNBUFFERED": "1",
            }
        )
        if self.database_url:
            tls = self.database_tls
            if tls is None:
                tls = not _is_loopback(urlsplit(self.database_url).hostname or "")
            env["PREFECT_SERVER_DATABASE_SQLALCHEMY_CONNECT_ARGS_TLS_ENABLED"] = str(tls).lower()
        return env


@dataclass
class ServerHandle:
    """A server :func:`start` launched. ``popen`` is only usable in the process that started it."""

    pid: int
    api_url: str
    log_path: Path
    popen: subprocess.Popen[bytes]

    def wait(self, timeout: float | None = None) -> int:
        """Wait for the server to exit (for ``foreground=True``) and return its exit code."""
        return self.popen.wait(timeout=timeout)


@dataclass(frozen=True)
class ServerStatus:
    running: bool
    pid: int | None
    healthy: bool
    api_url: str


# --------------------------------------------------------------------------------- the command


def prefect_command() -> list[str]:
    """``prefect`` from this interpreter's environment (its scripts folder), never from ``PATH``."""
    for folder in (sysconfig.get_path("scripts"), str(Path(sys.executable).parent)):
        exe = Path(folder) / ("prefect.exe" if os.name == "nt" else "prefect")
        if exe.is_file() and os.access(exe, os.X_OK):
            return [str(exe)]
    return [sys.executable, "-m", "prefect"]


# ----------------------------------------------------------------------------------- the port


def port_free(bind: str) -> bool:
    """True if ``bind`` (``HOST:PORT``) can be bound now."""
    host, port = _split_bind(bind)
    try:
        infos = socket.getaddrinfo(host or None, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False
    family, _, _, _, addr = infos[0]
    with socket.socket(family, socket.SOCK_STREAM) as s:
        # As the server will: a port in TIME_WAIT is free, a listening one is not.
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(addr)
        except OSError:
            return False
    return True


# ------------------------------------------------------------------------------- the processes


def _read_pid(pid_path: Path) -> int | None:
    try:
        text = pid_path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return int(text) if text.isdigit() and int(text) > 0 else None


def _alive(pid: int, popen: subprocess.Popen[Any] | None = None) -> bool:
    """True if ``pid`` is a live process (a zombie counts as dead).

    A child of this process is reaped through its ``Popen`` (``popen``, or the one :func:`start`
    kept), so its exit code stays readable there. Any other zombie is found in ``/proc`` or, where
    there is no ``/proc`` (macOS), with ``ps``.
    """
    if popen is None:
        popen = _children.get(pid)
    if popen is not None and popen.pid == pid:
        return popen.poll() is None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    if (_PROC / "self").exists():
        with contextlib.suppress(OSError, IndexError):
            stat = (_PROC / str(pid) / "stat").read_text()
            if stat.rsplit(")", 1)[1].split()[0] == "Z":
                return False
        return True
    state = _ps(pid, "stat=")
    return state is None or not state.startswith("Z")  # no answer from ps: assume alive


def _ps(pid: int, field: str) -> str | None:
    """``ps -ww -o <field> -p <pid>``, stripped; ``None`` if ``ps`` failed or took too long.

    ``-ww``: without it ``ps`` cuts the line to the terminal width (``COLUMNS``, or 79/80 columns
    where there is no terminal, as on CI), which loses the end of a long command line. The
    timeout bounds every caller, including the polling loop of :func:`_kill_group`.
    """
    try:
        done = subprocess.run(  # noqa: S603
            ["ps", "-ww", "-o", field, "-p", str(pid)],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
            timeout=_PS_TIMEOUT_S,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout.strip()


def _cmdline(pid: int) -> list[str] | None:
    proc = _PROC / str(pid) / "cmdline"
    if (_PROC / "self").exists():
        try:
            raw = proc.read_bytes()
        except OSError:
            return None
        return [a for a in raw.decode(errors="replace").split("\0") if a]
    out = _ps(pid, "command=")
    return out.split() if out else None


def _prefect_home_of(pid: int) -> str | None:
    """``PREFECT_HOME`` of ``pid`` (Linux only; ``None`` where it cannot be read)."""
    try:
        raw = (_PROC / str(pid) / "environ").read_bytes()
    except OSError:
        return None
    for item in raw.split(b"\0"):
        if item.startswith(b"PREFECT_HOME="):
            return item.split(b"=", 1)[1].decode(errors="replace")
    return ""


def _is_our_server(pid: int, spec: ServerSpec) -> bool:
    """True if ``pid`` is alive, is ``prefect server start`` and (where readable) has our home."""
    if not _alive(pid):
        return False
    args = _cmdline(pid)
    if not args or "server" not in args or "start" not in args:
        return False
    if not any("prefect" in Path(a).name for a in args):
        return False
    if (_PROC / "self" / "environ").exists():
        home = _prefect_home_of(pid)
        if home is None or Path(home).resolve() != spec.home.resolve():
            return False
    return True


def _probe(spec: ServerSpec, timeout: float = 2.0) -> str | None:
    """Ask ``/api/health`` once: ``None`` if healthy, else why not.

    ``trust_env=False``: the health URL is the server's own address, so no proxy setting of the
    environment may route it elsewhere.
    """
    try:
        response = httpx.get(spec.health_url, timeout=timeout, trust_env=False)
    except httpx.HTTPError as error:
        return f"{type(error).__name__}: {error}"
    if response.status_code != 200:
        return f"HTTP {response.status_code}"
    return None


def _healthy(spec: ServerSpec, timeout: float = 2.0) -> bool:
    return _probe(spec, timeout) is None


def _set_pdeathsig() -> None:
    """In a foreground child: get SIGTERM when the parent dies."""
    if sys.platform.startswith("linux"):
        with contextlib.suppress(Exception):
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.prctl(1, signal.SIGTERM)  # PR_SET_PDEATHSIG


def _log_tail(spec: ServerSpec, limit: int = 3000) -> str:
    try:
        # Redacted before the cut, so that a cut cannot leave part of a secret.
        return redact(spec.log_path.read_text(errors="replace"))[-limit:]
    except OSError:
        return ""


def _kill_group(pid: int, timeout_s: float, popen: subprocess.Popen[Any] | None = None) -> None:
    """SIGTERM the process group led by ``pid``, wait up to ``timeout_s``, then SIGKILL it.

    (Only ``pid`` itself if it does not lead its own group.)
    """
    try:
        leads_group = os.getpgid(pid) == pid
    except ProcessLookupError:
        return
    for sig, wait_s in ((signal.SIGTERM, timeout_s), (signal.SIGKILL, 5.0)):
        # SIGKILL goes to the group even when the leader is gone: a child may have outlived it.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            if leads_group:
                os.killpg(pid, sig)
            elif sig == signal.SIGTERM or _alive(pid, popen):
                os.kill(pid, sig)
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            if not _alive(pid, popen):
                break
            time.sleep(0.1)


# ------------------------------------------------------------------------------------ the API


def start(
    spec: ServerSpec, *, foreground: bool = False, timeout_s: float = STARTUP_TIMEOUT_S
) -> ServerHandle:
    """Start the server and wait until ``/api/health`` answers.

    The server runs in a new session (its own process group), logs to ``<home>/server.log`` and
    writes ``<home>/server.pid``. With ``foreground=False`` it outlives this process; with
    ``foreground=True`` it gets SIGTERM when this process dies, and the caller waits on
    :meth:`ServerHandle.wait`. Raises :class:`ServerError` if a server already runs for this home,
    if the port is busy, or if the server is not healthy within ``timeout_s`` (it is stopped
    first).
    """
    current = status(spec)
    if current.running:
        raise ServerError(f"torca's Prefect server is already running (pid {current.pid})")
    if not port_free(spec.bind):
        raise ServerError(
            f"{spec.bind} is already in use; stop what listens there or choose another --bind"
        )
    if not _is_loopback(spec.host):
        log.warning(
            "the Prefect server listens on %s, which is not loopback; its API has no "
            "authentication, so anyone who can reach it can submit jobs to your workers",
            spec.bind,
        )
    spec.home.mkdir(parents=True, exist_ok=True)
    args = [
        *prefect_command(),
        *("server", "start", "--host", spec.host, "--port", str(spec.port)),
    ]
    with spec.log_path.open("ab") as log_file:
        popen = subprocess.Popen(  # noqa: S603
            args,
            env=spec.env(),
            cwd=spec.home,
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            preexec_fn=_set_pdeathsig if foreground else None,
        )
    _children[popen.pid] = popen
    tmp = spec.pid_path.with_suffix(".pid.tmp")
    tmp.write_text(f"{popen.pid}\n", encoding="utf-8")
    tmp.replace(spec.pid_path)
    handle = ServerHandle(pid=popen.pid, api_url=spec.api_url, log_path=spec.log_path, popen=popen)
    deadline = time.monotonic() + timeout_s
    probe: str | None = "no health probe yet"
    while True:
        code = popen.poll()
        if code is not None:
            spec.pid_path.unlink(missing_ok=True)
            raise ServerError(
                f"the Prefect server exited with code {code} before it was healthy; "
                f"see {spec.log_path}:\n{_log_tail(spec)}"
            )
        probe = _probe(spec)
        if probe is None:
            log.info("Prefect server running at %s (pid %d)", spec.api_url, popen.pid)
            return handle
        if time.monotonic() >= deadline:
            _kill_group(popen.pid, 10.0, popen)
            spec.pid_path.unlink(missing_ok=True)
            raise ServerError(
                f"the Prefect server was not healthy within {timeout_s:g} s and was stopped "
                f"(last probe of {spec.health_url}: {redact(probe)}); "
                f"see {spec.log_path}:\n{_log_tail(spec)}"
            )
        time.sleep(0.25)


def status(spec: ServerSpec) -> ServerStatus:
    """Whether the server from the pid file runs, and whether ``/api/health`` answers.

    A stale pid file (no such process, or a process that is not this home's Prefect server) is
    removed.
    """
    pid = _read_pid(spec.pid_path)
    if pid is None or not _is_our_server(pid, spec):
        if spec.pid_path.exists():
            log.info("removing stale pid file %s", spec.pid_path)
            spec.pid_path.unlink(missing_ok=True)
        return ServerStatus(running=False, pid=None, healthy=False, api_url=spec.api_url)
    return ServerStatus(running=True, pid=pid, healthy=_healthy(spec), api_url=spec.api_url)


def stop(spec: ServerSpec, timeout_s: float = 20.0) -> bool:
    """Stop the server from the pid file: SIGTERM its process group, wait, then SIGKILL.

    Returns ``True`` if a server was stopped. A stale pid file is removed and its pid never
    signalled.
    """
    pid = _read_pid(spec.pid_path)
    if pid is None or not _is_our_server(pid, spec):
        if spec.pid_path.exists():
            log.info("removing stale pid file %s", spec.pid_path)
            spec.pid_path.unlink(missing_ok=True)
        return False
    _kill_group(pid, timeout_s)
    spec.pid_path.unlink(missing_ok=True)
    return True
