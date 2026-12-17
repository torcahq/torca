"""torca.prefect_server with a fake ``prefect`` executable that serves ``/api/health``."""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import pytest

from torca import prefect_server as ps


def mac_quarantine[T](test: T) -> T:
    """Quarantine ``test`` on macOS only. On GitHub's macOS runners a TCP connect to the fake
    server on 127.0.0.1 times out (``ConnectTimeout``) although the server runs; on a local Mac and
    on Linux these tests pass. Follow-up: find out what blocks loopback on the runner."""
    return cast("T", pytest.mark.quarantine(test)) if sys.platform == "darwin" else test


FAKE = """\
import http.server, json, os, sys, time

env_dump = os.environ.get("FAKE_ENV_DUMP")
if env_dump:
    with open(env_dump, "w") as f:
        json.dump(dict(os.environ), f)
if os.environ.get("FAKE_NEVER_HEALTHY"):
    while True:
        time.sleep(1)


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        code = 200 if self.path == "/api/health" else 404
        self.send_response(code)
        self.end_headers()
        self.wfile.write(b"true")

    def log_message(self, *args):
        pass


host = os.environ["PREFECT_SERVER_API_HOST"]
port = int(os.environ["PREFECT_SERVER_API_PORT"])
http.server.HTTPServer((host, port), Handler).serve_forever()
"""


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _alive(pid: int) -> bool:
    return ps._alive(pid)


@pytest.fixture
def fake_prefect(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A script named ``prefect`` that ``start`` runs instead of the real one."""
    script = tmp_path / "bin" / "prefect"
    script.parent.mkdir()
    script.write_text(FAKE, encoding="utf-8")
    monkeypatch.setattr(ps, "prefect_command", lambda: [sys.executable, str(script)])
    return script


@pytest.fixture
def spec(tmp_path: Path, fake_prefect: Path) -> Iterator[ps.ServerSpec]:
    spec = ps.ServerSpec(home=tmp_path / "prefect", bind=f"127.0.0.1:{_free_port()}")
    yield spec
    ps.stop(spec, timeout_s=5)


def test_spec_settings(tmp_path: Path) -> None:
    spec = ps.ServerSpec(home=tmp_path, bind="127.0.0.1:4210")
    assert spec.api_url == "http://127.0.0.1:4210/api"
    assert spec.ui_api_url == "http://127.0.0.1:4210/api"
    env = spec.env({})
    assert env["PREFECT_HOME"] == str(tmp_path)
    assert env["PREFECT_SERVER_API_HOST"] == "127.0.0.1"
    assert env["PREFECT_SERVER_API_PORT"] == "4210"
    assert env["PREFECT_SERVER_ANALYTICS_ENABLED"] == "false"
    assert env["PREFECT_API_DATABASE_CONNECTION_URL"].startswith("sqlite+aiosqlite:///")
    ui = ps.ServerSpec(home=tmp_path, ui_url="https://prefect.example.com/")
    assert ui.env({})["PREFECT_UI_API_URL"] == "https://prefect.example.com/api"
    v6 = ps.ServerSpec(home=tmp_path, bind="[::1]:4210")
    assert (v6.host, v6.port, v6.api_url) == ("::1", 4210, "http://[::1]:4210/api")
    with pytest.raises(ValueError, match="HOST:PORT"):
        ps.ServerSpec(home=tmp_path, bind="4210")


def test_default_home(tmp_path: Path) -> None:
    assert ps.default_home(tmp_path) == tmp_path / "prefect"


def test_prefect_command_from_interpreter() -> None:
    cmd = ps.prefect_command()
    assert cmd[0] == sys.executable or Path(cmd[0]).parent in {
        Path(sys.executable).parent,
        Path(__import__("sysconfig").get_path("scripts")),
    }


@mac_quarantine
def test_start_health_stop(spec: ps.ServerSpec) -> None:
    handle = ps.start(spec, timeout_s=20)
    assert spec.pid_path.read_text().strip() == str(handle.pid)
    assert spec.log_path.exists()
    st = ps.status(spec)
    assert st == ps.ServerStatus(running=True, pid=handle.pid, healthy=True, api_url=spec.api_url)
    with pytest.raises(ps.ServerError, match="already running"):
        ps.start(spec, timeout_s=20)
    assert ps.stop(spec, timeout_s=5) is True
    handle.popen.wait(timeout=5)
    assert not spec.pid_path.exists()
    assert ps.status(spec).running is False
    assert ps.port_free(spec.bind)


def test_port_in_use_refused(spec: ps.ServerSpec) -> None:
    with socket.socket() as s:
        s.bind((spec.host, spec.port))
        s.listen()
        assert not ps.port_free(spec.bind)
        with pytest.raises(ps.ServerError, match="--bind"):
            ps.start(spec, timeout_s=20)
    assert not spec.pid_path.exists()


@mac_quarantine
def test_env_isolated(spec: ps.ServerSpec, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    dump = tmp_path / "env.json"
    monkeypatch.setenv("PREFECT_API_URL", "http://127.0.0.1:4200/api")
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "user-profiles.toml"))
    monkeypatch.setenv("PREFECT_PROFILE", "user")
    monkeypatch.setenv("FAKE_ENV_DUMP", str(dump))
    handle = ps.start(spec, timeout_s=20)
    try:
        env = json.loads(dump.read_text())
    finally:
        ps.stop(spec, timeout_s=5)
        handle.popen.wait(timeout=5)
    assert env["PREFECT_API_URL"] == spec.api_url
    assert env["PREFECT_PROFILES_PATH"] == str(spec.home / "profiles.toml")
    assert "PREFECT_PROFILE" not in env
    assert env["PREFECT_HOME"] == str(spec.home)


def test_stale_pid_file_cleaned_not_killed(spec: ps.ServerSpec) -> None:
    spec.home.mkdir(parents=True)
    # A live process that is not a Prefect server.
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        spec.pid_path.write_text(f"{other.pid}\n")
        assert ps.stop(spec) is False
        assert not spec.pid_path.exists()
        time.sleep(0.2)
        assert other.poll() is None
        spec.pid_path.write_text(f"{other.pid}\n")
        assert ps.status(spec).running is False
        assert not spec.pid_path.exists()
    finally:
        other.kill()
        other.wait()
    # No such process.
    spec.pid_path.write_text(f"{other.pid}\n")
    assert ps.stop(spec) is False
    assert not spec.pid_path.exists()


def test_other_homes_server_not_killed(
    spec: ps.ServerSpec, tmp_path: Path, fake_prefect: Path
) -> None:
    """A real-looking ``prefect server start`` with another ``PREFECT_HOME`` is never signalled."""
    if not Path("/proc/self/environ").exists():
        pytest.skip("needs /proc")
    env = {**os.environ, "PREFECT_HOME": str(tmp_path / "users-home"), "FAKE_NEVER_HEALTHY": "1"}
    other = subprocess.Popen(  # noqa: S603
        [sys.executable, str(fake_prefect), "server", "start"], env=env
    )
    try:
        spec.home.mkdir(parents=True)
        spec.pid_path.write_text(f"{other.pid}\n")
        assert ps.stop(spec) is False
        time.sleep(0.2)
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()


def test_start_timeout_stops_child(spec: ps.ServerSpec, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FAKE_NEVER_HEALTHY", "1")
    started: list[subprocess.Popen[bytes]] = []
    real_popen = subprocess.Popen

    def spy(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        p = real_popen(*args, **kwargs)  # type: ignore[call-overload]
        started.append(p)
        return p

    monkeypatch.setattr(subprocess, "Popen", spy)
    with pytest.raises(ps.ServerError, match="not healthy within 1 s") as info:
        ps.start(spec, timeout_s=1)
    assert "last probe of" in str(info.value)
    assert len(started) == 1
    assert started[0].poll() is not None
    assert not spec.pid_path.exists()


def test_child_exit_reported(spec: ps.ServerSpec, fake_prefect: Path) -> None:
    fake_prefect.write_text("import sys; print('boom'); sys.exit(3)\n")
    with pytest.raises(ps.ServerError, match="code 3") as info:
        ps.start(spec, timeout_s=20)
    assert "boom" in str(info.value)
    assert not spec.pid_path.exists()


@mac_quarantine
def test_non_loopback_warns(
    spec: ps.ServerSpec, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    wide = ps.ServerSpec(home=spec.home, bind=f"0.0.0.0:{spec.port}")
    caplog.set_level(logging.WARNING, logger=ps.__name__)
    handle = ps.start(wide, timeout_s=20)
    try:
        assert "no authentication" in caplog.text
        assert ps.status(wide).healthy
    finally:
        ps.stop(wide, timeout_s=5)
        handle.popen.wait(timeout=5)


@mac_quarantine
def test_stop_kills_group_after_grace(spec: ps.ServerSpec, fake_prefect: Path) -> None:
    """A server that ignores SIGTERM is SIGKILLed after the timeout."""
    fake_prefect.write_text(
        "import signal\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n" + FAKE, encoding="utf-8"
    )
    handle = ps.start(spec, timeout_s=20)
    t0 = time.monotonic()
    assert ps.stop(spec, timeout_s=1) is True
    assert handle.popen.wait(timeout=5) == -signal.SIGKILL
    assert time.monotonic() - t0 < 8
    assert not _alive(handle.pid)


@mac_quarantine
@pytest.mark.timeout(60)
@pytest.mark.parametrize("own_child", [True, False], ids=["popen", "ps"])
def test_stop_without_proc_returns_quickly(
    spec: ps.ServerSpec, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, own_child: bool
) -> None:
    """Without ``/proc`` (macOS) a server that exited on SIGTERM but is not reaped yet is dead.

    ``own_child``: the ``Popen`` :func:`start` kept reaps it; otherwise ``ps`` sees the zombie.
    A narrow ``COLUMNS`` must not cut ``server start`` off the command line ``ps`` reports (on CI
    there is no terminal, and ``ps`` then cuts at 79/80 columns unless told not to).
    """
    handle = ps.start(spec, timeout_s=20)
    try:
        monkeypatch.setattr(ps, "_PROC", tmp_path / "no-proc")
        monkeypatch.setenv("COLUMNS", "40")
        if not own_child:
            monkeypatch.setattr(ps, "_children", {})
        args = ps._cmdline(handle.pid)
        assert args is not None
        assert args[-4:] == ["--host", spec.host, "--port", str(spec.port)]
        t0 = time.monotonic()
        assert ps.stop(spec, timeout_s=10) is True
        assert time.monotonic() - t0 < 3
        assert handle.popen.wait(timeout=5) == -signal.SIGTERM
        assert not spec.pid_path.exists()
    finally:
        # The fixture's stop() runs with /proc still patched away: never leave the server running.
        if handle.popen.poll() is None:
            os.killpg(handle.pid, signal.SIGKILL)
            handle.popen.wait(timeout=5)


@pytest.mark.timeout(30)
def test_hanging_ps_is_bounded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A ``ps`` that never answers cannot hang ``_alive``/``_cmdline`` (and so not ``stop()``)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_ps = bin_dir / "ps"
    fake_ps.write_text("#!/bin/sh\nexec sleep 60\n", encoding="utf-8")
    fake_ps.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(ps, "_PROC", tmp_path / "no-proc")
    monkeypatch.setattr(ps, "_PS_TIMEOUT_S", 0.5)
    t0 = time.monotonic()
    assert ps._alive(os.getpid()) is True  # no answer: assume alive (the safe side)
    assert ps._cmdline(os.getpid()) is None
    assert time.monotonic() - t0 < 5
