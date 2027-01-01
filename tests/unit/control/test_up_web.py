"""`torca up` and `torca down` with `[cloud]` configured, without real children."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca import bridge, paths, prefect_server
from torca.cli.main import app
from torca.cli.up import WEBOS_URL
from torca.cloud.loop import LOCK_FILE
from torca.control import bridge as bridge_control
from torca.control import up

TOKEN = "tok-secret-value-123"  # noqa: S105 - a made-up token
BASE = """\
[bridge]
installation = "a1b2"

[prefect]
api_url = "http://127.0.0.1:4210/api"
"""
CLOUD = """
[cloud]
url = "https://web.example.com"
token = "env:WEB_TOKEN"
"""


@pytest.fixture(autouse=True)
def _home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in [k for k in os.environ if k.startswith(("TORCA_", "XDG_"))]:
        monkeypatch.delenv(key)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("WEB_TOKEN", TOKEN)


class _Popen:
    def __init__(self, pid: int, code: int | None = None) -> None:
        self.pid = pid
        self.returncode = code

    def poll(self) -> int | None:
        return self.returncode


class _World:
    """What the fake children did; ``web_code`` makes the connector exit at once."""

    def __init__(self) -> None:
        self.spawned: list[tuple[str, ...]] = []
        self.foreground: list[bool] = []
        self.web_code: int | None = None
        self.handle: int | None = None

    def hold_lock(self) -> None:
        self.release()
        path = paths.state_dir() / LOCK_FILE
        path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = os.open(path, os.O_RDWR | os.O_CREAT)
        fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def release(self) -> None:
        if self.handle is not None:
            os.close(self.handle)
            self.handle = None


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Any:
    w = _World()

    def spawn(child: up._Child, env: dict[str, str], *, foreground: bool) -> _Popen:
        w.spawned.append(child.args)
        w.foreground.append(foreground)
        child.state.mkdir(parents=True, exist_ok=True)
        child.pid_path.write_text("4242\n", encoding="utf-8")
        if child.name == "web":
            if w.web_code is None:
                w.hold_lock()
            return _Popen(4242, w.web_code)
        return _Popen(4242)

    def server(
        cfg: object, bind: str, data: Path, source: Path, **_: object
    ) -> tuple[str, prefect_server.ServerSpec]:
        return "started", prefect_server.ServerSpec(home=data / "prefect-server", bind=bind)

    monkeypatch.setattr(up, "_server", server)
    monkeypatch.setattr(bridge_control, "apply", lambda path: None)
    monkeypatch.setattr(bridge, "bridge_running", lambda data: True)
    monkeypatch.setattr(up, "_spawn", spawn)
    monkeypatch.setattr(up, "_wait_foreground", lambda popens: None)
    monkeypatch.setattr(up, "_stop_started", lambda started: None)
    monkeypatch.setattr(up, "WEB_SETTLE_S", 0.5)
    monkeypatch.setattr(up._Child, "is_ours", lambda self, pid: True)
    yield w
    w.release()


def _config(tmp_path: Path, *, cloud: bool = True) -> Path:
    path = tmp_path / "torca.toml"
    path.write_text(BASE + (CLOUD if cloud else ""), encoding="utf-8")
    return path


def test_not_configured(tmp_path: Path, world: _World) -> None:
    view = up.up(_config(tmp_path, cloud=False), worker=False)

    assert ("web", "run") not in world.spawned
    assert (view.web, view.web_url) == ("not configured", None)


def test_configured_and_started_then_second_up(tmp_path: Path, world: _World) -> None:
    config = _config(tmp_path)

    first = up.up(config, worker=False)
    second = up.up(config, worker=False)

    assert first.web == "started"
    assert first.web_url == "https://web.example.com"
    assert second.web == "running"
    assert world.spawned.count(("web", "run")) == 1
    assert (paths.state_dir() / "web.pid").exists()


def test_connector_run_by_something_else(tmp_path: Path, world: _World) -> None:
    world.hold_lock()  # a service the user made holds the lock; no pid file of ours

    view = up.up(_config(tmp_path), worker=False)

    assert view.web == "running"
    assert ("web", "run") not in world.spawned


def test_connector_that_dies_at_once(tmp_path: Path, world: _World) -> None:
    world.web_code = 1

    view = up.up(_config(tmp_path), worker=False)

    assert view.web == "failed"
    assert view.bridge == "running"
    assert any("web.log" in n and "code 1" in n for n in view.notes)
    assert not (paths.state_dir() / "web.pid").exists()
    assert TOKEN not in json.dumps(view.model_dump())


def test_no_web(tmp_path: Path, world: _World) -> None:
    view = up.up(_config(tmp_path), worker=False, web=False)

    assert ("web", "run") not in world.spawned
    assert view.web == "skipped"
    assert view.web_url == "https://web.example.com"


def test_foreground_covers_the_connector(
    tmp_path: Path, world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited: list[int] = []
    monkeypatch.setattr(up, "_wait_foreground", lambda popens: waited.extend(p.pid for p in popens))

    view = up.up(_config(tmp_path), worker=False, foreground=True)

    assert view.web == "started"
    assert world.foreground[world.spawned.index(("web", "run"))] is True


def test_down_stops_only_its_own(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = _config(tmp_path)
    stopped: list[str] = []

    def stop_child(child: up._Child) -> bool:
        stopped.append(child.name)
        return child.name == "web"

    monkeypatch.setattr(up, "_stop_child", stop_child)
    monkeypatch.setattr(prefect_server, "stop", lambda spec, timeout_s: False)
    assert up.down(config).web == "stopped"
    assert stopped[0] == "web"


def test_down_leaves_a_foreign_connector(tmp_path: Path, world: _World) -> None:
    config = _config(tmp_path)
    world.hold_lock()  # not ours: no pid file

    view = up.down(config)

    assert view.web == "not running"
    assert any("web connector" in n and "left alone" in n for n in view.notes)


def test_cli_lines_and_json(tmp_path: Path, world: _World) -> None:
    runner = CliRunner()
    config = _config(tmp_path)

    shown = runner.invoke(app, ["--config", str(config), "up", "--no-worker"])
    assert shown.exit_code == 0, shown.output
    lines = shown.output.splitlines()
    web = lines.index("web app: connected to https://web.example.com, sending")
    assert lines[web - 1].startswith("Bridge:") or lines[web - 1].startswith("worker:")
    assert lines[web + 1].startswith("logs and pid files")

    as_json = runner.invoke(app, ["--config", str(config), "--json", "up", "--no-worker"])
    data = json.loads(as_json.stdout)
    assert data["web"] == "running"
    assert data["web_url"] == "https://web.example.com"
    assert {"server", "bridge", "worker", "gateway", "logs"} <= data.keys()

    plain = tmp_path / "plain.toml"
    plain.write_text(BASE, encoding="utf-8")
    off = runner.invoke(app, ["--config", str(plain), "up", "--no-worker"])
    assert (
        f"web app: not connected. See your tickets in a browser with torca webOS: {WEBOS_URL}"
        in off.output
    )

    for output in (shown.output, as_json.output, off.output):
        assert TOKEN not in output
