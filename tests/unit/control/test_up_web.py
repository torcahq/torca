"""`torca up` and `torca down` with `[cloud]` configured, without real children."""

from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca import bridge, paths, prefect_server
from torca.cli.main import app
from torca.cli.up import WEBOS_URL
from torca.cloud.loop import LOCK_FILE
from torca.cloud.state import STATE_FILE, ConnectorState, Stop, save_state
from torca.control import bridge as bridge_control
from torca.control import up
from torca.store import DB_NAME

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
    """``code`` is what ``poll`` says from the second call on: the real one runs for a moment."""

    def __init__(self, pid: int, code: int | None = None) -> None:
        self.pid = pid
        self.code = code
        self.polls = 0

    def poll(self) -> int | None:
        self.polls += 1
        return self.code if self.polls > 1 else None


class _World:
    """What the fake children did. Like the real one, the connector takes its lock first; then the
    web app answers, or not (``answers``), or the connector exits (``web_code``)."""

    def __init__(self) -> None:
        self.spawned: list[tuple[str, ...]] = []
        self.foreground: list[bool] = []
        self.web_code: int | None = None
        self.answers = True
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
def world(monkeypatch: pytest.MonkeyPatch) -> Iterator[_World]:
    w = _World()

    def spawn(child: up._Child, env: dict[str, str], *, foreground: bool) -> _Popen:
        w.spawned.append(child.args)
        w.foreground.append(foreground)
        child.state.mkdir(parents=True, exist_ok=True)
        child.pid_path.write_text("4242\n", encoding="utf-8")
        if child.name == "web":
            w.hold_lock()
            if w.web_code is not None:
                w.release()  # the lock of a process goes with it
            elif w.answers:
                save_state(child.state / STATE_FILE, ConnectorState(epoch="e1", bridge_id="b1"))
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


def test_a_new_bridge_has_a_store_before_it_starts(
    tmp_path: Path, world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The connector only reads the store and exits without one; the Bridge makes it later."""
    monkeypatch.setattr(bridge, "bridge_running", lambda data: ("bridge", "run") in world.spawned)
    found: list[bool] = []
    spawn = up._spawn

    def look(child: up._Child, env: dict[str, str], *, foreground: bool) -> object:
        found.append((paths.data_dir() / DB_NAME).is_file())
        return spawn(child, env, foreground=foreground)

    monkeypatch.setattr(up, "_spawn", look)

    view = up.up(_config(tmp_path), worker=False)

    assert (view.bridge, view.web) == ("started", "started")
    assert found == [True, True]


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


def test_a_token_refused_before(tmp_path: Path, world: _World) -> None:
    """The refusal is saved, so the connector takes its lock, reads it and exits."""
    refused = Stop(code="unauthorized", token="0" * 16, at="2026-01-01T00:00:00Z")
    save_state(
        paths.state_dir() / STATE_FILE,
        ConnectorState(epoch="e1", bridge_id="b1", stopped=refused),
    )
    world.web_code = 1

    view = up.up(_config(tmp_path), worker=False)

    assert view.web == "failed"
    assert any("web.log" in n and "torca web connect" in n for n in view.notes)


def test_a_web_app_that_does_not_answer(tmp_path: Path, world: _World) -> None:
    world.answers = False
    # what an earlier run saved is not an answer to this one
    save_state(paths.state_dir() / STATE_FILE, ConnectorState(epoch="e1", bridge_id="b1"))
    config = _config(tmp_path)

    shown = CliRunner().invoke(app, ["--config", str(config), "up", "--no-worker"])

    assert shown.exit_code == 0, shown.output
    assert "web app: https://web.example.com has not answered yet; still trying" in shown.output
    assert "web.log" in shown.output
    assert "sending" not in shown.output


def test_no_web(tmp_path: Path, world: _World) -> None:
    view = up.up(_config(tmp_path), worker=False, web=False)

    assert ("web", "run") not in world.spawned
    assert view.web == "skipped"
    assert view.web_url == "https://web.example.com"


def test_foreground_covers_the_connector(
    tmp_path: Path, world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    waited: list[object] = []
    stopped: list[str] = []
    monkeypatch.setattr(up, "_wait_foreground", waited.extend)
    monkeypatch.setattr(up, "_stop_started", lambda found: stopped.extend(c.name for c, _ in found))

    view = up.up(_config(tmp_path), worker=False, foreground=True)

    assert view.web == "started"
    assert world.foreground[world.spawned.index(("web", "run"))] is True
    assert waited == []  # a connector that exits must not end the foreground run
    assert stopped == ["web"]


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


def test_a_worker_left_on_loopback_gets_a_note(tmp_path: Path) -> None:
    """`torca up --bind` moves the server; a host.toml with the old address must not go unsaid."""
    host = tmp_path / "host.toml"
    api = "http://192.0.2.10:4210/api"
    assert up._other_bridge_note(host, "192.0.2.10:4210", api) is None
    for theirs in ("http://127.0.0.1:4210/api", "http://localhost:4210/api"):
        host.write_text(f'name = "a"\n\n[bridge]\napi_url = "{theirs}"\n')
        note = up._other_bridge_note(host, "192.0.2.10:4210", api)
        assert note is not None
        assert theirs in note
        assert api in note
        assert str(host) in note
        for reached in ("127.0.0.1:4210", "0.0.0.0:4210"):
            assert up._other_bridge_note(host, reached, api) is None, reached
    # a name or a proxy may well be this Bridge
    host.write_text('name = "a"\n\n[bridge]\napi_url = "https://bridge.example.org/api"\n')
    assert up._other_bridge_note(host, "192.0.2.10:4210", api) is None
    host.write_text("not toml at all")
    assert up._other_bridge_note(host, "192.0.2.10:4210", api) is None


def test_the_address_note_comes_from_up(
    tmp_path: Path, world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(tmp_path)
    config.write_text(config.read_text().replace("127.0.0.1:4210", "192.0.2.10:4210"))
    host = tmp_path / "host.toml"
    host.write_text('name = "a"\n\n[bridge]\napi_url = "http://127.0.0.1:4210/api"\n')
    monkeypatch.setattr(up._Child, "running_pid", lambda self: 1 if self.name == "worker" else None)

    view = up.up(config, host_config_path=host, bind="192.0.2.10:4210")
    without = up.up(config, host_config_path=host, bind="192.0.2.10:4210", worker=False)

    assert view.worker == "running"
    assert [n for n in view.notes if "takes no job" in n]
    assert not [n for n in without.notes if "takes no job" in n]
