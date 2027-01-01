"""``torca up`` and ``torca down`` in a temporary HOME, with a real embedded Prefect server.

Every command runs as a subprocess, as a user would run it. Only the pid files of the temporary
HOME are ever acted on, so a torca running on the test machine is never touched.
"""

from __future__ import annotations

import os
import socket
import subprocess
import tomllib
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from torca_testing.prefect_harness import PrefectServer, descendants, free_port, pid_alive, scaled

from torca import prefect_server as ps
from torca.control.up import torca_command

TIMEOUT_S = 240


class Home:
    """A temporary HOME and the environment of the ``torca`` commands run in it."""

    def __init__(self, root: Path) -> None:
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.env = {
            k: v for k, v in os.environ.items() if not k.startswith(("PREFECT_", "TORCA_", "XDG_"))
        }
        self.env["HOME"] = str(root)

    @property
    def config(self) -> Path:
        return self.root / ".config" / "torca"

    @property
    def data(self) -> Path:
        return self.root / ".local" / "share" / "torca"

    @property
    def state(self) -> Path:
        return self.root / ".local" / "state" / "torca"

    def torca(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603
            [*torca_command(), *args],
            env=self.env,
            capture_output=True,
            text=True,
            timeout=scaled(TIMEOUT_S),
            check=False,
        )

    def pid(self, name: str) -> int | None:
        path = self.state / f"{name}.pid"
        return int(path.read_text()) if path.exists() else None

    def server_spec(self, port: int) -> ps.ServerSpec:
        return ps.ServerSpec(home=ps.default_home(self.data), bind=f"127.0.0.1:{port}")

    def write_host_toml(self, port: int) -> None:
        self.config.mkdir(parents=True, exist_ok=True)
        (self.config / "host.toml").write_text(
            f'[bridge]\napi_url = "http://127.0.0.1:{port}/api"\n', encoding="utf-8"
        )


@pytest.fixture
def home(tmp_path: Path) -> Iterator[Home]:
    h = Home(tmp_path / "home")
    try:
        yield h
    finally:
        h.torca("down")


def _ok(result: subprocess.CompletedProcess[str]) -> subprocess.CompletedProcess[str]:
    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    return result


def test_up_fresh_home(home: Home) -> None:
    port = free_port()
    result = _ok(home.torca("up", "--bind", f"127.0.0.1:{port}", "--no-worker"))

    assert f"dashboard: http://127.0.0.1:{port}" in result.stdout
    assert "torca worker join" not in result.stdout  # nobody else can reach loopback
    assert "cannot join yet" in result.stderr
    text = (home.config / "torca.toml").read_text(encoding="utf-8")
    data = tomllib.loads(text)
    assert set(data) == {"bridge", "prefect"}
    assert set(data["bridge"]) == {"installation"}
    assert data["bridge"]["installation"] == (home.data / "installation").read_text().strip()
    assert data["prefect"] == {"api_url": f"http://127.0.0.1:{port}/api"}
    other = [
        line for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")
    ]
    assert len(other) == 4  # two table headers, two keys
    assert httpx.get(f"http://127.0.0.1:{port}/api/health", timeout=5).status_code == 200
    bridge_pid = home.pid("bridge")
    assert bridge_pid is not None
    assert pid_alive(bridge_pid)
    assert (home.state / "bridge.log").exists()
    assert home.pid("worker") is None


def test_up_idempotent(home: Home) -> None:
    port = free_port()
    home.write_host_toml(port)
    _ok(home.torca("up", "--bind", f"127.0.0.1:{port}"))
    config = (home.config / "torca.toml").read_text(encoding="utf-8")
    server = ps.status(home.server_spec(port)).pid
    bridge, worker = home.pid("bridge"), home.pid("worker")
    assert None not in (server, bridge, worker)

    again = _ok(home.torca("up"))  # the bind now comes from torca.toml

    assert "Prefect server: running" in again.stdout
    assert "Bridge: running" in again.stdout
    assert "worker: running" in again.stdout
    assert ps.status(home.server_spec(port)).pid == server
    assert (home.pid("bridge"), home.pid("worker")) == (bridge, worker)
    assert (home.config / "torca.toml").read_text(encoding="utf-8") == config


def test_up_moves_to_another_bind_once_torca_is_down(home: Home) -> None:
    old, new = free_port(), free_port()
    home.write_host_toml(old)
    _ok(home.torca("up", "--bind", f"127.0.0.1:{old}"))
    before = (home.config / "torca.toml").read_text(encoding="utf-8")

    refused = home.torca("up", "--bind", f"127.0.0.1:{new}")

    assert refused.returncode == 2, refused.stderr
    assert "torca down" in refused.stderr
    assert (home.config / "torca.toml").read_text(encoding="utf-8") == before
    _ok(home.torca("down"))
    moved = _ok(home.torca("up", "--bind", f"127.0.0.1:{new}"))
    assert "worker: started" in moved.stdout
    assert httpx.get(f"http://127.0.0.1:{new}/api/health", timeout=5).status_code == 200
    after = (home.config / "torca.toml").read_text(encoding="utf-8")
    assert after == before.replace(f":{old}/", f":{new}/")
    host = tomllib.loads((home.config / "host.toml").read_text(encoding="utf-8"))
    assert host["bridge"]["api_url"] == f"http://127.0.0.1:{new}/api"


def test_up_external_refuses_a_disagreeing_torca_toml(home: Home) -> None:
    home.config.mkdir(parents=True)
    original = '[prefect]\napi_url = "http://127.0.0.1:4999/api"\n'
    (home.config / "torca.toml").write_text(original, encoding="utf-8")

    result = home.torca("up", "--external", f"http://127.0.0.1:{free_port()}/api")

    assert result.returncode == 2, result.stderr
    assert "api_url" in result.stderr
    assert (home.config / "torca.toml").read_text(encoding="utf-8") == original


def test_down_stops_all(home: Home) -> None:
    port = free_port()
    home.write_host_toml(port)
    _ok(home.torca("up", "--bind", f"127.0.0.1:{port}"))
    server = ps.status(home.server_spec(port)).pid
    bridge, worker = home.pid("bridge"), home.pid("worker")
    assert server is not None
    assert bridge is not None
    assert worker is not None
    tree = [p for root in (server, bridge, worker) for p in (root, *descendants(root))]

    result = _ok(home.torca("down"))

    assert "worker: stopped" in result.stdout
    assert "Bridge: stopped" in result.stdout
    assert "Prefect server: stopped" in result.stdout
    assert [p for p in tree if pid_alive(p)] == []
    assert not list(home.state.glob("*.pid"))
    assert not home.server_spec(port).pid_path.exists()
    assert ps.port_free(f"127.0.0.1:{port}")
    again = _ok(home.torca("down"))
    assert again.stdout.count("not running") == 3


def test_up_external_starts_no_server(home: Home, prefect_server: PrefectServer) -> None:
    result = _ok(home.torca("up", "--external", prefect_server.api_url, "--no-worker"))

    assert "Prefect server: external" in result.stdout
    assert not ps.default_home(home.data).exists()
    data = tomllib.loads((home.config / "torca.toml").read_text(encoding="utf-8"))
    assert data["prefect"]["api_url"] == prefect_server.api_url
    bridge = home.pid("bridge")
    assert bridge is not None
    assert pid_alive(bridge)

    down = _ok(home.torca("down"))

    assert "Prefect server: not running" in down.stdout
    assert not pid_alive(bridge)
    assert httpx.get(f"{prefect_server.api_url}/health", timeout=5).status_code == 200


def test_up_port_in_use(home: Home) -> None:
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        port = busy.getsockname()[1]

        result = home.torca("up", "--bind", f"127.0.0.1:{port}")

    assert result.returncode == 3, result.stderr
    assert "already in use" in result.stderr
    assert home.pid("bridge") is None
    assert home.pid("worker") is None
    assert not home.server_spec(port).pid_path.exists()


def _environ(pid: int) -> dict[str, str]:
    raw = Path(f"/proc/{pid}/environ").read_bytes()
    return dict(item.decode().split("=", 1) for item in raw.split(b"\0") if b"=" in item and item)


@pytest.mark.skipif(not Path("/proc/self/environ").exists(), reason="reads /proc")
def test_up_ignores_user_prefect_profile(home: Home) -> None:
    decoy = "http://127.0.0.1:9/api"  # nothing listens on the discard port
    profiles = home.root / ".prefect" / "profiles.toml"
    profiles.parent.mkdir()
    profiles.write_text(
        f'active = "mine"\n[profiles.mine]\nPREFECT_API_URL = "{decoy}"\n', encoding="utf-8"
    )
    before = sorted(p.name for p in profiles.parent.iterdir())
    home.env["PREFECT_API_URL"] = decoy
    home.env["PREFECT_PROFILES_PATH"] = str(profiles)
    port = free_port()

    _ok(home.torca("up", "--bind", f"127.0.0.1:{port}", "--no-worker"))

    api_url = f"http://127.0.0.1:{port}/api"
    for pid in (ps.status(home.server_spec(port)).pid, home.pid("bridge")):
        assert pid is not None
        env = _environ(pid)
        assert env["PREFECT_API_URL"] == api_url
        assert not env["PREFECT_PROFILES_PATH"].startswith(str(profiles.parent))
        assert decoy not in env.values()
    assert sorted(p.name for p in profiles.parent.iterdir()) == before
