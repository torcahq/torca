"""`torca up` and `torca down` with `[gateway] enabled` (M2-E11-S1c), without real children."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from torca import bridge, prefect_server
from torca.config.load import ConfigError
from torca.control import bridge as bridge_control
from torca.control import up

GATEWAY_CONFIG = """\
[bridge]
installation = "a1b2"

[prefect]
api_url = "http://{bind}/api"

[gateway]
enabled = true
listen = "127.0.0.1:4220"
"""


@pytest.fixture(autouse=True)
def _home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in [k for k in os.environ if k.startswith(("TORCA_", "XDG_"))]:
        monkeypatch.delenv(key)
    monkeypatch.setenv("HOME", str(tmp_path))


class _Popen:
    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return None


@pytest.fixture
def fakes(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the server, ``bridge apply`` and the children; record what ``up`` started."""
    seen: dict[str, Any] = {"spawned": [], "binds": []}

    def server(
        cfg: object, bind: str, data: Path, source: Path, **_: object
    ) -> tuple[str, prefect_server.ServerSpec]:
        seen["binds"].append(bind)
        return "started", prefect_server.ServerSpec(home=data / "prefect-server", bind=bind)

    def spawn(child: up._Child, env: dict[str, str], *, foreground: bool) -> _Popen:
        seen["spawned"].append(child.args)
        return _Popen(4242)

    monkeypatch.setattr(up, "_server", server)
    monkeypatch.setattr(bridge_control, "apply", lambda path: None)
    monkeypatch.setattr(bridge, "bridge_running", lambda data: True)
    monkeypatch.setattr(up, "_spawn", spawn)
    monkeypatch.setattr(up, "gateway_ready", lambda listen: True)
    return seen


def test_gateway_started_and_prefect_on_loopback(tmp_path: Path, fakes: dict[str, Any]) -> None:
    config = tmp_path / "torca.toml"
    config.write_text(GATEWAY_CONFIG.format(bind="127.0.0.1:4210"), encoding="utf-8")

    view = up.up(config, worker=False)

    assert fakes["binds"] == ["127.0.0.1:4210"]
    assert ("gateway", "run") in fakes["spawned"]
    assert view.gateway == "started"
    assert view.join_command == (
        "torca worker join https://<gateway-address>/api "
        "--token <run: torca hosts token add NAME> --no-service"
    )
    assert any("torca hosts token add <host>" in note for note in view.notes)
    assert not any("--bind <private-address>" in note for note in view.notes)


def test_gateway_disabled_starts_no_gateway(tmp_path: Path, fakes: dict[str, Any]) -> None:
    config = tmp_path / "torca.toml"
    text = GATEWAY_CONFIG.format(bind="127.0.0.1:4210").replace("enabled = true", "")
    config.write_text(text, encoding="utf-8")

    view = up.up(config, worker=False)

    assert ("gateway", "run") not in fakes["spawned"]
    assert view.gateway == "disabled"


@pytest.mark.parametrize("bind", ["0.0.0.0:4210", "[::]:4210"])
def test_non_loopback_bind_refused(tmp_path: Path, fakes: dict[str, Any], bind: str) -> None:
    config = tmp_path / "torca.toml"
    config.write_text(GATEWAY_CONFIG.format(bind=bind), encoding="utf-8")

    with pytest.raises(ConfigError, match="loopback") as raised:
        up.up(config, worker=False)

    assert "gateway.enabled" in str(raised.value)
    assert fakes["binds"] == []
    assert fakes["spawned"] == []


def test_down_stops_the_gateway(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = tmp_path / "torca.toml"
    config.write_text(GATEWAY_CONFIG.format(bind="127.0.0.1:4210"), encoding="utf-8")
    stopped: list[str] = []

    def stop_child(child: up._Child) -> bool:
        stopped.append(child.name)
        return child.name == "gateway"

    monkeypatch.setattr(up, "_stop_child", stop_child)
    monkeypatch.setattr(prefect_server, "stop", lambda spec, timeout_s: False)

    view = up.down(config)

    assert stopped == ["web", "worker", "gateway", "bridge"]
    assert view.gateway == "stopped"
