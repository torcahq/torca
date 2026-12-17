"""The host's gateway token reaches the Prefect worker child, never a job's agent (M2-E11-S1c)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from torca import prefect_io
from torca.config.load import ConfigError
from torca.config.schema import HostConfig, RunnerConfig
from torca.control import worker as control
from torca.host.checks import HostCheck
from torca.host.process import scrub_env
from torca.host.watchkeeper import BACKOFF_MAX_S, REFUSED_DETAIL, Watchkeeper, child_env
from torca.plugins import CheckResult, RunnerProbe
from torca.prefect_io import RouteInfo
from torca.testing.fake_prefect_io import FakePrefectIO

TOKEN = "torca_h_" + "A" * 43  # a made-up token
API_URL = "http://127.0.0.1:4220/api"


class _Child:
    def __init__(self, pid: int) -> None:
        self.pid = pid

    def poll(self) -> int | None:
        return None

    def stop(self, grace_s: float) -> None:
        pass


class _Spawner:
    def __init__(self) -> None:
        self.envs: list[dict[str, str]] = []

    def __call__(self, argv: Sequence[str], env: Mapping[str, str]) -> _Child:
        self.envs.append(dict(env))
        return _Child(40000 + len(self.envs))


def _checks(running: int) -> list[CheckResult]:
    return [HostCheck(name="prefect", ok=True, detail="reachable")]


def _keeper(tmp_path: Path, spawner: _Spawner, api_key: str | None) -> Watchkeeper:
    host = HostConfig.model_validate(
        {"name": "host-a", "limit": 1, "scratch": str(tmp_path / "scratch")}
    )
    return Watchkeeper(
        host,
        io=FakePrefectIO(installation="a1b2"),
        read_routes=lambda: {"default": RouteInfo(name="default", requires=())},
        api_url=API_URL,
        prefect_home=tmp_path / "prefect-home",
        state_dir=tmp_path / "state",
        runners={"fake": RunnerConfig.model_validate({"type": "fake"})},
        capabilities=["os:linux"],
        probes={"fake": lambda: RunnerProbe(available=True, authenticated=True)},
        spawn=spawner,
        kill_group=lambda pgid: True,
        checks=_checks,
        environ={"PATH": "/usr/bin", "HOME": str(tmp_path), "PREFECT_API_KEY": "users-own"},
        prefect=["prefect"],
        boot_time=lambda: None,
        api_key=api_key,
    )


def test_child_env_has_api_key(tmp_path: Path) -> None:
    spawner = _Spawner()
    keeper = _keeper(tmp_path, spawner, TOKEN)
    keeper.start()
    keeper.tick()

    env = spawner.envs[0]
    assert env["PREFECT_API_KEY"] == TOKEN
    assert env["PREFECT_API_URL"] == API_URL
    headers = json.loads(env["PREFECT_CLIENT_CUSTOM_HEADERS"])
    assert headers == {"Authorization": f"Bearer {TOKEN}"}


def test_child_env_without_token_drops_the_users_key(tmp_path: Path) -> None:
    spawner = _Spawner()
    keeper = _keeper(tmp_path, spawner, None)
    keeper.start()
    keeper.tick()

    env = spawner.envs[0]
    assert "PREFECT_API_KEY" not in env
    assert "PREFECT_CLIENT_CUSTOM_HEADERS" not in env


def test_agent_env_has_no_api_key(tmp_path: Path) -> None:
    # The flow run inherits the worker child's environment; its agent and verify commands get
    # scrub_env() of it.
    flow_run_env = child_env(API_URL, tmp_path / "home", {"PATH": "/usr/bin"}, api_key=TOKEN)
    assert flow_run_env["PREFECT_API_KEY"] == TOKEN

    agent_env = scrub_env(
        flow_run_env,
        runner_env={"ANTHROPIC_API_KEY": "x"},
        pass_env=(),
        job_dir=tmp_path / "job",
        keep_home=False,
    )
    assert not [k for k in agent_env if k.startswith("PREFECT_")]
    assert TOKEN not in json.dumps(agent_env)

    with pytest.raises(ValueError, match="PREFECT_API_KEY"):
        scrub_env(
            flow_run_env,
            runner_env={},
            pass_env=("PREFECT_API_KEY",),
            job_dir=tmp_path / "job",
            keep_home=False,
        )


def test_host_token_is_resolved_from_a_file(tmp_path: Path) -> None:
    token_file = tmp_path / "host-token"
    token_file.write_text(TOKEN + "\n", encoding="utf-8")
    token_file.chmod(0o600)
    host = HostConfig.model_validate(
        {"bridge": {"api_url": API_URL, "token": f"file:{token_file}"}}
    )
    assert control.host_token(host) == TOKEN
    assert control.host_token(HostConfig()) is None

    missing = HostConfig.model_validate({"bridge": {"token": f"file:{tmp_path / 'none'}"}})
    with pytest.raises(ConfigError, match=r"bridge\.token"):
        control.host_token(missing)


def test_configure_sends_the_key_on_torcas_own_calls(tmp_path: Path) -> None:
    try:
        prefect_io.configure(API_URL, tmp_path / "prefect", api_key=TOKEN)
        target = prefect_io._target()
        assert target.api_key == TOKEN
        assert TOKEN not in repr(target)
        prefect_io.reset()
        prefect_io.configure(API_URL, tmp_path / "prefect")
        assert prefect_io._target().api_key is None
    finally:
        prefect_io.reset()


def _gateway(token_ok: bool, open_without_token: bool = False) -> Any:
    import httpx

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/health"
        auth = request.headers.get("authorization")
        if auth == f"Bearer {TOKEN}" and token_ok:
            return httpx.Response(200, json=True)
        return httpx.Response(200 if open_without_token and auth is None else 401)

    return httpx.MockTransport(handler)


def test_gateway_check() -> None:
    ok = control.gateway_check(API_URL, TOKEN, transport=_gateway(True))
    assert (ok.name, ok.ok, ok.detail, ok.hard) == ("gateway", True, "ok", False)

    revoked = control.gateway_check(API_URL, TOKEN, transport=_gateway(False))
    assert not revoked.ok
    assert "refuses" in revoked.detail

    direct = control.gateway_check(API_URL, TOKEN, transport=_gateway(True, True))
    assert not direct.ok
    assert "not the gateway" in direct.detail
    for check in (ok, revoked, direct):
        assert TOKEN not in check.detail


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def time(self) -> float:
        return 1_700_000_000.0 + self.now

    def monotonic(self) -> float:
        return self.now


class _RevokedIO(FakePrefectIO):
    """The gateway refuses the token: every read is a 401."""

    def __init__(self) -> None:
        super().__init__(installation="a1b2")
        self.refused = False

    def read_variable(self, name: str) -> Any:
        if self.refused:
            raise prefect_io.PrefectAuthRefused(f"read_variable {name}: Prefect API answered 401")
        return super().read_variable(name)


class _Exits(_Child):
    def __init__(self, pid: int) -> None:
        super().__init__(pid)
        self.code: int | None = None

    def poll(self) -> int | None:
        return self.code


def test_refused_token_keeps_the_child_stopped(tmp_path: Path) -> None:
    """The child exits on its first 401; the Watchkeeper checks at once, says why, and does not
    start it again while the gateway refuses the token."""
    host = HostConfig.model_validate(
        {
            "name": "host-a",
            "limit": 1,
            "scratch": str(tmp_path / "scratch"),
            "guards": {"min_free_disk_gb": 0, "min_free_ram_gb": 0},
        }
    )
    io = _RevokedIO()
    clock = _Clock()
    children: list[_Exits] = []

    def spawn(argv: Sequence[str], env: Mapping[str, str]) -> _Exits:
        children.append(_Exits(40000 + len(children)))
        return children[-1]

    keeper = Watchkeeper(
        host,
        io=io,
        read_routes=lambda: {"default": RouteInfo(name="default", requires=())},
        api_url=API_URL,
        prefect_home=tmp_path / "prefect-home",
        state_dir=tmp_path / "state",
        runners={"fake": RunnerConfig.model_validate({"type": "fake"})},
        probes={"fake": lambda: RunnerProbe(available=True, authenticated=True)},
        spawn=spawn,
        kill_group=lambda pgid: True,
        prefect=["prefect"],
        boot_time=lambda: None,
        api_key=TOKEN,
        clock=clock,
    )
    keeper.start()
    keeper.tick()
    assert len(children) == 1
    assert keeper.healthy

    io.refused = True
    children[0].code = 1  # Prefect's worker gives up on a 4xx
    keeper.tick()
    assert not keeper.healthy
    prefect = next(r for r in keeper.results if getattr(r, "name", "") == "prefect")
    assert prefect.detail == REFUSED_DETAIL
    for _ in range(3):  # past every backoff and check: still not started
        clock.now += BACKOFF_MAX_S
        keeper.tick()
    assert len(children) == 1
