"""RUNNER-KEY-FIX: the periodic health check and the sticky auth flag know the runner's
``credentials`` reference (never the key), and a runner that cannot be built with it is refused."""

from __future__ import annotations

import sys
from collections.abc import Mapping
from pathlib import Path

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from torca import prefect_io
from torca.config.schema import HostConfig, RunnerConfig, TorcaConfig
from torca.core.job import RunnerCredentialsError, RunnerSetup, default_runner_factory
from torca.host import watchkeeper as wk_mod
from torca.host.checks import HostCheck, blocked_runners
from torca.host.guards import auth_failed_at, mark_auth_failed
from torca.host.watchkeeper import Watchkeeper, auth_flag_at
from torca.plugins import auth_flag_name, auth_key
from torca.prefect_io import RouteInfo

REF = "env:TORCA_KEY"
KEY = "sk-ant-api03-" + "FAKE" + "k" * 30


def _keeper(
    tmp_path: Path, routes: Mapping[str, RouteInfo], environ: Mapping[str, str] | None = None
) -> Watchkeeper:
    home = tmp_path / "home"  # no ~/.claude/.credentials.json
    home.mkdir(exist_ok=True)
    host = HostConfig.model_validate(
        {"name": "host-a", "limit": 1, "scratch": str(tmp_path / "scratch")}
    )
    return Watchkeeper(
        host,
        io=FakePrefectIO(installation="a1b2"),
        read_routes=lambda: routes,
        api_url="http://127.0.0.1:4999/api",
        prefect_home=tmp_path / "prefect-home",
        state_dir=tmp_path / "state",
        runners={"claude": RunnerConfig.model_validate({"type": "claude_agent"})},
        capabilities=("os:linux",),
        environ=environ if environ is not None else {"PATH": "/usr/bin", "HOME": str(home)},
    )


def _route(ref: str | None) -> dict[str, RouteInfo]:
    creds = {} if ref is None else {"claude": ref}
    return {"default": RouteInfo(name="default", requires=(), credentials=creds)}


def _runner_auth(keeper: Watchkeeper, monkeypatch: pytest.MonkeyPatch) -> HostCheck | None:
    monkeypatch.setenv("HOME", str(keeper._environ["HOME"]))
    monkeypatch.setenv("TORCA_KEY", KEY)
    keeper._refresh_credentials(1e9)
    found = [
        r
        for r in keeper._host_checks(0)
        if isinstance(r, HostCheck) and r.name == "runner_auth:claude"
    ]
    return found[0] if found else None


def test_a_host_without_login_but_with_the_key_is_not_blocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    keeper = _keeper(tmp_path, _route(REF))
    result = _runner_auth(keeper, monkeypatch)
    assert result is not None
    assert result.ok, result.detail
    assert "claude" not in blocked_runners(keeper._host_checks(0))
    assert keeper.credentials_of("claude") == REF
    assert KEY not in repr(keeper.__dict__)


def test_without_a_reference_the_machine_login_is_what_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On macOS a missing credential file is not proof (the Keychain holds the login).
    monkeypatch.setattr(sys, "platform", "linux")
    keeper = _keeper(tmp_path, _route(None))
    result = _runner_auth(keeper, monkeypatch)
    assert result is not None
    assert not result.ok  # no ~/.claude/.credentials.json


def test_a_reference_this_host_cannot_resolve_blocks_the_runner_and_names_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    keeper = _keeper(tmp_path, _route("env:NO_SUCH_KEY"))
    result = _runner_auth(keeper, monkeypatch)
    assert result is not None
    assert not result.ok
    assert "env:NO_SUCH_KEY" in result.detail


def test_the_route_description_carries_the_reference_only(monkeypatch: pytest.MonkeyPatch) -> None:
    text = prefect_io.route_description(("a",), (), REF)
    assert prefect_io.parse_route_credentials(text) == REF
    assert prefect_io.parse_route_description(text) == ("a",)
    plain = prefect_io.route_description(("a",), ())
    assert "credentials" not in plain
    assert prefect_io.parse_route_credentials(plain) == "host_login"
    assert prefect_io.parse_route_credentials(None) == "host_login"


def test_apply_writes_the_reference_into_the_queues_of_that_runner() -> None:
    cfg = TorcaConfig.model_validate(
        {
            "runners": {
                "claude": {"type": "claude_agent", "credentials": REF},
                "other": {"type": "claude_agent"},
            },
            "routes": {"default": {}},
            "defaults": {"route": "default", "runner": "claude"},
        }
    )
    desired = prefect_io._desired(cfg, "a1b2")
    by_name = {q.name: q.description for q in desired.queues}
    assert prefect_io.parse_route_credentials(by_name["default@claude"]) == REF
    assert prefect_io.parse_route_credentials(by_name["default@other"]) == "host_login"


def test_a_keyed_flag_does_not_block_host_login_jobs_and_the_reverse(tmp_path: Path) -> None:
    state = tmp_path / "state"
    # a bad key
    mark_auth_failed(state, auth_key("claude", REF))
    assert auth_failed_at(state, auth_key("claude", REF)) is not None
    assert auth_failed_at(state, auth_key("claude", "host_login")) is None
    assert auth_flag_at(state, "claude", REF) is not None
    assert auth_flag_at(state, "claude") is None
    # and the reverse; another reference is a key of its own
    other = tmp_path / "other"
    mark_auth_failed(other, auth_key("claude", "host_login"))
    assert auth_flag_at(other, "claude") is not None
    assert auth_flag_at(other, "claude", REF) is None
    assert auth_flag_at(state, "claude", "env:OTHER") is None


def test_the_flag_file_name_is_safe_for_a_file_reference() -> None:
    name = auth_flag_name("claude", "file:/etc/torca/key")
    assert "/" not in name
    assert name.startswith("claude~")
    assert auth_flag_name("claude", "host_login") == "claude"


def test_the_periodic_check_reads_the_flag_of_the_runners_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    keeper = _keeper(tmp_path, _route(REF))
    monkeypatch.setenv("TORCA_KEY", KEY)
    keeper._refresh_credentials(1e9)
    wk_mod.set_auth_flag(keeper.state_dir, "claude")  # a host-login failure: not this runner's
    assert not [r for r in keeper._with_auth_flags([]) if not r.ok]
    wk_mod.set_auth_flag(keeper.state_dir, "claude", REF)
    flagged = [r for r in keeper._with_auth_flags([]) if not r.ok]
    assert len(flagged) == 1
    assert "API key" in flagged[0].detail


def test_a_runner_whose_signature_cannot_be_read_is_refused_with_a_reference(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class Opaque:
        def __init__(self, **kw: object) -> None:
            raise AssertionError("must not be built")

    monkeypatch.setattr("torca.core.job.load", lambda _kind, _type: Opaque)

    def unreadable(_obj: object) -> object:
        raise ValueError("no signature")

    monkeypatch.setattr("torca.core.job.inspect.signature", unreadable)

    def setup(credentials: str) -> RunnerSetup:
        return RunnerSetup(
            name="claude",
            type="opaque",
            state_dir=tmp_path,
            environ={},
            pass_env=(),
            credentials=credentials,
        )

    with pytest.raises(RunnerCredentialsError) as err:
        default_runner_factory(setup(REF))
    assert REF in str(err.value)
    # without a reference the runner is built as before
    with pytest.raises(AssertionError):
        default_runner_factory(setup("host_login"))
