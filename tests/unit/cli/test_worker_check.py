"""``torca worker check``: the table, and ``--probe`` clearing the sticky login flag."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca import paths
from torca.cli.main import app
from torca.control import worker as control
from torca.host.checks import HostCheck
from torca.host.watchkeeper import auth_flag_at, set_auth_flag
from torca.plugins import RunnerProbe
from torca.testing.fake_prefect_io import FakePrefectIO


@pytest.fixture(autouse=True)
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(control, "connect", lambda _url: FakePrefectIO())


class _Runner:
    """Stands in for ``claude_agent``: ``probe(deep=True)`` is the real model call."""

    deep_result = RunnerProbe(available=True, authenticated=True, detail="ok")
    calls: list[bool] = []  # noqa: RUF012

    def __init__(self, *_a: Any, **_k: Any) -> None:
        pass

    def probe(self, *, deep: bool = False) -> RunnerProbe:
        self.calls.append(deep)
        return self.deep_result if deep else RunnerProbe(available=True, authenticated=False)


@pytest.fixture
def runner(monkeypatch: pytest.MonkeyPatch) -> type[_Runner]:
    _Runner.calls = []
    _Runner.deep_result = RunnerProbe(available=True, authenticated=True, detail="ok")
    monkeypatch.setattr(control, "make_runner", lambda *_a, **_k: _Runner())
    monkeypatch.setattr(
        control,
        "host_checks",
        lambda *_a, **_k: [HostCheck(name="prefect", ok=True, detail="reachable")],
    )
    return _Runner


def _run(*args: str) -> Any:
    return CliRunner().invoke(app, ["worker", "check", *args])


def test_check_prints_table(runner: type[_Runner]) -> None:
    result = _run()
    assert result.exit_code == 0, result.output
    assert "prefect" in result.output
    assert "accepting" in result.output
    assert runner.calls == []  # no model call without --probe


def test_check_json(runner: type[_Runner]) -> None:
    result = CliRunner().invoke(app, ["--json", "worker", "check"])
    data = json.loads(result.stdout)
    assert data["accepting"] is True
    assert data["checks"][0]["name"] == "prefect"


def test_check_exit_4_on_hard_failure(
    runner: type[_Runner], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        control, "host_checks", lambda *_a, **_k: [HostCheck(name="git", ok=False, detail="no git")]
    )
    result = _run()
    assert result.exit_code == 4
    assert "no git" in result.output


def test_check_probe_clears_auth_flag(runner: type[_Runner]) -> None:
    state = paths.state_dir()
    set_auth_flag(state, "claude")
    assert auth_flag_at(state, "claude") is not None
    result = _run("--probe")
    assert result.exit_code == 0, result.output
    assert True in runner.calls
    assert auth_flag_at(state, "claude") is None
    assert "flag cleared" in result.output


def test_check_failed_probe_keeps_auth_flag(runner: type[_Runner]) -> None:
    runner.deep_result = RunnerProbe(available=True, authenticated=False, detail="login expired")
    state = paths.state_dir()
    set_auth_flag(state, "claude")
    result = _run("--probe")
    assert result.exit_code == 4
    assert "login expired" in result.output
    assert auth_flag_at(state, "claude") is not None


def test_check_inconclusive_probe_keeps_auth_flag(runner: type[_Runner]) -> None:
    runner.deep_result = RunnerProbe(available=True, authenticated=None, detail="session crashed")
    state = paths.state_dir()
    set_auth_flag(state, "claude")
    assert _run("--probe").exit_code == 4
    assert auth_flag_at(state, "claude") is not None
