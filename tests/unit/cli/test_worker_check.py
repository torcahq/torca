"""``torca worker check``: the table, and ``--probe`` clearing the sticky login flag."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca import paths, prefect_io
from torca.cli.main import app
from torca.contracts.base import CONTRACT_MAJOR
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


def _bridge(monkeypatch: pytest.MonkeyPatch, minimum: str) -> None:
    fake = FakePrefectIO()
    fake.variables[prefect_io.INSTALL_VARIABLE] = {
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": minimum,
    }
    monkeypatch.setattr(control, "connect", lambda _url: fake)


def test_check_refuses_a_torca_below_the_bridge_minimum(
    runner: type[_Runner], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(control, "__version__", "1.5.1")
    _bridge(monkeypatch, "999.0.0")
    result = _run()
    assert result.exit_code == 4, result.output
    assert "not accepting" in result.output
    assert "the Bridge needs torca 999.0.0 or newer" in result.output
    assert "`torca worker upgrade`" in result.output


def test_check_shows_the_version_it_passed(
    runner: type[_Runner], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(control, "__version__", "1.5.1")
    _bridge(monkeypatch, "0.2.0")
    result = CliRunner().invoke(app, ["--json", "worker", "check"])
    assert result.exit_code == 0, result.output
    rows = {r["name"]: r for r in json.loads(result.stdout)["checks"]}
    assert rows["version"]["ok"] is True
    assert "the Bridge needs 0.2.0 or newer" in rows["version"]["detail"]


def test_check_without_a_published_install_has_no_version_row(runner: type[_Runner]) -> None:
    result = CliRunner().invoke(app, ["--json", "worker", "check"])
    assert "version" not in {r["name"] for r in json.loads(result.stdout)["checks"]}
