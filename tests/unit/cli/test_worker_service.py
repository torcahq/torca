import subprocess
from collections.abc import Sequence
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca import prefect_io
from torca.cli import worker as cli
from torca.cli.main import app
from torca.control import worker as control
from torca.host import capabilities, service
from torca.testing.fake_prefect_io import FakePrefectIO


@pytest.fixture
def commands() -> list[list[str]]:
    return []


@pytest.fixture
def prefect() -> FakePrefectIO:
    fake = FakePrefectIO()
    fake.variables["torca_host_host-a"] = {}
    fake.variables["torca_host_host-b"] = {}
    return fake


@pytest.fixture(autouse=True)
def machine(
    tmp_path: Path,
    config_folder: Path,
    monkeypatch: pytest.MonkeyPatch,
    commands: list[list[str]],
    prefect: FakePrefectIO,
) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("TORCA_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.delenv("TORCA_HOST_CONFIG", raising=False)
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "worker-service.log").write_text("log")
    (config_folder / "host.toml").write_text('name = "host-a"\n')

    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        commands.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, "Linger=yes", "")

    def system() -> service.System:
        return service.System(
            run=run,
            home=home,
            environ={"PATH": "/usr/bin"},
            platform="linux",
            init_comm=lambda: "systemd",
        )

    monkeypatch.setattr(cli, "service_system", system)
    monkeypatch.setattr(service, "torca_executable", lambda: "/opt/bin/torca")
    monkeypatch.setattr(capabilities, "detect", lambda: set())
    monkeypatch.setattr(control, "connect", lambda _url: prefect)
    return home / ".config" / "systemd" / "user" / service.UNIT_NAME


def _invoke(*args: str, answer: str | None = None) -> Result:
    return CliRunner().invoke(app, ["worker", "service", *args], input=answer)


def test_install_dry_run(machine: Path, commands: list[list[str]]) -> None:
    result = _invoke("install", "--dry-run")
    assert result.exit_code == 0, result.output
    assert 'ExecStart="/opt/bin/torca" "worker" "run"' in result.output
    assert "would run: systemctl --user enable --now torca-worker.service" in result.output
    assert commands == []
    assert not machine.exists()


def test_install_then_uninstall(machine: Path, commands: list[list[str]], tmp_path: Path) -> None:
    assert _invoke("install").exit_code == 0
    assert machine.exists()
    assert _invoke("uninstall").exit_code == 0
    assert not machine.exists()
    assert ["systemctl", "--user", "disable", "--now", service.UNIT_NAME] in commands
    assert (tmp_path / "state").exists()  # no --purge


def test_uninstall_purge_removes_state_and_report(
    machine: Path, config_folder: Path, tmp_path: Path, prefect: FakePrefectIO
) -> None:
    _invoke("install")
    result = _invoke("uninstall", "--purge", "--yes")
    assert result.exit_code == 0, result.output
    assert not machine.exists()
    assert not (tmp_path / "state").exists()
    assert not (config_folder / "host.toml").exists()
    assert list(prefect.variables) == ["torca_host_host-b"]


def test_purge_needs_confirmation(
    machine: Path, config_folder: Path, tmp_path: Path, prefect: FakePrefectIO
) -> None:
    _invoke("install")
    result = _invoke("uninstall", "--purge", answer="n\n")
    assert result.exit_code != 0
    assert machine.exists()
    assert (tmp_path / "state").exists()
    assert (config_folder / "host.toml").exists()
    assert "torca_host_host-a" in prefect.variables


def test_purge_with_the_bridge_down_removes_local_files(
    config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prefect: FakePrefectIO
) -> None:
    def down(_name: str) -> bool:
        raise prefect_io.PrefectUnavailable("unreachable")

    monkeypatch.setattr(prefect, "delete_variable", down)
    result = _invoke("uninstall", "--purge", "--yes")
    assert result.exit_code == 7, result.output
    assert "torca_host_host-a" in result.output
    assert not (tmp_path / "state").exists()
    assert not (config_folder / "host.toml").exists()


def test_purge_refuses_a_state_folder_that_holds_home(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TORCA_STATE_DIR", str(tmp_path))
    result = _invoke("uninstall", "--purge", "--yes")
    assert result.exit_code == 5, result.output
    assert (tmp_path / "home").exists()
