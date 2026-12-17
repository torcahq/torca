"""``torca worker upgrade``: drain, install, check, roll back (M2-E6-S4)."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Sequence
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli import worker as cli
from torca.cli.main import app
from torca.control import worker as control
from torca.host import service
from torca.host import upgrade as upgrading
from torca.host.upgrade import Step, UpgradeError, UpgradeHost, UvInstaller
from torca.host.watchkeeper import DRAIN_FILE
from torca.prefect_io import PrefectError
from torca.testing.fake_prefect_io import FakePrefectIO


class FakeInstaller:
    """Installs versions by name; the ones in ``broken`` fail their check."""

    executable = "/tools/torca/bin/torca"

    def __init__(self, version: str = "0.2.0", *, fail_install: set[str] | None = None) -> None:
        self.version = version
        self.installs: list[str] = []
        self.fail_install = fail_install or set()

    def current_version(self) -> str:
        return self.version

    def install(self, spec: str) -> None:
        self.installs.append(spec)
        if spec in self.fail_install:
            raise UpgradeError(f"cannot install {spec}")
        self.version = spec or "9.9.9"


class FakeHost:
    """A host with a drain file, a check that fails for ``broken`` versions and a service."""

    def __init__(
        self, installer: FakeInstaller, broken: set[str] | None = None, *, draining: bool = False
    ) -> None:
        self.installer = installer
        self.broken = broken or set()
        self.drained = draining
        self.log: list[str] = []

    def check(self) -> str:
        self.log.append(f"check {self.installer.version}")
        if self.installer.version in self.broken:
            raise UpgradeError("`worker check` exited 4: runner claude: not logged in")
        return f"host host-a: accepting ({self.installer.version})"

    def drain(self) -> None:
        self.log.append("drain")
        self.drained = True

    def undrain(self) -> None:
        self.log.append("undrain")
        self.drained = False

    def restart(self) -> None:
        self.log.append(f"restart {self.installer.version}")

    def steps(self) -> UpgradeHost:
        return UpgradeHost(
            draining=lambda: self.drained,
            drain=self.drain,
            undrain=self.undrain,
            check=self.check,
            restart=self.restart,
        )


def _versions(state: Path) -> dict[str, str]:
    data: dict[str, str] = json.loads((state / upgrading.VERSIONS_FILE).read_text())
    return data


def test_upgrade_success_undrains(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0")
    host = FakeHost(installer)
    seen: list[Step] = []
    result = upgrading.upgrade(
        "0.3.0",
        installer=installer,
        host=host.steps(),
        state_dir=tmp_path,
        minimum="0.2.0",
        on_step=seen.append,
    )
    assert result.ok
    assert result.outcome == "upgraded"
    assert (result.previous, result.installed) == ("0.2.0", "0.3.0")
    assert installer.installs == ["0.3.0"]
    assert host.log == ["drain", "check 0.3.0", "restart 0.3.0", "undrain"]
    assert not host.drained
    assert [s.name for s in seen] == [
        "record",
        "drain",
        "install 0.3.0",
        "check 0.3.0",
        "restart",
        "undrain",
    ]
    assert all(s.ok for s in seen)
    versions = _versions(tmp_path)
    assert versions["previous"] == "0.2.0"
    assert versions["outcome"] == "upgraded"


def test_upgrade_to_bad_build_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0")
    host = FakeHost(installer, broken={"0.3.0"})
    result = upgrading.upgrade("0.3.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert not result.ok
    assert result.outcome == "rolled_back"
    assert installer.installs == ["0.3.0", "0.2.0"]  # the previous version installed again
    assert installer.version == "0.2.0"
    assert host.log == ["drain", "check 0.3.0", "check 0.2.0", "restart 0.2.0", "undrain"]
    assert not host.drained  # the worker accepts jobs again
    failed = [s for s in result.steps if not s.ok]
    assert [s.name for s in failed] == ["check 0.3.0"]
    assert "not logged in" in failed[0].detail
    assert _versions(tmp_path)["outcome"] == "rolled_back"


def test_failed_install_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0", fail_install={"0.3.0"})
    host = FakeHost(installer)
    result = upgrading.upgrade("0.3.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "rolled_back"
    assert installer.installs == ["0.3.0", "0.2.0"]
    assert not host.drained


def test_failed_rollback_stays_drained(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0", fail_install={"0.3.0", "0.2.0"})
    host = FakeHost(installer)
    result = upgrading.upgrade("0.3.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "failed"
    assert host.drained
    assert not any(entry.startswith("restart") for entry in host.log)


def test_installed_version_below_minimum_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("0.3.0")
    host = FakeHost(installer)
    installer.fail_install = set()
    result = upgrading.upgrade(
        None, installer=installer, host=host.steps(), state_dir=tmp_path, minimum="10.0"
    )
    # "latest" installed 9.9.9, which the Bridge does not accept; 0.3.0 neither, so no version
    # passes: the host stays drained.
    assert result.outcome == "failed"
    assert host.drained


def test_already_draining_stays_drained(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0")
    host = FakeHost(installer, draining=True)
    result = upgrading.upgrade("0.3.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.ok
    assert host.drained
    assert "undrain" not in host.log


def test_same_version_does_nothing(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0")
    host = FakeHost(installer)
    result = upgrading.upgrade("0.2.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "unchanged"
    assert installer.installs == []
    assert host.log == []


def test_drain_timeout_undrains_and_installs_nothing(tmp_path: Path) -> None:
    installer = FakeInstaller("0.2.0")
    host = FakeHost(installer)

    def slow() -> None:
        raise UpgradeError("host-a is still draining; unfinished job(s): j1")

    steps = UpgradeHost(
        draining=lambda: False, drain=slow, undrain=host.undrain, check=host.check,
        restart=host.restart,
    )  # fmt: skip
    result = upgrading.upgrade("0.3.0", installer=installer, host=steps, state_dir=tmp_path)
    assert result.outcome == "failed"
    assert installer.installs == []
    assert host.log == ["undrain"]


# ------------------------------------------------------------------------------- uv installer


def _receipt(requirement: dict[str, object]) -> dict[str, object]:
    return {
        "tool": {
            "requirements": [requirement, {"name": "keyring", "specifier": ">=25"}],
            "python": "3.12",
            "entrypoints": [{"name": "torca", "install-path": "/opt/bin/torca", "from": "torca"}],
        }
    }


class Recorder:
    def __init__(self, version: str = "0.2.0") -> None:
        self.calls: list[list[str]] = []
        self.version = version

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, f"torca {self.version}\n", "")


def test_uv_installer_keeps_git_source_extras_and_python() -> None:
    run = Recorder()
    installer = UvInstaller(
        _receipt(
            {
                "name": "torca",
                "extras": ["claude"],
                "git": "https://github.com/example-org/torca?rev=v0.2.0",
            }
        ),
        run=run,
    )
    assert installer.current_version() == "0.2.0"
    installer.install("0.3.0")
    installer.install("0.2.0")  # the rollback: exactly the old source
    head = ["uv", "tool", "install", "--force", "--python", "3.12", "--with", "keyring>=25"]
    assert run.calls[1:] == [
        [*head, "torca[claude] @ git+https://github.com/example-org/torca@v0.3.0"],
        [*head, "torca[claude] @ git+https://github.com/example-org/torca@v0.2.0"],
    ]
    with pytest.raises(UpgradeError, match="--version"):
        installer.install("")


def test_uv_installer_from_index() -> None:
    run = Recorder()
    installer = UvInstaller(_receipt({"name": "torca", "specifier": ">=0.1"}), run=run)
    assert installer.current_version() == "0.2.0"
    installer.install("0.3.0")
    installer.install("")
    installer.install("0.2.0")  # the rollback pins the recorded version
    assert run.calls[1][-1] == "torca==0.3.0"
    assert run.calls[2][-1] == "torca"
    assert "--upgrade" in run.calls[2]
    assert run.calls[3][-1] == "torca==0.2.0"


def test_uv_installer_refuses_folder_install() -> None:
    installer = UvInstaller(
        _receipt({"name": "torca", "directory": "/src/torca", "editable": True}), run=Recorder()
    )
    with pytest.raises(UpgradeError, match="folder"):
        installer.requirement("0.3.0")


def test_restart_commands() -> None:
    assert upgrading.restart_command("systemd", uid=1000) == [
        "systemctl",
        "--user",
        "restart",
        service.UNIT_NAME,
    ]
    assert upgrading.restart_command("launchd", uid=501) == [
        "launchctl",
        "kickstart",
        "-k",
        f"gui/501/{service.LAUNCHD_LABEL}",
    ]


# ----------------------------------------------------------------------------------------- CLI


@pytest.fixture
def machine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    """A Linux host with host.toml, a Bridge that needs 0.2.0, and fake commands."""
    home = tmp_path / "home"
    config = tmp_path / "config"
    for folder in (home, config, tmp_path / "state"):
        folder.mkdir()
    (config / "host.toml").write_text('name = "host-a"\n')
    for name in ("TORCA_CONFIG", "TORCA_BRIDGE", "TORCA_HOST_CONFIG"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(config))
    monkeypatch.setenv("TORCA_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))

    prefect = FakePrefectIO()
    prefect.variables["torca_install"] = {"contract_major": 1, "min_worker_version": "0.2.0"}
    commands: list[list[str]] = []
    installer = FakeInstaller("0.2.0")

    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        commands.append(list(argv))
        return subprocess.CompletedProcess(list(argv), 0, "", "")

    def system() -> service.System:
        return service.System(run=run, home=home, environ={}, platform="linux")

    def check(argv: Sequence[str]) -> str:
        commands.append(list(argv))
        return "host host-a: accepting"

    monkeypatch.setattr(cli, "service_system", system)
    monkeypatch.setattr(cli, "upgrade_installer", lambda: installer)
    monkeypatch.setattr(control, "connect", lambda _url, _key=None: prefect)
    monkeypatch.setattr(service, "torca_executable", lambda: "/opt/bin/torca")
    monkeypatch.setattr(upgrading, "run_check", check)
    unit = home / ".config" / "systemd" / "user" / service.UNIT_NAME
    return {"unit": unit, "commands": commands, "installer": installer, "state": tmp_path / "state"}


def _invoke(*args: str, json_output: bool = False) -> Result:
    root = ["--json"] if json_output else []
    return CliRunner().invoke(app, [*root, "worker", "upgrade", *args])


def _install_unit(machine: dict[str, object]) -> None:
    unit = machine["unit"]
    assert isinstance(unit, Path)
    unit.parent.mkdir(parents=True)
    unit.write_text("[Service]\n")


def test_cli_upgrade_runs_every_step(machine: dict[str, object]) -> None:
    _install_unit(machine)
    result = _invoke("--version", "0.3.0")
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert [line.split(":")[0] for line in lines[:-1]] == [
        "record",
        "drain",
        "install 0.3.0",
        "check 0.3.0",
        "restart",
        "undrain",
    ]
    assert lines[-1] == "torca 0.3.0 is running"
    commands = machine["commands"]
    # The check runs the command just installed, not the `torca` that runs the upgrade.
    assert [FakeInstaller.executable, "worker", "check"] in commands  # type: ignore[operator]
    assert not any(c[0] == "/opt/bin/torca" for c in commands)  # type: ignore[attr-defined]
    assert ["systemctl", "--user", "restart", service.UNIT_NAME] in commands  # type: ignore[operator]
    state = machine["state"]
    assert isinstance(state, Path)
    assert not (state / DRAIN_FILE).exists()


def test_cli_upgrade_reads_the_minimum_with_the_host_token(
    machine: dict[str, object], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_unit(machine)
    token = "torca_h_" + "A" * 43  # a made-up token
    token_file = tmp_path / "host-token"
    token_file.write_text(token + "\n", encoding="utf-8")
    token_file.chmod(0o600)
    (tmp_path / "config" / "host.toml").write_text(
        f'name = "host-a"\n[bridge]\napi_url = "http://127.0.0.1:4220/api"\n'
        f'token = "file:{token_file}"\n'
    )
    prefect = FakePrefectIO()
    prefect.variables["torca_install"] = {"contract_major": 1, "min_worker_version": "0.4.0"}

    def gateway(_url: str, key: str | None = None) -> FakePrefectIO:
        if key != token:  # the gateway answers 401 without the host's token
            raise PrefectError("401 Unauthorized")
        return prefect

    monkeypatch.setattr(control, "connect", gateway)
    result = _invoke("--version", "0.3.0")
    # The minimum was read through the gateway: the refusal names it.
    assert result.exit_code != 0
    assert "needs torca 0.4.0 or newer" in result.output, result.output
    assert token not in result.output


def test_cli_rollback_exits_4_with_json(
    machine: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_unit(machine)
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)

    def check(argv: Sequence[str]) -> str:
        if installer.version == "0.3.0":
            raise UpgradeError("`worker check` exited 4")
        return "ok"

    monkeypatch.setattr(upgrading, "run_check", check)
    result = _invoke("--version", "0.3.0", json_output=True)
    assert result.exit_code == 4, result.output
    view = json.loads(result.stdout[: result.stdout.rindex("}") + 1])
    assert view["outcome"] == "rolled_back"
    assert view["installed"] == "0.2.0"


def test_refuses_below_min_version(machine: dict[str, object]) -> None:
    _install_unit(machine)
    result = _invoke("--version", "0.1.5")
    assert result.exit_code == 5
    assert "0.2.0 or newer" in result.output
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    assert installer.installs == []
    assert machine["commands"] == []


def test_no_service_prints_manual_steps(machine: dict[str, object]) -> None:
    result = _invoke("--version", "0.3.0")
    assert result.exit_code == 5
    assert "torca worker drain --wait" in result.output
    assert "uv tool install --force 'torca==0.3.0'" in result.output
    assert "torca worker drain --undrain" in result.output
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    assert installer.installs == []


def test_credentials_in_step_details_are_removed(
    machine: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_unit(machine)
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    index = "https://deploy:s3cr3t-pw@pypi.example.org/simple"

    def install(spec: str) -> None:
        installer.installs.append(spec)
        if spec == "0.3.0":
            raise UpgradeError(
                f"`uv tool install --force --index {index} torca==0.3.0` failed (exit 1): "
                f"no torca==0.3.0 at {index} or git+https://bot:tok@example.org/example-org/app"
            )
        installer.version = spec

    monkeypatch.setattr(installer, "install", install)
    for json_output in (False, True):
        installer.version = "0.2.0"
        result = _invoke("--version", "0.3.0", json_output=json_output)
        assert result.exit_code == 4, result.output
        assert "s3cr3t-pw" not in result.output
        assert "bot:tok" not in result.output
        assert "https://pypi.example.org/simple" in result.output


def test_failure_detail_strips_url_credentials() -> None:
    argv = ["uv", "tool", "install", "--index", "https://user:pw@example.org/simple", "torca"]
    failed = subprocess.CompletedProcess(argv, 2, "", "error: 401 from https://user:pw@example.org")
    detail = upgrading._failure(argv, failed)
    assert "user:pw" not in detail
    assert "--index https://example.org/simple" in detail
    assert detail.endswith("401 from https://example.org")
