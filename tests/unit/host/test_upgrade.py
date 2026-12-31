"""``torca worker upgrade``: drain, install, check, roll back (M2-E6-S4)."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Sequence
from pathlib import Path

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca.cli import worker as cli
from torca.cli.main import app
from torca.control import worker as control
from torca.host import service
from torca.host import upgrade as upgrading
from torca.host.upgrade import Step, UpgradeError, UpgradeHost, UvInstaller
from torca.host.watchkeeper import DRAIN_FILE
from torca.prefect_io import PrefectError


class FakeInstaller:
    """Installs versions by name; the ones in ``broken`` fail their check."""

    executable = "/tools/torca/bin/torca"

    def __init__(self, version: str = "1.11.0", *, fail_install: set[str] | None = None) -> None:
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
    installer = FakeInstaller("1.11.0")
    host = FakeHost(installer)
    seen: list[Step] = []
    result = upgrading.upgrade(
        "1.12.0",
        installer=installer,
        host=host.steps(),
        state_dir=tmp_path,
        minimum="1.11.0",
        on_step=seen.append,
    )
    assert result.ok
    assert result.outcome == "upgraded"
    assert (result.previous, result.installed) == ("1.11.0", "1.12.0")
    assert installer.installs == ["1.12.0"]
    assert host.log == ["drain", "check 1.12.0", "restart 1.12.0", "undrain"]
    assert not host.drained
    assert [s.name for s in seen] == [
        "record",
        "drain",
        "install 1.12.0",
        "check 1.12.0",
        "restart",
        "undrain",
    ]
    assert all(s.ok for s in seen)
    versions = _versions(tmp_path)
    assert versions["previous"] == "1.11.0"
    assert versions["outcome"] == "upgraded"


def test_upgrade_to_bad_build_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0")
    host = FakeHost(installer, broken={"1.12.0"})
    result = upgrading.upgrade("1.12.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert not result.ok
    assert result.outcome == "rolled_back"
    assert installer.installs == ["1.12.0", "1.11.0"]  # the previous version installed again
    assert installer.version == "1.11.0"
    assert host.log == ["drain", "check 1.12.0", "check 1.11.0", "restart 1.11.0", "undrain"]
    assert not host.drained  # the worker accepts jobs again
    failed = [s for s in result.steps if not s.ok]
    assert [s.name for s in failed] == ["check 1.12.0"]
    assert "not logged in" in failed[0].detail
    assert _versions(tmp_path)["outcome"] == "rolled_back"


def test_failed_install_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0", fail_install={"1.12.0"})
    host = FakeHost(installer)
    result = upgrading.upgrade("1.12.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "rolled_back"
    assert installer.installs == ["1.12.0", "1.11.0"]
    assert not host.drained


def test_failed_rollback_stays_drained(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0", fail_install={"1.12.0", "1.11.0"})
    host = FakeHost(installer)
    result = upgrading.upgrade("1.12.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "failed"
    assert host.drained
    assert not any(entry.startswith("restart") for entry in host.log)


def test_installed_version_below_minimum_rolls_back(tmp_path: Path) -> None:
    installer = FakeInstaller("1.12.0")
    host = FakeHost(installer)
    installer.fail_install = set()
    result = upgrading.upgrade(
        None, installer=installer, host=host.steps(), state_dir=tmp_path, minimum="10.0"
    )
    # "latest" installed 9.9.9, which the Bridge does not accept; 1.12.0 neither, so no version
    # passes: the host stays drained.
    assert result.outcome == "failed"
    assert host.drained


def test_already_draining_stays_drained(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0")
    host = FakeHost(installer, draining=True)
    result = upgrading.upgrade("1.12.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.ok
    assert host.drained
    assert "undrain" not in host.log


def test_same_version_does_nothing(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0")
    host = FakeHost(installer)
    result = upgrading.upgrade("1.11.0", installer=installer, host=host.steps(), state_dir=tmp_path)
    assert result.outcome == "unchanged"
    assert installer.installs == []
    assert host.log == []


def test_drain_timeout_undrains_and_installs_nothing(tmp_path: Path) -> None:
    installer = FakeInstaller("1.11.0")
    host = FakeHost(installer)

    def slow() -> None:
        raise UpgradeError("host-a is still draining; unfinished job(s): j1")

    steps = UpgradeHost(
        draining=lambda: False, drain=slow, undrain=host.undrain, check=host.check,
        restart=host.restart,
    )  # fmt: skip
    result = upgrading.upgrade("1.12.0", installer=installer, host=steps, state_dir=tmp_path)
    assert result.outcome == "failed"
    assert installer.installs == []
    assert host.log == ["undrain"]


# ------------------------------------------------------------------------------- uv installer


def _receipt(requirement: dict[str, object]) -> dict[str, object]:
    return {
        "tool": {
            "requirements": [requirement, {"name": "keyring", "specifier": ">=25"}],
            "python": "3.12",
            "entrypoints": [
                {"name": "torca", "install-path": "/opt/bin/torca", "from": "torca-cli"}
            ],
        }
    }


class Recorder:
    def __init__(self, version: str = "1.11.0") -> None:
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
                "name": "torca-cli",
                "extras": ["claude"],
                "git": "https://github.com/example-org/torca?rev=v1.11.0",
            }
        ),
        run=run,
    )
    assert installer.current_version() == "1.11.0"
    installer.install("1.12.0")
    installer.install("1.11.0")  # the rollback: exactly the old source
    head = ["uv", "tool", "install", "--force", "--python", "3.12", "--with", "keyring>=25"]
    assert run.calls[1:] == [
        [*head, "torca-cli[claude] @ git+https://github.com/example-org/torca@v1.12.0"],
        [*head, "torca-cli[claude] @ git+https://github.com/example-org/torca@v1.11.0"],
    ]
    with pytest.raises(UpgradeError, match="--version"):
        installer.install("")


def test_uv_installer_from_index() -> None:
    run = Recorder()
    installer = UvInstaller(_receipt({"name": "torca-cli", "specifier": ">=0.1"}), run=run)
    assert installer.current_version() == "1.11.0"
    installer.install("1.12.0")
    installer.install("")
    installer.install("1.11.0")  # the rollback pins the recorded version
    assert run.calls[1][-1] == "torca-cli==1.12.0"
    assert run.calls[2][-1] == "torca-cli"
    assert "--upgrade" in run.calls[2]
    assert run.calls[3][-1] == "torca-cli==1.11.0"


def test_uv_installer_refuses_folder_install() -> None:
    installer = UvInstaller(
        _receipt({"name": "torca-cli", "directory": "/src/torca", "editable": True}), run=Recorder()
    )
    with pytest.raises(UpgradeError, match="folder"):
        installer.requirement("1.12.0")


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
    """A Linux host with host.toml, a Bridge that needs 1.11.0, and fake commands."""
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
    prefect.variables["torca_install"] = {"contract_major": 1, "min_worker_version": "1.11.0"}
    commands: list[list[str]] = []
    installer = FakeInstaller("1.11.0")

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
    result = _invoke("--version", "1.12.0")
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert [line.split(":")[0] for line in lines[:-1]] == [
        "record",
        "drain",
        "install 1.12.0",
        "check 1.12.0",
        "restart",
        "undrain",
    ]
    assert lines[-1] == "torca 1.12.0 is running"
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
    prefect.variables["torca_install"] = {"contract_major": 1, "min_worker_version": "1.13.0"}

    def gateway(_url: str, key: str | None = None) -> FakePrefectIO:
        if key != token:  # the gateway answers 401 without the host's token
            raise PrefectError("401 Unauthorized")
        return prefect

    monkeypatch.setattr(control, "connect", gateway)
    result = _invoke("--version", "1.12.0")
    # The minimum was read through the gateway: the refusal names it.
    assert result.exit_code != 0
    assert "needs torca 1.13.0 or newer" in result.output, result.output
    assert token not in result.output


def test_cli_rollback_exits_4_with_json(
    machine: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_unit(machine)
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)

    def check(argv: Sequence[str]) -> str:
        if installer.version == "1.12.0":
            raise UpgradeError("`worker check` exited 4")
        return "ok"

    monkeypatch.setattr(upgrading, "run_check", check)
    result = _invoke("--version", "1.12.0", json_output=True)
    assert result.exit_code == 4, result.output
    view = json.loads(result.stdout[: result.stdout.rindex("}") + 1])
    assert view["outcome"] == "rolled_back"
    assert view["installed"] == "1.11.0"


def test_refuses_below_min_version(machine: dict[str, object]) -> None:
    _install_unit(machine)
    result = _invoke("--version", "1.10.5")
    assert result.exit_code == 5
    assert "1.11.0 or newer" in result.output
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    assert installer.installs == []
    assert machine["commands"] == []


def test_no_service_prints_manual_steps(machine: dict[str, object]) -> None:
    result = _invoke("--version", "1.12.0")
    assert result.exit_code == 5
    assert "torca worker drain --wait" in result.output
    assert "uv tool install --force 'torca-cli==1.12.0'" in result.output
    assert "torca worker drain --undrain" in result.output
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    assert installer.installs == []


def test_no_service_and_a_version_before_1_10_names_the_old_package(
    machine: dict[str, object],
) -> None:
    result = _invoke("--version", "1.9.0")
    assert result.exit_code == 5
    assert "torca @ git+https://github.com/torcahq/torca@v1.9.0" in " ".join(result.output.split())
    assert "torca-cli==1.9.0" not in result.output


def test_credentials_in_step_details_are_removed(
    machine: dict[str, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_unit(machine)
    installer = machine["installer"]
    assert isinstance(installer, FakeInstaller)
    index = "https://deploy:s3cr3t-pw@pypi.example.org/simple"

    def install(spec: str) -> None:
        installer.installs.append(spec)
        if spec == "1.12.0":
            raise UpgradeError(
                f"`uv tool install --force --index {index} torca==1.12.0` failed (exit 1): "
                f"no torca==1.12.0 at {index} or git+https://bot:tok@example.org/example-org/app"
            )
        installer.version = spec

    monkeypatch.setattr(installer, "install", install)
    for json_output in (False, True):
        installer.version = "1.11.0"
        result = _invoke("--version", "1.12.0", json_output=json_output)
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


# ----------------------------------------------------------------- the package is torca-cli


def _tool_dir(tmp_path: Path, name: str, requirement: dict[str, object]) -> Path:
    folder = tmp_path / "tools" / name
    folder.mkdir(parents=True)
    receipt = {
        "tool": {
            "requirements": [requirement, {"name": "torca-runner-codex"}],
            "python": "3.12",
            "entrypoints": [{"name": "torca", "install-path": "/opt/bin/torca"}],
        }
    }
    import tomli_w

    (folder / "uv-receipt.toml").write_text(tomli_w.dumps(receipt), encoding="utf-8")
    return tmp_path / "tools"


def _uv_dir(tools: Path) -> object:
    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(list(argv), 0, f"{tools}\n", "")

    return run


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ({}, "torca-cli[claude]==1.12.0"),
        ({"index": "https://example.org/simple"}, "torca-cli[claude]==1.12.0"),
        (
            {"git": "https://github.com/example-org/torca?rev=v1.11.0"},
            "torca-cli[claude] @ git+https://github.com/example-org/torca@v1.12.0",
        ),
        (
            {"url": "https://example.org/torca_cli-1.11.0-py3-none-any.whl"},
            "torca-cli[claude]==1.12.0",
        ),
        ({"path": "/wheels/torca_cli-1.11.0-py3-none-any.whl"}, "torca-cli[claude]==1.12.0"),
    ],
)
def test_installer_reads_the_torca_cli_receipt(
    tmp_path: Path, source: dict[str, object], expected: str
) -> None:
    tools = _tool_dir(tmp_path, "torca-cli", {"name": "torca-cli", "extras": ["claude"], **source})
    installer = UvInstaller.from_uv(run=_uv_dir(tools))  # type: ignore[arg-type]
    assert installer.requirement("1.12.0") == expected
    assert installer.executable == "/opt/bin/torca"


def test_installer_installs_torca_cli_with_the_same_options() -> None:
    run = Recorder("1.11.0")
    installer = UvInstaller(
        _receipt(
            {"name": "torca-cli", "extras": ["claude", "mcp"], "index": "https://x.example/s"}
        ),
        run=run,
    )
    installer.current_version()
    installer.install("1.12.0")
    assert run.calls[1] == [
        *["uv", "tool", "install", "--force", "--python", "3.12", "--with", "keyring>=25"],
        *["--index", "https://x.example/s", "torca-cli[claude,mcp]==1.12.0"],
    ]


def test_an_old_torca_tool_alone_names_the_commands(tmp_path: Path) -> None:
    tools = _tool_dir(
        tmp_path, "torca", {"name": "torca", "extras": ["claude", "mcp"], "specifier": "==1.9.0"}
    )
    with pytest.raises(UpgradeError) as err:
        UvInstaller.from_uv(run=_uv_dir(tools))  # type: ignore[arg-type]
    message = str(err.value)
    install = (
        "uv tool install --force --python 3.12 --with 'torca-runner-codex @ "
        "git+https://github.com/torcahq/torca@<ref>#subdirectory=plugins/torca-runner-codex' "
        "'torca-cli[claude,mcp] @ git+https://github.com/torcahq/torca@<ref>'"
    )
    assert message.count(install) == 2
    assert "uv tool uninstall torca\n" in message
    assert message.index(install) < message.index("uv tool uninstall torca")
    assert "docs/upgrade.md" in message


def test_with_packages_keep_their_source() -> None:
    repo = "https://github.com/example-org/torca"
    plugin = "torca-runner-codex"
    receipt = _receipt({"name": "torca-cli", "git": f"{repo}?rev=v1.11.0"})
    receipt["tool"]["requirements"] += [  # type: ignore[index]
        {"name": plugin, "git": f"{repo}?subdirectory=plugins%2F{plugin}&rev=v1.11.0"},
        {"name": "other", "git": "https://example.org/other?rev=abc"},
        {"name": "wheel", "url": "https://example.org/wheel-1-py3-none-any.whl"},
    ]
    run = Recorder("1.11.0")
    installer = UvInstaller(receipt, run=run)
    installer.current_version()
    installer.install("1.12.0")
    installer.install("1.11.0")  # the rollback: the old sources
    for call, ref in zip(run.calls[1:], ("v1.12.0", "v1.11.0"), strict=True):
        assert [call[i + 1] for i, word in enumerate(call) if word == "--with"] == [
            "keyring>=25",
            f"{plugin} @ git+{repo}@{ref}#subdirectory=plugins/{plugin}",
            "other @ git+https://example.org/other@abc",
            "wheel @ https://example.org/wheel-1-py3-none-any.whl",
        ]


def test_an_old_torca_tool_from_git_keeps_a_ref_placeholder(tmp_path: Path) -> None:
    tools = _tool_dir(
        tmp_path,
        "torca",
        {"name": "torca", "git": "https://github.com/example-org/torca?rev=v1.9.0"},
    )
    with pytest.raises(
        UpgradeError, match=r"torca-cli @ git\+https://github.com/example-org/torca@<ref>"
    ):
        UvInstaller.from_uv(run=_uv_dir(tools))  # type: ignore[arg-type]


def test_no_tool_at_all_is_not_installed_with_uv(tmp_path: Path) -> None:
    (tmp_path / "tools").mkdir()
    with pytest.raises(UpgradeError, match="not installed with `uv tool install`"):
        UvInstaller.from_uv(run=_uv_dir(tmp_path / "tools"))  # type: ignore[arg-type]


@pytest.mark.parametrize("version", ["1.9.0", "1.9.9", "0.3.0", "1.0.0"])
def test_a_version_before_1_10_is_refused_with_the_commands(version: str) -> None:
    installer = UvInstaller(_receipt({"name": "torca-cli"}), run=Recorder("1.11.0"))
    with pytest.raises(UpgradeError) as err:
        installer.requirement(version)
    source = f"'torca @ git+https://github.com/torcahq/torca@v{version}'"
    assert str(err.value).count(f"uv tool install --force {source}") == 2
    assert "torca==" not in str(err.value)
    assert "uv tool uninstall torca-cli" in str(err.value)
    installer.requirement("1.10.0")
    installer.requirement("1.10.0rc1")


def test_the_cli_refuses_a_version_before_1_10_before_it_drains(
    machine: dict[str, object],
) -> None:
    _install_unit(machine)
    result = _invoke("--version", "1.9.0")
    assert result.exit_code == 5, result.output
    assert "uv tool uninstall torca-cli" in result.output
    assert machine["commands"] == []
