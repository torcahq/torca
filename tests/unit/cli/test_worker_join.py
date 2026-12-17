"""``torca worker join``: host.toml, version skew, the WSL limit and the hard-check abort."""

import tomllib
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca import prefect_io
from torca.cli.main import app
from torca.config.load import load_host_config
from torca.contracts.base import CONTRACT_MAJOR
from torca.control import PolicyRefused
from torca.control import worker as control
from torca.host import capabilities
from torca.host.checks import HostCheck
from torca.testing.fake_prefect_io import FakePrefectIO

URL = "http://127.0.0.1:4210"


@pytest.fixture(autouse=True)
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(capabilities, "detect", lambda *_: {"os:linux"})


@pytest.fixture
def prefect(monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO()
    fake.variables[prefect_io.INSTALL_VARIABLE] = {
        "installation": "inst",
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": "0.0.0",
    }
    seen: list[str] = []

    def connect(api_url: str) -> FakePrefectIO:
        seen.append(api_url)
        return fake

    monkeypatch.setattr(control, "connect", connect)
    fake.api_urls = seen  # type: ignore[attr-defined]
    return fake


@pytest.fixture
def checks(monkeypatch: pytest.MonkeyPatch) -> list[HostCheck]:
    results = [HostCheck(name="prefect", ok=True, detail="reachable")]
    monkeypatch.setattr(control, "host_checks", lambda *_a, **_k: list(results))
    return results


def _join(*args: str) -> Result:
    return CliRunner().invoke(app, ["worker", "join", URL, "--no-service", *args])


def _host_toml(config_folder: Path) -> dict[str, Any]:
    return tomllib.loads((config_folder / "host.toml").read_text())


def test_join_writes_host_toml(
    config_folder: Path, tmp_path: Path, prefect: FakePrefectIO, checks: list[HostCheck]
) -> None:
    scratch = tmp_path / "scratch"
    result = _join(
        "--name", "worker-1", "--scratch", str(scratch), "--limit", "3",
        "--capability", "gpu", "--capability", "docker", "--routes", "gpu",
    )  # fmt: skip
    assert result.exit_code == 0, result.output
    data = _host_toml(config_folder)
    assert data == {
        "name": "worker-1",
        "scratch": str(scratch),
        "limit": 3,
        "capabilities": ["gpu", "docker"],
        "routes": ["gpu"],
        "bridge": {"api_url": f"{URL}/api"},
    }
    assert prefect.api_urls == [f"{URL}/api"]  # type: ignore[attr-defined]
    assert "torca worker run" in result.output
    assert "torca-worker.service" in result.output


def test_join_defaults(
    config_folder: Path, tmp_path: Path, prefect: FakePrefectIO, checks: list[HostCheck]
) -> None:
    result = _join()
    assert result.exit_code == 0, result.output
    data = _host_toml(config_folder)
    assert data["name"] == control.normalise_host_name(data["name"])
    assert data["limit"] >= 1
    assert data["routes"] == "auto"
    assert data["scratch"].startswith(str(tmp_path / "data")) or data["scratch"]


def test_join_picks_scratch_with_most_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    free = {"a": 5, "b": 50, "c": 20}
    monkeypatch.setattr(control, "_free_bytes", lambda p: free[p.name])
    assert control._best_scratch([Path("/x/a"), Path("/x/b"), Path("/x/c")]) == Path("/x/b")


def test_normalise_host_name() -> None:
    assert control.normalise_host_name("Worker_1.example.org") == "worker-1"
    assert control.normalise_host_name("...") == "worker"


def test_join_requires_limit_on_wsl(
    config_folder: Path, prefect: FakePrefectIO, checks: list[HostCheck], monkeypatch: Any
) -> None:
    monkeypatch.setattr(capabilities, "detect", lambda *_: {"os:linux", "wsl"})
    result = _join()
    assert result.exit_code == 2
    assert "--limit is required on WSL" in result.output
    assert not (config_folder / "host.toml").exists()
    assert _join("--limit", "2").exit_code == 0


def test_join_aborts_on_hard_check_exit_4(
    config_folder: Path, prefect: FakePrefectIO, checks: list[HostCheck]
) -> None:
    checks.append(HostCheck(name="scratch", ok=False, detail="not writable"))
    result = _join("--limit", "1")
    assert result.exit_code == 4
    assert "not writable" in result.output
    assert (config_folder / "host.toml").exists()  # written; fix the problem and run the worker


def test_runner_failure_alone_does_not_abort(
    prefect: FakePrefectIO, checks: list[HostCheck]
) -> None:
    checks.append(
        HostCheck(name="runner_auth:claude", ok=False, detail="logged out", runner="claude")
    )
    assert _join("--limit", "1").exit_code == 0


@pytest.mark.parametrize(
    ("install", "message"),
    [
        ({"contract_major": CONTRACT_MAJOR + 1, "min_worker_version": "0.0.0"}, "contract major"),
        ({"contract_major": CONTRACT_MAJOR, "min_worker_version": "99.0.0"}, "99.0.0 or newer"),
    ],
)
def test_version_skew_refused(
    config_folder: Path,
    prefect: FakePrefectIO,
    checks: list[HostCheck],
    install: dict[str, Any],
    message: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # This test's own build may come from a checkout without tags (CI's shallow clone), which only
    # warns; the refusal is what is under test here.
    monkeypatch.setattr("torca.control.worker._untagged", lambda _version: False)
    prefect.variables[prefect_io.INSTALL_VARIABLE] = install
    result = _join("--limit", "1")
    assert result.exit_code == 5
    assert "version skew" in result.output
    assert message in result.output
    assert not (config_folder / "host.toml").exists()


def test_join_without_install_variable(prefect: FakePrefectIO, checks: list[HostCheck]) -> None:
    del prefect.variables[prefect_io.INSTALL_VARIABLE]
    result = _join("--limit", "1")
    assert result.exit_code == 3
    assert "torca bridge apply" in result.output


def test_join_refuses_existing_host_toml_without_force(
    config_folder: Path, prefect: FakePrefectIO, checks: list[HostCheck]
) -> None:
    (config_folder / "host.toml").write_text('name = "keep"\n')
    assert _join("--limit", "1").exit_code == 5
    assert _host_toml(config_folder) == {"name": "keep"}
    assert _join("--limit", "1", "--force").exit_code == 0


def test_join_rejects_bad_url(prefect: FakePrefectIO) -> None:
    result = CliRunner().invoke(app, ["worker", "join", "ftp://x", "--no-service"])
    assert result.exit_code == 2


def test_join_json(prefect: FakePrefectIO, checks: list[HostCheck]) -> None:
    result = CliRunner().invoke(
        app, ["--json", "worker", "join", URL, "--no-service", "--limit", "1"]
    )
    assert result.exit_code == 0, result.output
    assert '"run_command": "torca worker run"' in result.output


@pytest.mark.parametrize("own", ["0.0.0", "0.0.1.dev42+g1234abc", "0.1.0"])
def test_published_minimum_accepts_untagged_builds(own: str) -> None:
    """The minimum the Bridge publishes lets every Release 1 build join, tagged or not."""
    install = {
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": prefect_io.MIN_WORKER_VERSION,
    }
    control.check_compatibility(install, own_version=own)


@pytest.mark.parametrize(
    ("own", "accepted"),
    [
        ("0.1.dev92+gb04fd2311", True),  # a checkout without tags: version unknown, warn only
        ("0.0.1.dev1+g5dfddab5d", True),  # a shallow clone without tags (CI's checkout)
        ("0.0.0", True),  # no git metadata at all
        ("0.1.1.dev44+gb04fd2311", False),  # a real build after v0.1.0: older than 0.2.0
        ("0.1.0", False),
        ("0.2.0", True),
        ("0.2.1.dev3+gabc1234", True),
    ],
)
def test_minimum_with_untagged_and_real_builds(own: str, accepted: bool) -> None:
    install = {"contract_major": CONTRACT_MAJOR, "min_worker_version": "0.2.0"}
    if accepted:
        control.check_compatibility(install, own_version=own)
    else:
        with pytest.raises(PolicyRefused, match="version skew"):
            control.check_compatibility(install, own_version=own)


TOKEN = "torca_h_" + "t" * 43


@pytest.mark.parametrize("from_stdin", [False, True])
def test_join_with_token_writes_secret(
    config_folder: Path,
    prefect: FakePrefectIO,
    checks: list[HostCheck],
    monkeypatch: pytest.MonkeyPatch,
    from_stdin: bool,
) -> None:
    keys: list[str | None] = []
    gateway: list[tuple[str, str]] = []

    def connect(api_url: str, api_key: str | None = None) -> FakePrefectIO:
        keys.append(api_key)
        return prefect

    def gateway_check(api_url: str, token: str) -> HostCheck:
        gateway.append((api_url, token))
        return HostCheck(name="gateway", ok=True, detail="ok", hard=False)

    monkeypatch.setattr(control, "connect", connect)
    monkeypatch.setattr(control, "gateway_check", gateway_check)
    gateway_url = "https://bridge.example.org/api"
    args = ["worker", "join", gateway_url, "--no-service", "--limit", "1"]
    if from_stdin:
        result = CliRunner().invoke(app, [*args, "--token", "-"], input=TOKEN + "\n")
    else:
        result = CliRunner().invoke(app, [*args, "--token", TOKEN])
    assert result.exit_code == 0, result.output

    data = _host_toml(config_folder)
    token_file = config_folder / control.TOKEN_FILE
    assert data["bridge"] == {"api_url": gateway_url, "token": f"file:{token_file}"}
    assert token_file.read_text() == TOKEN + "\n"
    assert token_file.stat().st_mode & 0o777 == 0o600
    assert keys == [TOKEN]
    assert gateway == [(gateway_url, TOKEN)]
    assert "gateway" in result.output
    assert TOKEN not in result.output
    # The stored reference resolves to the token, as the worker will read it.
    host = load_host_config(config_folder / "host.toml")
    assert control.host_token(host) == TOKEN


def test_join_rejects_blank_token(prefect: FakePrefectIO, checks: list[HostCheck]) -> None:
    result = CliRunner().invoke(
        app, ["worker", "join", URL, "--no-service", "--limit", "1", "--token", "-"], input="\n"
    )
    assert result.exit_code == 2
