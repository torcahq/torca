import json
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app

GOOD = """
[defaults]
model = "opus"

[publishers.github]
type = "github"
token = "env:TORCA_FAKE_TOKEN"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
max_turns = 5
"""


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


@pytest.fixture
def good(config_folder: Path) -> Path:
    path = config_folder / "torca.toml"
    path.write_text(GOOD)
    return path


@pytest.mark.parametrize("command", [["config", "validate"], ["config", "show", "--resolved"]])
def test_json_flag_outputs_valid_json(good: Path, command: list[str]) -> None:
    result = run("--json", *command)
    assert result.exit_code == 0
    assert isinstance(json.loads(result.stdout), dict)


def test_config_validate_ok_and_broken_exit_4(good: Path, tmp_path: Path) -> None:
    result = run("config", "validate")
    assert result.exit_code == 0
    assert "configuration is valid" in result.stdout

    good.write_text(GOOD + 'colour = "blue"\n')
    host = tmp_path / "host.toml"
    host.write_text("limit = 0\n")
    result = run("--host-config", str(host), "config", "validate")
    assert result.exit_code == 4
    # Both files are reported in one table.
    header, *rows = result.stdout.splitlines()
    assert header.split() == ["FILE", "KEY", "PROBLEM"]
    assert any("projects.api.colour" in row and "unknown key" in row for row in rows)
    assert any(str(host) in row and "limit" in row for row in rows)


def test_validate_broken_json(config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text("not toml")
    result = run("--json", "config", "validate")
    assert result.exit_code == 4
    view = json.loads(result.stdout)
    assert view["ok"] is False
    assert view["failures"][0]["key"] == ""


def test_validate_missing_named_file(tmp_path: Path) -> None:
    result = run("--config", str(tmp_path / "absent.toml"), "config", "validate")
    assert result.exit_code == 4
    assert "cannot read" in result.stdout


def test_quiet_success_prints_nothing(good: Path) -> None:
    result = run("-q", "config", "validate")
    assert (result.exit_code, result.stdout) == (0, "")


def test_show_resolved_fills_inherited_values(good: Path) -> None:
    project = json.loads(run("--json", "config", "show").stdout)["config"]["projects"]["api"]
    assert project["model"] is None

    result = run("--json", "config", "show", "--resolved", "--project", "api")
    assert result.exit_code == 0
    view = json.loads(result.stdout)
    assert view["name"] == "api"
    assert view["project"]["model"] == "opus"
    assert view["project"]["max_turns"] == 5
    assert view["project"]["runner"] == "claude"
    assert view["project"]["route"] == "default"
    assert view["project"]["repo_settings"] == "ignore"


def test_show_has_the_merger_only_when_the_file_does(good: Path) -> None:
    for more in ([], ["--resolved"]):
        assert "merger" not in run("config", "show", *more).stdout

    good.write_text(GOOD + "[merger]\nbatch_size = 3\n[projects.api.merger]\nmethod = 'squash'\n")
    shown = json.loads(run("--json", "config", "show").stdout)["config"]["projects"]["api"]
    assert (shown["merger"]["batch_size"], shown["merger"]["method"]) == (None, "squash")
    view = json.loads(run("--json", "config", "show", "--resolved", "--project", "api").stdout)
    merger = view["project"]["merger"]
    assert (merger["batch_size"], merger["method"], merger["enabled"]) == (3, "squash", False)
    # Resolved, publisher is the one the merger uses: here the project's own.
    assert merger["publisher"] == "github"


def test_show_has_the_merger_publisher(good: Path) -> None:
    good.write_text(
        GOOD + '[publishers.app]\ntype = "github"\n[projects.api.merger]\npublisher = "app"\n'
    )
    shown = json.loads(run("--json", "config", "show").stdout)["config"]["projects"]["api"]
    assert shown["merger"]["publisher"] == "app"
    assert shown["publisher"] == "github"
    view = json.loads(run("--json", "config", "show", "--resolved", "--project", "api").stdout)
    assert view["project"]["merger"]["publisher"] == "app"


def test_show_text_is_toml(good: Path) -> None:
    result = run("config", "show", "--resolved")
    assert result.exit_code == 0
    assert "[config.projects.api]" in result.stdout
    assert 'token = "env:TORCA_FAKE_TOKEN"' in result.stdout


def test_show_redacts_token_shapes(good: Path) -> None:
    token = "ghp_" + "FAKE" * 9
    good.write_text(GOOD + f'after_job = ["login {token}"]\n')
    for arguments in (["config", "show"], ["--json", "config", "show", "--project", "api"]):
        result = run(*arguments)
        assert result.exit_code == 0
        assert token not in result.output
        assert "[REDACTED]" in result.stdout


def test_show_unknown_project_exit_6(good: Path) -> None:
    result = run("config", "show", "--project", "web")
    assert result.exit_code == 6
    assert 'no project "web"' in result.stderr


def test_show_broken_config_exit_2(config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text("colour = 1")
    result = run("config", "show")
    assert result.exit_code == 2
    assert "colour: unknown key" in result.stderr
