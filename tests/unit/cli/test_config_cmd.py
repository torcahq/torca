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


OLD_SETTINGS = (
    "[merger]\nbatch_size = 3\n"
    "[projects.api.merger]\nmethod = 'squash'\npublisher = 'github'\n"
    '[runners.merge]\ntype = "merge"\n'
)


def test_a_file_with_the_old_merger_settings_is_valid_with_a_warning_for_each(good: Path) -> None:
    good.write_text(GOOD + OLD_SETTINGS)
    result = run("config", "validate")
    assert result.exit_code == 0, result.output
    assert "configuration is valid" in result.stdout
    assert "no longer part of torca" in result.stdout
    assert "merger" in result.stdout
    assert "projects.api.merger" in result.stdout
    view = json.loads(run("--json", "config", "validate").stdout)
    assert view["ok"] is True
    assert sorted(w["key"] for w in view["warnings"]) == ["merger", "projects.api.merger"]
    assert all("ignored" in w["message"] for w in view["warnings"])


def test_a_clean_file_has_no_warning(good: Path) -> None:
    view = json.loads(run("--json", "config", "validate").stdout)
    assert (view["ok"], view["warnings"]) == (True, [])


def test_the_old_merger_settings_are_ignored_and_logged(
    good: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from torca.config.load import load_config

    good.write_text(GOOD + OLD_SETTINGS)
    config = load_config(good)
    assert "merger" not in config.model_dump()
    assert "merge" in config.runners  # the runner of the batch train and the rebuild stays
    assert "[projects.api.merger] is no longer part of torca" in caplog.text


def test_show_has_no_merger(good: Path) -> None:
    good.write_text(GOOD + OLD_SETTINGS)
    for more in ([], ["--resolved"]):
        assert "merger" not in run("config", "show", *more).stdout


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
