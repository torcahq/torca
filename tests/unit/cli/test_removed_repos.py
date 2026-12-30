"""LEAN-REPOS-STORE-OUT: settings of torca repos and promote are ignored with a warning; a
``repos`` publisher is an error that names the removal."""

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config.load import ConfigError, load_config, load_host_config, removed_settings

OLD = """
[repos]
ssh_host = "bridge"
keep_days = 7

[gateway]
enabled = true

[publishers.gh]
type = "github"
token = "env:TORCA_FAKE_TOKEN"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "gh"
promote = "on_pass"
promote_via = "gh"
"""


def write(folder: Path, name: str, text: str) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def test_a_file_with_the_old_settings_loads_with_warnings(
    config_folder: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = write(config_folder, "torca.toml", OLD)
    config = load_config(path)
    assert config.projects["api"].promote_via == "gh"
    assert {key for _, key, _ in removed_settings(path)} == {"repos", "projects.api.promote"}
    assert "no longer part of torca, ignored" in caplog.text


def test_a_project_file_with_promote_is_named(config_folder: Path) -> None:
    write(config_folder, "torca.toml", OLD.split("[projects.api]")[0])
    folder = config_folder / "projects"
    folder.mkdir()
    write(
        folder,
        "web.toml",
        '[projects.web]\nrepo = "https://example.org/example-org/web.git"\n'
        'publisher = "gh"\npromote = "manual"\n',
    )
    found = removed_settings(config_folder / "torca.toml")
    [(file, _, _)] = [w for w in found if w[1] == "projects.web.promote"]
    assert file == str(folder / "web.toml")
    load_config(config_folder / "torca.toml")


def test_a_host_file_with_repos_loads_with_a_warning(config_folder: Path) -> None:
    host = write(config_folder, "host.toml", '[repos]\nssh_key = "~/k"\n')
    load_host_config(host)
    assert [key for _, key, _ in removed_settings(host, host=True)] == ["repos"]


def test_a_repos_publisher_is_refused_with_the_removal_named(config_folder: Path) -> None:
    path = write(
        config_folder,
        "torca.toml",
        '[publishers.store]\ntype = "repos"\n'
        '[projects.api]\nrepo = "https://example.org/example-org/api.git"\npublisher = "store"\n',
    )
    with pytest.raises(ConfigError) as caught:
        load_config(path)
    [(key, message)] = caught.value.problems
    assert key == "publishers.store"
    assert "was removed" in message
    assert "torca repos is no longer part of torca" in message


def test_validate_shows_the_warnings_and_still_passes(config_folder: Path) -> None:
    write(config_folder, "torca.toml", OLD)
    result = CliRunner().invoke(app, ["config", "validate"])
    assert result.exit_code == 0
    assert "configuration is valid" in result.stdout
    assert "no longer part of torca, ignored" in result.output
    as_json = CliRunner().invoke(app, ["--json", "config", "validate"])
    view = json.loads(as_json.stdout)
    assert view["ok"] is True
    assert {w["key"] for w in view["warnings"]} == {"repos", "projects.api.promote"}


BATCH = """
[publishers.gh]
type = "github"
token = "env:TORCA_FAKE_TOKEN"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "gh"
promote_via = "gh"

[projects.api.gate]
enabled = true
mode = "batch"
"""


def test_gate_mode_batch_loads_with_a_warning_that_it_lands_nothing(
    config_folder: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = write(config_folder, "torca.toml", BATCH)
    config = load_config(path)
    assert config.projects["api"].gate.mode == "batch"  # kept, not dropped
    [(_, key, message)] = removed_settings(path)
    assert key == "projects.api.gate.mode"
    assert "lands nothing" in message
    assert "projects.api.gate.mode" in caplog.text


def test_validate_warns_about_gate_mode_batch(config_folder: Path) -> None:
    write(config_folder, "torca.toml", BATCH)
    result = CliRunner().invoke(app, ["--json", "config", "validate"])
    assert result.exit_code == 0, result.output
    keys = [w["key"] for w in json.loads(result.stdout)["warnings"]]
    assert keys == ["projects.api.gate.mode"]


def test_the_path_of_an_old_repos_table_is_kept_for_backup(config_folder: Path) -> None:
    path = write(config_folder, "torca.toml", '[repos]\npath = "/srv/code"\n')
    assert load_config(path).legacy_repos_path == "/srv/code"
    assert load_config(write(config_folder, "other.toml", "")).legacy_repos_path is None
