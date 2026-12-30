"""``[repos.<name>]`` and the old ``[projects.<name>]`` (LEAN-REPOS-CONFIG)."""

import json
import logging
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config import migrate as migration
from torca.config.load import ConfigError, load_config

PUBLISHER = '\n[publishers.github]\ntype = "github"\n'


def profile(table: str, name: str, extra: str = "") -> str:
    return (
        f'\n[{table}.{name}]\nrepo = "https://example.org/example-org/{name}.git"\n'
        f'publisher = "github"\n{extra}'
    )


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_a_file_with_repos_tables(tmp_path: Path) -> None:
    main = write(tmp_path / "torca.toml", PUBLISHER + profile("repos", "api"))
    config = load_config(main)
    assert config.projects["api"].repo == "https://example.org/example-org/api.git"
    assert config.profile_section("api") == "repos"


def test_a_file_with_projects_tables_warns_once_per_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    main = write(tmp_path / "torca.toml", PUBLISHER + profile("projects", "api"))
    write(tmp_path / "projects" / "web.toml", profile("projects", "web"))
    with caplog.at_level(logging.WARNING):
        config = load_config(main)
    assert sorted(config.projects) == ["api", "web"]
    warned = [r.getMessage() for r in caplog.records if "old name of [repos" in r.getMessage()]
    assert len(warned) == 2


def test_two_names_in_the_two_tables_and_the_folder(tmp_path: Path) -> None:
    main = write(tmp_path / "torca.toml", PUBLISHER + profile("repos", "api"))
    write(tmp_path / "projects" / "a.toml", profile("projects", "web"))
    write(tmp_path / "projects" / "b.toml", profile("repos", "docs"))
    assert sorted(load_config(main).projects) == ["api", "docs", "web"]


def test_the_same_name_in_both_tables_is_an_error(tmp_path: Path) -> None:
    main = write(
        tmp_path / "torca.toml", PUBLISHER + profile("repos", "api") + profile("projects", "api")
    )
    with pytest.raises(ConfigError) as caught:
        load_config(main)
    [(path, message)] = caught.value.problems
    assert path == "repos.api"
    assert "[projects.api] and [repos.api]" in message


def test_the_same_name_in_a_folder_file_and_the_main_file_is_an_error(tmp_path: Path) -> None:
    main = write(tmp_path / "torca.toml", PUBLISHER + profile("projects", "api"))
    write(tmp_path / "projects" / "a.toml", profile("repos", "api"))
    with pytest.raises(ConfigError):
        load_config(main)


def test_a_problem_names_the_table_it_was_written_in(tmp_path: Path) -> None:
    main = write(tmp_path / "torca.toml", PUBLISHER + profile("repos", "api", "colour = 1\n"))
    with pytest.raises(ConfigError) as caught:
        load_config(main)
    assert caught.value.problems == [("repos.api.colour", "unknown key")]


def test_the_old_removed_repos_table_is_still_ignored(tmp_path: Path) -> None:
    main = write(
        tmp_path / "torca.toml",
        PUBLISHER + '\n[repos]\npath = "/srv/old"\n' + profile("repos", "api"),
    )
    config = load_config(main)
    assert config.legacy_repos_path == "/srv/old"
    assert list(config.projects) == ["api"]


def test_validate_warns_about_the_projects_table_and_unused_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    main = write(
        tmp_path / "torca.toml",
        PUBLISHER
        + profile("projects", "api", "weight = 3\nmax_running = 2\n[projects.api.budget]\n")
        + profile("repos", "web", "weight = 2\n"),
    )
    monkeypatch.setenv("TORCA_CONFIG", str(main))
    result = CliRunner().invoke(app, ["--json", "config", "validate"])
    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert view["ok"]
    keys = sorted(w["key"] for w in view["warnings"])
    assert keys == [
        "projects",
        "projects.api.budget",
        "projects.api.max_running",
        "projects.api.weight",
        "repos.web.weight",
    ]


COMMENTED = """\
# the team's file
[bridge]
installation = "inst"  # keep

[publishers.github]
type = "github"

# the api
[projects.api]  # api
repo = "https://example.org/example-org/api.git"
publisher = "github"  # who opens PRs

[projects.api.verify]
# checks
commands = ["make test"]
"""


def test_projects_to_repos_keeps_comments_and_everything_else() -> None:
    text = migration.projects_to_repos(COMMENTED, Path("torca.toml"))
    assert text == COMMENTED.replace("[projects.", "[repos.")
    assert migration.projects_to_repos(text, Path("torca.toml")) == text


def test_projects_to_repos_refuses_the_same_name_in_both() -> None:
    both = COMMENTED + '\n[repos.api]\nrepo = "https://example.org/example-org/api.git"\n'
    with pytest.raises(ConfigError):
        migration.projects_to_repos(both, Path("torca.toml"))


def test_config_migrate_renames_the_main_file_and_the_projects_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "config"
    main = write(folder / "torca.toml", COMMENTED)
    other = write(folder / "projects" / "web.toml", "# web\n" + profile("projects", "web"))
    monkeypatch.setenv("TORCA_CONFIG", str(main))
    shown = CliRunner().invoke(app, ["config", "migrate"])
    assert shown.exit_code == 0, shown.output
    assert "would rename" in shown.stdout
    assert main.read_text() == COMMENTED  # nothing written without --write
    done = CliRunner().invoke(app, ["config", "migrate", "--write"])
    assert done.exit_code == 0, done.output
    assert main.read_text() == COMMENTED.replace("[projects.", "[repos.")
    assert other.read_text().startswith("# web\n\n[repos.web]")
    assert (folder / "torca.toml.bak-1").read_text() == COMMENTED
    assert (folder / "projects" / "web.toml.bak-1").exists()
    assert sorted(load_config(main).projects) == ["api", "web"]
    again = CliRunner().invoke(app, ["config", "migrate", "--write"])
    assert again.exit_code == 0
    assert not (folder / "torca.toml.bak-2").exists()
