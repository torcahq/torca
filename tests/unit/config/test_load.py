import os
from pathlib import Path

import pytest

from torca.config.load import ConfigError, load_config, load_host_config
from torca.paths import config_dir, data_dir, installation_id, state_dir

EXAMPLES = Path(__file__).parents[3] / "examples"

PROJECT = """
[projects.{name}]
repo = "https://example.com/example-org/{name}.git"
publisher = "github"
"""
PUBLISHER = """
[publishers.github]
type = "github"
"""


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def problems(path: Path) -> list[tuple[str, str]]:
    with pytest.raises(ConfigError) as caught:
        load_config(path)
    return caught.value.problems


def test_examples_validate():
    # examples/plugin is a Python package with its own pyproject.toml, not torca config, and
    # examples/team is checked by tests/integration/test_examples_team.py.
    skipped = (EXAMPLES / "plugin", EXAMPLES / "team")
    files = sorted(
        path
        for path in EXAMPLES.rglob("*.toml")
        if path.is_file() and not any(path.is_relative_to(folder) for folder in skipped)
    )
    assert [path.name for path in files] == ["host.toml", "torca.toml"]
    config = load_config(EXAMPLES / "torca.toml")
    assert list(config.projects) == ["api"]
    assert set(config.routes) == {"default", "large"}
    assert load_host_config(EXAMPLES / "host.toml").name == "worker-1"


@pytest.mark.parametrize(
    ("text", "path"),
    [
        (PUBLISHER + PROJECT.format(name="api") + "verfy = 1\n", "projects.api.verfy"),
        (
            PUBLISHER + PROJECT.format(name="api") + "[projects.api.verify]\ncomands = []\n",
            "projects.api.verify.comands",
        ),
        ("[kinds]\n", "kinds"),
        ("[quota]\nreserv = 1\n", "quota.reserv"),
    ],
)
def test_unknown_key_reports_path(tmp_path, text, path):
    file = write(tmp_path / "torca.toml", text)
    assert problems(file) == [(path, "unknown key")]
    with pytest.raises(ConfigError, match=path):
        load_config(file)


def test_unknown_host_key_reports_path(tmp_path):
    file = write(tmp_path / "host.toml", "[guards]\nmin_free_pct = 10\n")
    with pytest.raises(ConfigError, match=r"guards\.min_free_pct: unknown key"):
        load_host_config(file)


@pytest.mark.parametrize(
    ("text", "path", "kind"),
    [
        (PROJECT.format(name="api"), "projects.api.publisher", "publisher"),
        ('[defaults]\nrunner = "nope"\n', "defaults.runner", "runner"),
        ('[defaults]\nroute = "nope"\n', "defaults.route", "route"),
        (
            PUBLISHER + PROJECT.format(name="api") + 'runner = "nope"\n',
            "projects.api.runner",
            "runner",
        ),
        (
            PUBLISHER + PROJECT.format(name="api") + 'route = "nope"\n',
            "projects.api.route",
            "route",
        ),
    ],
)
def test_dangling_references(tmp_path, text, path, kind):
    [(where, message)] = problems(write(tmp_path / "torca.toml", text))
    target = "github" if kind == "publisher" else "nope"
    assert where == path
    assert message == f'unknown {kind} "{target}": there is no [{kind}s.{target}] table'


def test_fake_publisher_needs_no_table(tmp_path):
    text = PROJECT.format(name="api").replace("github", "fake")
    assert load_config(write(tmp_path / "torca.toml", text)).projects["api"].publisher == "fake"


def test_projects_dir_merge(tmp_path):
    main = write(tmp_path / "torca.toml", PUBLISHER + PROJECT.format(name="api"))
    write(tmp_path / "projects" / "web.toml", PROJECT.format(name="web"))
    assert set(load_config(main).projects) == {"api", "web"}


@pytest.mark.parametrize("first", ["torca.toml", "projects/a.toml"])
def test_projects_dir_merge_rejects_duplicate(tmp_path, first):
    texts = {"torca.toml": PUBLISHER}
    texts[first] = texts.get(first, "") + PROJECT.format(name="api")
    for name, text in texts.items():
        write(tmp_path / name, text)
    main = tmp_path / "torca.toml"
    write(tmp_path / "projects" / "b.toml", PROJECT.format(name="api"))
    [(path, message)] = problems(main)
    assert path == "projects.api"
    assert message.startswith("duplicate project")
    assert message.endswith(first.split("/")[-1])


def test_projects_file_holds_only_projects(tmp_path):
    main = write(tmp_path / "torca.toml", "")
    write(tmp_path / "projects" / "a.toml", "[quota]\n")
    [(path, message)] = problems(main)
    assert path == "quota"
    assert "only [projects.<name>]" in message


def test_errors_never_repeat_a_secret(tmp_path):
    token = "ghp_FAKE" + "0" * 32
    text = PUBLISHER + f'token = "{token}"\n'
    file = write(tmp_path / "torca.toml", text)
    with pytest.raises(ConfigError) as caught:
        load_config(file)
    assert caught.value.problems[0][0] == "publishers.github.token"
    assert token not in str(caught.value)


def test_broken_toml_and_missing_named_file(tmp_path):
    with pytest.raises(ConfigError, match="not valid TOML"):
        load_config(write(tmp_path / "torca.toml", "[oops"))
    with pytest.raises(ConfigError, match="cannot read"):
        load_config(tmp_path / "absent.toml")
    with pytest.raises(ConfigError, match="cannot read"):
        load_host_config(tmp_path / "absent.toml")


def test_location_order(tmp_path, monkeypatch):
    write(config_dir() / "torca.toml", '[prefect]\npool = "from-xdg"\n')
    assert load_config().prefect.pool == "from-xdg"
    env = write(tmp_path / "env.toml", '[prefect]\npool = "from-env"\n')
    monkeypatch.setenv("TORCA_CONFIG", str(env))
    assert load_config().prefect.pool == "from-env"
    option = write(tmp_path / "option.toml", '[prefect]\npool = "from-option"\n')
    assert load_config(option).prefect.pool == "from-option"


def test_defaults_without_file():
    config = load_config()
    assert list(config.trackers) == ["tickets"]
    assert config.trackers["tickets"].type == "tickets"
    assert list(config.runners) == ["claude"]
    assert config.runners["claude"].type == "claude_agent"
    assert config.runners["claude"].credentials == "host_login"
    assert list(config.routes) == ["default"]
    assert (config.defaults.runner, config.defaults.route) == ("claude", "default")
    assert config.prefect.api_url == "http://127.0.0.1:4210/api"
    assert config.prefect.pool == "torca"
    assert config.projects == {}
    host = load_host_config()
    assert host.routes == "auto"
    assert host.limit >= 1
    assert host.name


def test_paths_default_to_home(home):
    assert config_dir() == home / ".config" / "torca"
    assert data_dir() == home / ".local" / "share" / "torca"
    assert state_dir() == home / ".local" / "state" / "torca"


def test_paths_honour_xdg_and_overrides(tmp_path, monkeypatch, home):
    for name in ("CONFIG", "DATA", "STATE"):
        monkeypatch.setenv(f"XDG_{name}_HOME", str(tmp_path / name))
    assert config_dir() == tmp_path / "CONFIG" / "torca"
    assert data_dir() == tmp_path / "DATA" / "torca"
    assert state_dir() == tmp_path / "STATE" / "torca"
    assert data_dir("~/d") == home / "d"
    assert state_dir("~/s") == home / "s"
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(tmp_path / "c"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "d"))
    assert config_dir() == tmp_path / "c"
    assert data_dir("~/ignored") == tmp_path / "d"


def test_relative_xdg_value_is_ignored(monkeypatch, home):
    monkeypatch.setenv("XDG_CONFIG_HOME", "relative")
    assert config_dir() == home / ".config" / "torca"


def test_installation_id_is_generated_once(tmp_path):
    first = installation_id()
    assert installation_id() == first
    assert [path.name for path in data_dir().iterdir()] == ["installation"]
    assert installation_id(tmp_path / "other") != first


def test_installation_id_rejects_a_damaged_file(tmp_path):
    write(tmp_path / "installation", "")
    with pytest.raises(ValueError, match="valid installation id"):
        installation_id(tmp_path)


@pytest.mark.parametrize("line", ["verfy = 1", 'route = "nope"'])
def test_error_in_projects_file_names_that_file(tmp_path, line):
    main = write(tmp_path / "torca.toml", PUBLISHER)
    file = write(tmp_path / "projects" / "a.toml", PROJECT.format(name="api") + line)
    [(path, message)] = problems(main)
    assert path.startswith("projects.api.")
    assert message.endswith(f"(in {file})")


def test_config_paths_reach_child_processes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`bridge run --config X` / `worker run --host-config Y` start flow runs as child processes
    that call `load_config()` / `load_host_config()` with no path: they must read X and Y."""
    from torca.config.load import CONFIG_VAR, HOST_CONFIG_VAR, config_paths_for_children

    monkeypatch.delenv(CONFIG_VAR, raising=False)
    monkeypatch.delenv(HOST_CONFIG_VAR, raising=False)
    host = tmp_path / "host.toml"
    host.write_text((EXAMPLES / "host.toml").read_text())
    with config_paths_for_children(EXAMPLES / "torca.toml", host):
        assert load_host_config().name == "worker-1"
        assert load_config().model_dump() == load_config(EXAMPLES / "torca.toml").model_dump()
    assert CONFIG_VAR not in os.environ
    assert HOST_CONFIG_VAR not in os.environ
