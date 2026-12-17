import json
import tomllib
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from tests.migrations.registry import MIGRATIONS
from torca.cli.main import app
from torca.config import migrate as migration
from torca.config.load import ConfigError
from torca.config.schema import TorcaConfig

OLD = Path(__file__).resolve().parents[2] / "migrations" / "torca-0"
COMMENTED = (OLD / "commented.toml").read_text(encoding="utf-8")


@pytest.fixture
def config_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "config"
    folder.mkdir()
    for name in ("TORCA_HOST_CONFIG", "TORCA_BRIDGE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(folder))
    return folder


def _migrate(path: Path, *, write: bool = False) -> migration.MigrateResult:
    return migration.migrate(path, "torca", write=write, migrations=MIGRATIONS)


def _old(tmp_path: Path, text: str = COMMENTED) -> Path:
    folder = tmp_path / "files"
    folder.mkdir()
    path = folder / "torca.toml"
    path.write_bytes(text.encode())
    return path


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


@pytest.mark.parametrize("example", sorted(OLD.glob("*.toml")), ids=lambda p: p.name)
def test_every_old_example_migrates_to_valid_current(tmp_path: Path, example: Path) -> None:
    path = _old(tmp_path, example.read_text(encoding="utf-8"))
    result = _migrate(path, write=True)
    assert (result.old, result.new) == (0, migration.CURRENT["torca"])
    TorcaConfig.model_validate(tomllib.loads(path.read_text(encoding="utf-8")))


def test_write_keeps_backup(tmp_path: Path) -> None:
    path = _old(tmp_path)
    path.chmod(0o600)
    taken = path.with_name("torca.toml.bak-1")
    taken.write_text("earlier backup")
    _migrate(path, write=True)
    backup = path.with_name("torca.toml.bak-2")
    assert backup.read_text(encoding="utf-8") == COMMENTED
    assert taken.read_text() == "earlier backup"
    assert backup.stat().st_mode & 0o777 == path.stat().st_mode & 0o777 == 0o600
    assert sorted(p.name for p in path.parent.iterdir()) == [path.name, taken.name, backup.name]


def test_without_write_nothing_changes(tmp_path: Path) -> None:
    path = _old(tmp_path)
    diff = _migrate(path).diff
    assert '-engine = "opus" # trailing note\n' in diff
    assert '+model = "opus" # trailing note\n' in diff
    assert path.read_text(encoding="utf-8") == COMMENTED
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
def test_migrate_preserves_comments(tmp_path: Path, newline: str) -> None:
    path = _old(tmp_path, COMMENTED.replace("\n", newline))
    _migrate(path, write=True)
    expected = COMMENTED.replace("version = 0", "version = 1").replace("engine =", "model =")
    assert path.read_bytes() == expected.replace("\n", newline).encode()


def test_missing_version_is_added_before_the_tables(tmp_path: Path) -> None:
    # A file without a version is version 1, so this needs a later current version.
    path = _old(tmp_path, "# note\n[defaults]\nmax_turns = 5\n")
    steps = {"torca": {1: lambda doc: None}}
    migration.migrate(path, "torca", write=True, migrations=steps, current={"torca": 2})
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    assert data == {"version": 2, "defaults": {"max_turns": 5}}
    assert "# note" in path.read_text(encoding="utf-8")


@pytest.mark.parametrize("text", ["# note\n", "version = 1\n[defaults]\nmax_turns = 5\n"])
def test_current_file_no_change(tmp_path: Path, text: str) -> None:
    path = _old(tmp_path, text)
    result = _migrate(path, write=True)
    assert result == migration.MigrateResult(old=1, new=1, diff="")
    assert path.read_text(encoding="utf-8") == text
    assert list(path.parent.iterdir()) == [path]


def test_newer_version_refused(tmp_path: Path) -> None:
    path = _old(tmp_path, "version = 2\n")
    with pytest.raises(ConfigError, match="written by a newer torca"):
        _migrate(path, write=True)
    with pytest.raises(ConfigError, match="written by a newer torca"):
        migration.check_version(migration.read_document(path), "torca", path)
    assert list(path.parent.iterdir()) == [path]


def test_no_migration_registered(tmp_path: Path) -> None:
    path = _old(tmp_path)
    with pytest.raises(ConfigError, match="no migration from version 0"):
        migration.migrate(path, "torca", write=True)
    assert list(path.parent.iterdir()) == [path]


def test_cli_validate_hints_and_refuses(config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text("version = 0\n")
    (config_folder / "host.toml").write_text("version = 2\n")
    result = run("config", "validate")
    assert result.exit_code == 4
    assert "run `torca config migrate`" in result.stdout
    assert "written by a newer torca" in result.stdout


def test_cli_validate_reports_a_bad_version_once(config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text('version = "1"\n')
    result = run("--json", "config", "validate")
    assert result.exit_code == 4
    assert len(json.loads(result.stdout)["failures"]) == 1


def test_cli_migrate_writes_the_files(config_folder: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(migration.MIGRATIONS["torca"], 0, MIGRATIONS["torca"][0])
    path = config_folder / "torca.toml"
    path.write_text(COMMENTED)

    result = run("config", "migrate")
    assert result.exit_code == 0, result.output
    assert "would migrate from version 0 to 1" in result.stdout
    assert path.read_text() == COMMENTED

    result = run("config", "migrate", "--write")
    assert result.exit_code == 0, result.output
    assert 'model = "opus"' in path.read_text()
    assert (config_folder / "torca.toml.bak-1").read_text() == COMMENTED
    assert "already at version 1" in run("config", "migrate").stdout


def test_cli_migrate_refusal_writes_nothing(
    config_folder: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(migration.MIGRATIONS["torca"], 0, MIGRATIONS["torca"][0])
    (config_folder / "torca.toml").write_text(COMMENTED)
    (config_folder / "host.toml").write_text("version = 2\n")
    result = run("config", "migrate", "--write")
    assert result.exit_code == 2
    assert "written by a newer torca" in result.stderr
    assert (config_folder / "torca.toml").read_text() == COMMENTED
    assert len(list(config_folder.iterdir())) == 2


def test_cli_migrate_named_file_must_exist(config_folder: Path, tmp_path: Path) -> None:
    assert "no configuration files" in run("config", "migrate").stdout
    result = run("--config", str(tmp_path / "absent.toml"), "config", "migrate")
    assert result.exit_code == 2
