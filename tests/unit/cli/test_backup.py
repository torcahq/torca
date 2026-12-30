"""``torca backup`` (M1-E9-S12a)."""

import hashlib
import json
import sqlite3
import stat
import subprocess
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca import __version__
from torca.backup import create_backup, last_backup_at
from torca.cli.main import app
from torca.codestore import CodeStore
from torca.store import MIGRATIONS, Store

FAKE_TOKEN = "FAKE-backup-token"  # noqa: S105 - not a secret
NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


@pytest.fixture
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


@pytest.fixture
def store(data: Path, config_folder: Path) -> Store:
    (config_folder / "torca.toml").write_text("[prefect]\npool = 'torca'\n", encoding="utf-8")
    secrets = config_folder / "secrets"
    secrets.mkdir()
    (secrets / "github_read_token").write_text(FAKE_TOKEN, encoding="utf-8")
    store = Store.in_data_dir()
    store.add_ticket(project="app", title="first", created_by="cli:test")
    return store


def run(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


def backup(*args: str) -> Path:
    result = run("backup", *args)
    assert result.exit_code == 0, result.output
    return Path(result.stdout.strip())


def titles(path: Path) -> list[str]:
    db = sqlite3.connect(path)
    try:
        return [row[0] for row in db.execute("SELECT title FROM tickets ORDER BY id")]
    finally:
        db.close()


def test_backup_contains_store_config_and_manifest(data: Path, store: Store) -> None:
    folder = backup()

    assert folder.parent == data / "backups"
    created = datetime.strptime(folder.name, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    assert sorted(p.name for p in folder.iterdir()) == [
        "config.tar.gz",
        "manifest.json",
        "store.sqlite3",
    ]
    assert titles(folder / "store.sqlite3") == ["first"]
    with tarfile.open(folder / "config.tar.gz") as archive:
        assert sorted(archive.getnames()) == [
            "secrets",
            "secrets/github_read_token",
            "torca.toml",
        ]
        token = archive.extractfile("secrets/github_read_token")
        assert token is not None
        assert token.read().decode() == FAKE_TOKEN
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert set(manifest) == {
        "format",
        "torca_version",
        "store_schema_version",
        "created_at",
        "files",
    }
    assert manifest["format"] == 1
    assert manifest["torca_version"] == __version__
    assert manifest["store_schema_version"] == len(MIGRATIONS)
    assert datetime.fromisoformat(manifest["created_at"]) == created


def test_backup_while_store_is_open(data: Path, store: Store) -> None:
    with store.transaction() as writer:
        writer.execute("UPDATE tickets SET title = 'committed'")
    with store.read() as reader:  # keeps the WAL from being folded into the main file
        reader.execute("SELECT * FROM tickets").fetchall()
        with store.transaction() as writer:
            writer.execute("UPDATE tickets SET title = 'uncommitted'")
            folder = backup()

    assert titles(folder / "store.sqlite3") == ["committed"]
    assert not list(folder.glob("store.sqlite3-*"))
    # A restored copy stays in WAL mode, which the Bridge relies on.
    assert (folder / "store.sqlite3").read_bytes()[18:20] == b"\x02\x02"


def test_keeps_n_and_leaves_other_files(data: Path, config_folder: Path, store: Store) -> None:
    target = data.parent / "elsewhere"
    target.mkdir()
    old = [f"2020010{day}T000000Z" for day in range(1, 5)]
    for name in [*old, "notes", "20200101T000000Z.keep"]:
        (target / name).mkdir()
    (target / "20190101T000000Z").write_text("a file, not a backup", encoding="utf-8")

    folder = backup("--to", str(target), "--keep", "3")

    assert sorted(p.name for p in target.iterdir()) == sorted(
        [*old[2:], folder.name, "notes", "20200101T000000Z.keep", "20190101T000000Z"]
    )


def test_keeps_14_by_default_and_the_new_one_always(
    data: Path, config_folder: Path, store: Store
) -> None:
    for step in range(16):
        create_backup(data, config_folder, now=NOW + timedelta(days=step))
    assert len(list((data / "backups").iterdir())) == 14

    # The clock went back: the backup just written is not the one to delete.
    folder, _ = create_backup(data, config_folder, keep=1, now=NOW - timedelta(days=1))
    assert list((data / "backups").iterdir()) == [folder]


def test_manifest_checksums_match(data: Path, store: Store) -> None:
    result = run("--json", "backup")
    assert result.exit_code == 0, result.output
    printed = json.loads(result.stdout)
    (folder,) = (data / "backups").iterdir()

    assert printed == json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    assert set(printed["files"]) == {"store.sqlite3", "config.tar.gz"}
    for name, entry in printed["files"].items():
        content = (folder / name).read_bytes()
        assert entry == {"size": len(content), "sha256": hashlib.sha256(content).hexdigest()}


def test_last_backup_at_recorded(data: Path, config_folder: Path, store: Store) -> None:
    assert last_backup_at(data) is None

    create_backup(data, config_folder, now=NOW)

    assert last_backup_at(data) == NOW


def test_secrets_archive_mode_0600(data: Path, store: Store) -> None:
    folder = backup()

    assert stat.S_IMODE((folder / "config.tar.gz").stat().st_mode) == 0o600
    assert stat.S_IMODE((folder / "store.sqlite3").stat().st_mode) == 0o600
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700


def test_symlinked_secret_is_stored_as_a_file(
    data: Path, config_folder: Path, store: Store
) -> None:
    outside = data.parent / "outside_token"
    outside.write_text(FAKE_TOKEN, encoding="utf-8")
    (config_folder / "secrets" / "linked").symlink_to(outside)

    with tarfile.open(backup() / "config.tar.gz") as archive:
        assert archive.getmember("secrets/linked").isfile()


def test_failed_backup_leaves_nothing(data: Path) -> None:
    result = run("backup")

    assert result.exit_code == 1
    assert "there is no store" in result.stderr
    assert list((data / "backups").iterdir()) == []
    assert not (data / "torca.db").exists()
    assert last_backup_at(data) is None


def git(*args: str, cwd: Path | None = None) -> str:
    identity = ["-c", "user.name=octo-maintainer", "-c", "user.email=octo@example.org"]
    done = subprocess.run(  # noqa: S603 - fixed test commands, no shell
        ["git", *identity, *args],  # noqa: S607 - git from PATH
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout


def make_entry(data: Path, name: str, *, results: bool = True, root: Path | None = None) -> Path:
    """A torca repos entry with a base branch and, if ``results``, one result branch."""
    repos = CodeStore(root or data / "repos", installation="test-install")
    entry = repos.ensure_entry(name, f"https://github.com/example-org/{name}.git")
    work = data.parent / f"work-{name}"
    git("init", "--quiet", "--initial-branch=trunk", str(work))
    git("commit", "--quiet", "--allow-empty", "-m", "base", cwd=work)
    # The base branch arrives by fetch, as in refresh_base: a push of it is refused.
    git(f"--git-dir={entry}", "fetch", "--quiet", str(work), "trunk:trunk")
    git(f"--git-dir={entry}", "symbolic-ref", "HEAD", "refs/heads/trunk")
    if results:
        git("commit", "--quiet", "--allow-empty", "-m", "result", cwd=work)
        git("push", "--quiet", str(entry), "HEAD:refs/heads/torca/1-first/r1", cwd=work)
    return entry


def test_backup_bundles_result_branches(data: Path, store: Store) -> None:
    make_entry(data, "app")

    folder = backup()

    bundle = folder / "repos" / "app.bundle"
    fresh = data.parent / "fresh.git"
    git("init", "--quiet", "--bare", str(fresh))
    git(f"--git-dir={fresh}", "bundle", "verify", str(bundle))
    heads = git("bundle", "list-heads", str(bundle))
    assert sorted(line.split()[1] for line in heads.splitlines()) == [
        "refs/heads/torca/1-first/r1",
        "refs/heads/trunk",
    ]
    assert stat.S_IMODE(bundle.stat().st_mode) == 0o600


def test_entry_without_results_skipped(data: Path, store: Store) -> None:
    make_entry(data, "app")
    make_entry(data, "idle", results=False)

    folder = backup()

    assert [p.name for p in (folder / "repos").iterdir()] == ["app.bundle"]


def test_bundle_in_manifest_checksummed(data: Path, store: Store) -> None:
    make_entry(data, "app")

    folder = backup()

    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    content = (folder / "repos" / "app.bundle").read_bytes()
    assert manifest["format"] == 1
    assert manifest["files"]["repos/app.bundle"] == {
        "size": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
    }


def test_failed_bundle_fails_the_backup(data: Path, store: Store) -> None:
    entry = make_entry(data, "app")
    tip = git(f"--git-dir={entry}", "rev-parse", "refs/heads/torca/1-first/r1").strip()
    (entry / "objects" / tip[:2] / tip[2:]).unlink()

    result = run("backup")

    assert result.exit_code == 1
    assert "backup failed" in result.stderr
    assert list((data / "backups").iterdir()) == []
    assert last_backup_at(data) is None


def test_backup_bundles_the_entries_of_an_old_repos_path(
    data: Path, store: Store, config_folder: Path, tmp_path: Path
) -> None:
    custom = tmp_path / "elsewhere" / "code"
    make_entry(data, "app", root=custom)
    (config_folder / "torca.toml").write_text(
        f"[repos]\npath = '{custom}'\nkeep_days = 7\n", encoding="utf-8"
    )

    folder = backup()

    assert [p.name for p in (folder / "repos").iterdir()] == ["app.bundle"]
