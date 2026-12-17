"""``torca restore`` and the Bridge lock."""

import hashlib
import json
import sqlite3
import tarfile
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.bridge import BridgeRunning, bridge_lock, bridge_running
from torca.cli.main import app
from torca.control import bridge as control
from torca.store import DB_NAME, MIGRATIONS, Store


@pytest.fixture(autouse=True)
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


@pytest.fixture
def store(data: Path) -> Store:
    store = Store(data / DB_NAME)
    add(store, "before")
    return store


def add(store: Store, title: str) -> None:
    store.add_ticket(project="api", title=title, created_by="cli:octo-maintainer")


def titles(path: Path) -> list[str]:
    return sorted(ticket.title for ticket in Store(path).list_tickets())


def write_manifest(folder: Path, **changes: object) -> None:
    files = {
        name: {
            "size": (folder / name).stat().st_size,
            "sha256": hashlib.sha256((folder / name).read_bytes()).hexdigest(),
        }
        for name in ("store.sqlite3", "config.tar.gz")
    }
    manifest = {
        "format": 1,
        "torca_version": "0.1.0",
        "store_schema_version": len(MIGRATIONS),
        "created_at": "2026-01-02T03:04:05+00:00",
        "files": files,
        **changes,
    }
    (folder / "manifest.json").write_text(json.dumps(manifest))


def make_backup(store: Store, folder: Path) -> Path:
    folder.mkdir()
    with store.read() as source:
        copy = sqlite3.connect(folder / "store.sqlite3")
        source.backup(copy)
        copy.close()
    with tarfile.open(folder / "config.tar.gz", "w:gz"):
        pass
    write_manifest(folder)
    return folder


@pytest.fixture
def backup(store: Store, tmp_path: Path) -> Path:
    return make_backup(store, tmp_path / "20260102T030405Z")


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["restore", *arguments])


def snapshot(folder: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in folder.iterdir()}


def refused(backup: Path, data: Path, message: str) -> None:
    before = snapshot(data)
    result = run(str(backup), "--yes")
    assert result.exit_code == 1, result.output
    assert message in result.stderr
    after = snapshot(data)
    after.pop("bridge.lock", None)
    before.pop("bridge.lock", None)
    assert after == before


def test_restore_round_trip(store: Store, backup: Path) -> None:
    add(store, "after")
    result = run(str(backup), "--yes")
    assert result.exit_code == 0, result.output
    assert titles(store.path) == ["before"]
    assert "tar -xzf" in result.stdout
    assert str(backup / "config.tar.gz") in result.stdout
    assert sorted(p.name for p in backup.iterdir()) == [
        "config.tar.gz",
        "manifest.json",
        "store.sqlite3",
    ]


def test_old_store_kept_aside(store: Store, backup: Path, data: Path) -> None:
    # An open connection keeps the newest ticket in the WAL only.
    with store.read() as held:
        held.execute("SELECT 1 FROM tickets").fetchall()
        add(store, "after")
        assert (data / f"{DB_NAME}-wal").stat().st_size > 0
        result = run(str(backup), "--yes")
        assert result.exit_code == 0, result.output
        assert not (data / f"{DB_NAME}-wal").exists()
    (aside,) = [
        p for p in data.glob(f"{DB_NAME}.before-restore-*") if not p.name.endswith(("-wal", "-shm"))
    ]
    assert titles(aside) == ["after", "before"]
    assert titles(store.path) == ["before"]


def test_restore_into_an_empty_data_folder(
    backup: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fresh = tmp_path / "fresh"
    monkeypatch.setenv("TORCA_DATA_DIR", str(fresh))
    assert run(str(backup)).exit_code == 1
    assert not fresh.exists()
    result = run(str(backup), "--yes")
    assert result.exit_code == 0, result.output
    assert "previous store" not in result.stdout
    assert titles(fresh / DB_NAME) == ["before"]


def test_restore_without_yes_changes_nothing(store: Store, backup: Path, data: Path) -> None:
    add(store, "after")
    before = snapshot(data)
    result = run(str(backup))
    assert result.exit_code == 1
    assert "--yes" in result.stderr
    assert str(store.path) in result.stderr
    assert snapshot(data) == before


def test_restore_refused_while_bridge_lock_held(backup: Path, data: Path) -> None:
    with bridge_lock(data):
        refused(backup, data, "stop the Bridge first")
        assert "stop the Bridge first" in run(str(backup)).stderr


def test_restore_refuses_bad_checksum(backup: Path, data: Path) -> None:
    content = bytearray((backup / "store.sqlite3").read_bytes())
    content[-1] ^= 1
    (backup / "store.sqlite3").write_bytes(content)
    refused(backup, data, "wrong SHA-256")


def test_restore_refuses_wrong_size(backup: Path, data: Path) -> None:
    with (backup / "config.tar.gz").open("ab") as file:
        file.write(b"x")
    refused(backup, data, "wrong size")


@pytest.mark.parametrize("name", ["manifest.json", "store.sqlite3", "config.tar.gz"])
def test_restore_refuses_missing_file(backup: Path, data: Path, name: str) -> None:
    (backup / name).unlink()
    refused(backup, data, "is missing")


def test_restore_refuses_unknown_format(backup: Path, data: Path) -> None:
    write_manifest(backup, format=2)
    refused(backup, data, "unknown backup format 2")


def test_restore_refuses_newer_schema(backup: Path, data: Path) -> None:
    write_manifest(backup, store_schema_version=len(MIGRATIONS) + 1)
    refused(backup, data, "Upgrade torca")


def test_restore_refuses_newer_schema_in_the_file(backup: Path, data: Path) -> None:
    db = sqlite3.connect(backup / "store.sqlite3")
    with db:
        db.execute("UPDATE schema_version SET version = ?", (len(MIGRATIONS) + 1,))
    db.close()
    write_manifest(backup)
    refused(backup, data, "Upgrade torca")


def test_second_bridge_lock_fails(data: Path) -> None:
    assert not bridge_running(data)
    with bridge_lock(data):
        assert bridge_running(data)
        with pytest.raises(BridgeRunning, match="another Bridge is running"), bridge_lock(data):
            pass
    assert not bridge_running(data)


def test_bridge_run_holds_the_lock(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    held: list[bool] = []
    monkeypatch.setattr(control, "run", lambda *_: held.append(bridge_running(data)))
    assert CliRunner().invoke(app, ["bridge", "run"]).exit_code == 0
    assert held == [True]
    with bridge_lock(data):
        result = CliRunner().invoke(app, ["bridge", "run"])
    assert result.exit_code == 1
    assert "another Bridge is running" in result.stderr
    assert held == [True]


def test_restores_real_torca_backup_output(store: Store, data: Path, tmp_path: Path) -> None:
    """A folder written by ``torca backup`` is accepted as is, and its config archive unpacks."""
    from torca.backup import create_backup

    config = tmp_path / "config"
    (config / "secrets").mkdir(parents=True)
    (config / "torca.toml").write_text("# example\n", encoding="utf-8")
    (config / "secrets" / "token").write_text("fake-token\n", encoding="utf-8")
    folder, _ = create_backup(data, config, target=tmp_path / "backups")
    add(store, "after")

    result = run(str(folder), "--yes")

    assert result.exit_code == 0, result.output
    assert titles(data / DB_NAME) == ["before"]
    with tarfile.open(folder / "config.tar.gz") as archive:
        assert sorted(archive.getnames()) == ["secrets", "secrets/token", "torca.toml"]


def test_restore_prints_bundle_fetch_hint(store: Store, backup: Path) -> None:
    (backup / "repos").mkdir()
    bundle = backup / "repos" / "app.bundle"
    bundle.write_bytes(b"not unpacked by restore")
    manifest = json.loads((backup / "manifest.json").read_text())
    manifest["files"]["repos/app.bundle"] = {
        "size": bundle.stat().st_size,
        "sha256": hashlib.sha256(bundle.read_bytes()).hexdigest(),
    }
    (backup / "manifest.json").write_text(json.dumps(manifest))

    result = run(str(backup), "--yes")

    assert result.exit_code == 0, result.output
    assert f"git fetch {bundle} 'refs/heads/*:refs/heads/*'" in result.stdout


@pytest.mark.parametrize("name", ["repos/../store.sqlite3", "other/app.bundle", "../app.bundle"])
def test_restore_refuses_path_outside_the_backup(backup: Path, data: Path, name: str) -> None:
    manifest = json.loads((backup / "manifest.json").read_text())
    manifest["files"][name] = {"size": 0, "sha256": ""}
    (backup / "manifest.json").write_text(json.dumps(manifest))
    refused(backup, data, "outside the backup folder")
