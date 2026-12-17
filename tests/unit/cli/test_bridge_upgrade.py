"""``torca bridge upgrade`` (M2-E2-S3)."""

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca import backup
from torca.bridge import BridgeRunning, bridge_lock
from torca.cli.main import app
from torca.control import bridge as control
from torca.store import MIGRATIONS, Store


@pytest.fixture(autouse=True)
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(folder))
    return folder


@pytest.fixture
def calls(data: Path, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Fake the three steps and record their order; each must run under the Bridge lock."""
    made: list[str] = []

    def step(name: str) -> None:
        with pytest.raises(BridgeRunning), bridge_lock(data):
            pass
        made.append(name)

    def create_backup(folder: Path, *args: Any, **kwargs: Any) -> tuple[Path, backup.Manifest]:
        step("backup")
        manifest = backup.Manifest(
            torca_version="0",
            store_schema_version=len(MIGRATIONS) - 1,
            created_at="2026-01-02T03:04:05Z",
            files={},
        )
        return folder / "backups" / "20260102T030405Z", manifest

    def apply(*args: Any, **kwargs: Any) -> control.ApplyView:
        step("apply")
        change = control.ChangeView(kind="pool", name="torca", action="updated", detail="")
        return control.ApplyView(dry_run=False, changes=[change])

    monkeypatch.setattr(backup, "create_backup", create_backup)
    monkeypatch.setattr(control, "Store", lambda path: step("migrate"))
    monkeypatch.setattr(control, "apply", apply)
    return made


def run(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


def test_refused_while_running(data: Path, calls: list[str]) -> None:
    with bridge_lock(data):
        result = run("bridge", "upgrade")

    assert result.exit_code == 1
    assert "another Bridge is running" in result.stderr
    assert calls == []


def test_backs_up_then_migrates_then_applies(data: Path, calls: list[str]) -> None:
    result = run("bridge", "upgrade")

    assert result.exit_code == 0, result.output
    assert calls == ["backup", "migrate", "apply"]
    assert f"backup: {data / 'backups' / '20260102T030405Z'}" in result.stdout
    assert f"store schema: {len(MIGRATIONS) - 1} -> {len(MIGRATIONS)}" in result.stdout
    assert "updated" in result.stdout
    with bridge_lock(data):  # released again
        pass


def test_json_is_one_document(calls: list[str]) -> None:
    result = run("--json", "bridge", "upgrade")

    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert view["schema_after"] == len(MIGRATIONS)
    assert view["changes"][0]["action"] == "updated"


def test_failed_backup_stops_the_upgrade(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control, "apply", lambda *a, **k: pytest.fail("applied"))

    result = run("bridge", "upgrade")  # there is no store to back up

    assert result.exit_code == 1
    assert "backup failed, nothing was upgraded" in result.stderr
    assert not (data / "torca.db").exists()


def test_real_backup_holds_the_old_schema(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """With only Prefect faked: the backup is taken before the migration."""
    with monkeypatch.context() as older:
        older.setattr("torca.store.MIGRATIONS", MIGRATIONS[:-1])
        Store.in_data_dir()
    monkeypatch.setattr(control, "apply", lambda *a: control.ApplyView(dry_run=False, changes=[]))

    result = run("bridge", "upgrade")

    assert result.exit_code == 0, result.output
    (folder,) = (data / "backups").iterdir()
    for path, version in (
        (folder / "store.sqlite3", len(MIGRATIONS) - 1),
        (data / "torca.db", len(MIGRATIONS)),
    ):
        db = sqlite3.connect(path)
        try:
            assert db.execute("SELECT version FROM schema_version").fetchone() == (version,)
        finally:
            db.close()


def test_dry_run_changes_nothing(data: Path, calls: list[str]) -> None:
    result = run("bridge", "upgrade", "--dry-run")

    assert result.exit_code == 0, result.output
    assert "would back up" in result.stdout
    assert calls == []
    assert not data.exists()
