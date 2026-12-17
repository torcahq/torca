"""Read-only store mode (``torca cloud run``): it reads the Bridge's store and never changes it."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from torca import store as store_module
from torca.store import MIGRATIONS, Store, StoreError


def _bridge_store(path: Path) -> Store:
    s = Store(path)
    s.add_ticket(project="p", title="one", created_by="test")
    return s


def _fingerprint(path: Path) -> tuple[bytes, int]:
    """The database file and the size of its WAL: SQLite may create an empty WAL and its index
    for a reader of a WAL database (the Bridge has them anyway); nothing may be in it."""
    wal = path.with_name(f"{path.name}-wal")
    return path.read_bytes(), wal.stat().st_size if wal.exists() else 0


def test_reads_work_and_nothing_is_written(tmp_path: Path) -> None:
    path = tmp_path / "torca.db"
    _bridge_store(path)
    before = _fingerprint(path)
    store_module.set_read_only()
    reader = Store(path)
    assert reader.read_only
    assert [t.title for t in reader.list_tickets()] == ["one"]
    with pytest.raises(StoreError, match="read-only"):
        reader.add_ticket(project="p", title="two", created_by="test")
    with reader.read() as db, pytest.raises(sqlite3.OperationalError):
        db.execute("DELETE FROM tickets")
    assert _fingerprint(path) == before


def test_a_missing_store_is_not_created(tmp_path: Path) -> None:
    store_module.set_read_only()
    path = tmp_path / "data" / "torca.db"
    with pytest.raises(StoreError, match="does not exist"):
        Store(path)
    assert not path.parent.exists()


@pytest.mark.parametrize("delta", [-1, 1])
def test_another_schema_version_is_refused_not_migrated(tmp_path: Path, delta: int) -> None:
    path = tmp_path / "torca.db"
    _bridge_store(path)
    other = len(MIGRATIONS) + delta
    with sqlite3.connect(path) as db:
        db.execute("UPDATE schema_version SET version = ?", (other,))
    store_module.set_read_only()
    with pytest.raises(StoreError, match="same torca version as the Bridge"):
        Store(path)
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT version FROM schema_version").fetchone()[0] == other


def test_the_switch_is_off_by_default(tmp_path: Path) -> None:
    assert not store_module.is_read_only()
    assert not Store(tmp_path / "torca.db").read_only
