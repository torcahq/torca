"""Discovery of the store's migrations (:mod:`torca.store_migrations`)."""

import dataclasses
import importlib
import sqlite3
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import ModuleType

import pytest

import torca.store as store_module
from torca.model import TicketSource
from torca.store import DB_NAME, Store, Ticket

#: ``iterdump`` of a database written when the migrations were still one tuple in ``store.py``.
OLD_DATABASE = Path(__file__).parents[1] / "fixtures" / "store_v4.sql"

MakePackage = Callable[[Sequence[str]], ModuleType]


@pytest.fixture
def make_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[MakePackage]:
    """A package of migration modules; each one's only statement is its own module name."""
    name = f"migrations_{tmp_path.name}"

    def make(modules: Sequence[str]) -> ModuleType:
        root = tmp_path / name
        root.mkdir()
        (root / "__init__.py").touch()
        for module in modules:
            (root / f"{module}.py").write_text(f"STATEMENTS = ({module!r},)\n")
        monkeypatch.syspath_prepend(str(tmp_path))
        return importlib.import_module(name)

    yield make
    for loaded in [m for m in sys.modules if m == name or m.startswith(f"{name}.")]:
        del sys.modules[loaded]


def schema(path: Path) -> list[tuple[str, str | None]]:
    db = sqlite3.connect(path)
    try:
        return db.execute("SELECT name, sql FROM sqlite_master ORDER BY name").fetchall()
    finally:
        db.close()


def test_migrations_discovered_in_order(make_package: MakePackage) -> None:
    modules = [f"m{number:04d}_step" for number in range(1, 12)]
    package = make_package(modules[::-1])
    assert store_module._load_migrations(package) == tuple((m,) for m in modules)


@pytest.mark.parametrize(
    "modules",
    [
        ["m0001_a", "m0003_c"],  # gap
        ["m0002_b", "m0003_c"],  # does not start at 1
        ["m0001_a", "m0002_b", "m0002_c"],  # repeat
    ],
)
def test_gap_in_numbers_fails(make_package: MakePackage, modules: list[str]) -> None:
    with pytest.raises(ImportError, match=r"1\.\.N with no gap and no repeat"):
        store_module._load_migrations(make_package(modules))


def test_misnamed_module_fails(make_package: MakePackage) -> None:
    with pytest.raises(ImportError, match="m2_b: not named"):
        store_module._load_migrations(make_package(["m0001_a", "m2_b"]))


def test_existing_database_needs_no_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only the migrations that the old database has: later ones are free to change the schema.
    monkeypatch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:4])
    old = tmp_path / "old" / DB_NAME
    old.parent.mkdir()
    db = sqlite3.connect(old)
    db.executescript(OLD_DATABASE.read_text(encoding="utf-8"))
    db.close()
    before = old.read_bytes()

    Store(old)

    assert old.read_bytes() == before
    assert not list(old.parent.glob("*.bak-*"))
    fresh = tmp_path / "fresh" / DB_NAME
    Store(fresh)
    assert schema(fresh) == schema(old)


def test_discovered_migrations_build_the_schema_the_code_reads(tmp_path: Path) -> None:
    # A migration that another branch appended to the old tuple is lost in a merge unless it also
    # gets its own file; a fresh store then lacks its column (``tickets.batch`` from release 2.0).
    stored_as = {
        "group": "grp",
        "labels": "labels_json",
        "after": "after_json",
        "after_pass": "after_pass_json",
        "overrides": "overrides_json",
    }
    stored_as["touches"] = "touches_json"
    path = tmp_path / DB_NAME
    Store(path)
    db = sqlite3.connect(path)
    try:
        columns = {row[1] for row in db.execute("PRAGMA table_info(tickets)")}
    finally:
        db.close()
    fields = {stored_as.get(f.name, f.name) for f in dataclasses.fields(Ticket)} - {"source"}
    fields |= {f"source_{name}" for name in TicketSource.model_fields}
    assert fields - columns == set()
