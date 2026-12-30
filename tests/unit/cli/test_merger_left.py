"""A store that the merger wrote to still works after the merger left torca (LEAN-MERGER-OUT).

The old rows are written in SQL, as the merger's migrations built them: today's code has no
writer of them any more and must not need one.
"""

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from torca import backup, metrics
from torca.cli.main import app
from torca.config.schema import TorcaConfig
from torca.control import pauses
from torca.prefect_io import INTAKE_DEPLOYMENT
from torca.store import DB_NAME, Store

NOW = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
CONFIG = """
[bridge]
installation = "inst01"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/acme/api.git"
publisher = "github"
base_branch = "stage"

[projects.api.merger]
enabled = true

[merger]
dry_run = true

[runners.merge]
type = "merge"
"""


def _run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


@pytest.fixture
def old_store(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (config_folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    prefect = FakePrefectIO(installation="inst01")
    prefect.add_deployment(INTAKE_DEPLOYMENT)
    monkeypatch.setattr(pauses, "connect", lambda _config: prefect)
    store = Store(tmp_path / DB_NAME)
    store.add_ticket(project="api", title="Fix it", created_by="test")
    with store.transaction() as db:
        for n, kind in enumerate(("merger.merged", "merger.run_finished", "merger.unheard_of")):
            db.execute(
                "INSERT INTO events (ts, type, dedup_key, data_json) VALUES (?, ?, ?, ?)",
                (NOW.isoformat(), kind, f"old:{n}", json.dumps({"project": "api", "by": "cli"})),
            )
        db.execute(
            "INSERT INTO merger_lanes (project, state, event_id, updated_at)"
            " VALUES ('api', 'red', 1, ?)",
            (NOW.isoformat(),),
        )
    return store


def test_validate_exits_0_and_names_each_old_table(old_store: Store) -> None:
    result = _run("config", "validate")
    assert result.exit_code == 0, result.output
    assert "[merger]" not in result.stdout  # the key column, not the TOML header
    for key in ("merger", "projects.api.merger"):
        assert any(line.split()[1:2] == [key] for line in result.stdout.splitlines()), key


def test_status_shows_no_merger_and_reads_the_store(old_store: Store) -> None:
    result = _run("status")
    assert result.exit_code == 0, result.output
    assert "Merger" not in result.stdout
    assert "merger" not in json.loads(_run("status", "--json").stdout)


def test_events_prints_the_old_merger_events(old_store: Store) -> None:
    result = _run("events", "export")
    assert result.exit_code == 0, result.output
    kinds = [json.loads(line)["kind"] for line in result.stdout.splitlines()]
    assert {"merger.merged", "merger.run_finished", "merger.unheard_of"} <= set(kinds)


def test_metrics_have_no_merger_family(old_store: Store) -> None:
    cfg = TorcaConfig.model_validate({"bridge": {"installation": "inst01"}})
    prefect = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    names = {family.name for family in metrics.collect(cfg, old_store, prefect, clock=lambda: NOW)}
    assert names
    assert not any(name.startswith("torca_merger_") for name in names)
    assert "merger" not in _run("metrics").stdout


def test_the_store_reopens_and_the_backup_keeps_the_merger_tables(
    old_store: Store, tmp_path: Path
) -> None:
    Store(tmp_path / DB_NAME)  # opens and migrates again: nothing is dropped
    folder, _manifest = backup.create_backup(
        tmp_path, tmp_path / "config", target=tmp_path / "out", repos_dir=tmp_path / "repos"
    )
    copies = list(folder.rglob(backup.STORE_FILE))
    assert copies
    with sqlite3.connect(copies[0]) as db:
        assert db.execute("SELECT state FROM merger_lanes").fetchall() == [("red",)]
        assert db.execute("SELECT count(*) FROM events WHERE type LIKE 'merger.%'").fetchone() == (
            3,
        )
