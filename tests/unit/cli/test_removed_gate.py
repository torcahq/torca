"""LEAN-GATE-OUT: settings of the merge gate are ignored with a warning; old ``gate.*`` events
stay in the store and can be listed."""

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config.load import load_config, removed_settings
from torca.events import EventKind
from torca.store import DB_NAME, Store

OLD = """
[gate]
ci_timeout_s = 600
method = "squash"
required_checks = ["build"]

[publishers.gh]
type = "github"
token = "env:TORCA_FAKE_TOKEN"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "gh"

[projects.api.gate]
enabled = true
mode = "batch"
max_batch = 4
"""


def write(folder: Path, name: str, text: str) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def test_a_file_with_gate_settings_loads_with_warnings(
    config_folder: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = write(config_folder, "torca.toml", OLD)
    config = load_config(path)
    assert "api" in config.projects
    assert {key for _, key, _ in removed_settings(path)} == {"gate", "projects.api.gate"}
    assert "no longer part of torca, ignored" in caplog.text


def test_a_project_file_with_a_gate_table_is_named(config_folder: Path) -> None:
    write(config_folder, "torca.toml", OLD.split("[projects.api]")[0])
    folder = config_folder / "projects"
    folder.mkdir()
    write(
        folder,
        "web.toml",
        '[projects.web]\nrepo = "https://example.org/example-org/web.git"\n'
        'publisher = "gh"\n[projects.web.gate]\nenabled = true\n',
    )
    found = [w for w in removed_settings(config_folder / "torca.toml") if "web" in w[1]]
    assert [(f, k) for f, k, _ in found] == [(str(folder / "web.toml"), "projects.web.gate")]
    load_config(config_folder / "torca.toml")


def test_a_gate_without_promote_via_is_no_longer_an_error(config_folder: Path) -> None:
    path = write(
        config_folder,
        "torca.toml",
        '[publishers.gh]\ntype = "github"\ntoken = "env:TORCA_FAKE_TOKEN"\n'
        '[projects.api]\nrepo = "https://example.org/example-org/api.git"\n'
        'publisher = "gh"\n[projects.api.gate]\nenabled = true\n',
    )
    load_config(path)


def test_validate_warns_about_the_gate_and_still_passes(config_folder: Path) -> None:
    write(config_folder, "torca.toml", OLD)
    result = CliRunner().invoke(app, ["--json", "config", "validate"])
    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    assert view["ok"] is True
    assert {w["key"] for w in view["warnings"]} == {"gate", "projects.api.gate"}
    assert all("docs/removed-gate.md" in w["message"] for w in view["warnings"])


def test_a_store_with_gate_events_lists_them(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME)
    ticket, _ = store.add_ticket(project="api", title="Fix login", created_by="cli:tester")
    store.append_event(
        EventKind.GATE_MERGED.value,
        dedup_key="gate.merged:1",
        ticket_id=ticket.id,
        data={"pr_url": "https://example.org/example-org/api/pull/1", "method": "squash"},
    )
    store.append_event(
        EventKind.GATE_BATCH_LANDED.value, dedup_key="gate.batch_landed:api.1", ticket_id=ticket.id
    )
    reopened = Store(tmp_path / DB_NAME)
    types = [e.type for e in reopened.list_events(ticket.id)]
    assert "gate.merged" in types
    assert "gate.batch_landed" in types
