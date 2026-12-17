"""``torca repos prune`` (M2-E6-S6b)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from tests.unit.cli.test_repos_cmd import configure, environment, git, origin, pytestmark, run
from torca.model import ItemState
from torca.store import Store

__all__ = ["environment", "origin", "pytestmark"]  # keeps the imported fixtures from looking unused


def _ticket(store: Store, state: ItemState, updated: str, branch: str) -> None:
    ticket, _ = store.add_ticket(project="app", title="fix it", created_by="test")
    with sqlite3.connect(store.path) as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, updated_at = ? WHERE id = ?",
            (state.value, branch, updated, ticket.id),
        )


def test_dry_run(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    configure(config_folder, origin)
    assert run("fetch")[0] == 0
    entry = tmp_path / "data" / "repos" / "app.git"
    head = git(entry, "rev-parse", "main")
    store = Store.in_data_dir()
    _ticket(store, ItemState.DONE, "2020-01-01T00:00:00.000000Z", "torca/1-fix-it/r2")
    _ticket(store, ItemState.IN_REVIEW, "2020-01-01T00:00:00.000000Z", "torca/2-fix-it/r1")
    for branch in ("torca/1-fix-it/r1", "torca/1-fix-it/r2", "torca/2-fix-it/r1"):
        git(entry, "update-ref", f"refs/heads/{branch}", head)

    def branches() -> list[str]:
        return git(entry, "for-each-ref", "--format=%(refname:short)", "refs/heads/torca/").split()

    before = branches()
    code, out, err = run("prune", "--dry-run")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "app: would prune torca/1-fix-it/r1",
        "app: would prune torca/1-fix-it/r2",
    ]
    code, out, _ = run("prune", "--dry-run", "--project", "app", "--json")
    assert code == 0
    assert json.loads(out) == {
        "dry_run": True,
        "keep_days": 30,
        "projects": [
            {"project": "app", "pruned": ["torca/1-fix-it/r1", "torca/1-fix-it/r2"], "changed": {}}
        ],
    }
    assert branches() == before

    assert run("prune", "--project", "nope")[0] == 6
    code, out, _ = run("prune")
    assert code == 0
    assert out.splitlines() == ["app: pruned torca/1-fix-it/r1", "app: pruned torca/1-fix-it/r2"]
    assert branches() == ["torca/2-fix-it/r1"]
