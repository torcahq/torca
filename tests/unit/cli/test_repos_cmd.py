"""``torca repos list``, ``fetch`` and ``url`` (M1-E6-S8g)."""

from __future__ import annotations

import json
import shutil
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.model import ItemState
from torca.store import Store

GIT = shutil.which("git") or "git"
pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


@pytest.fixture(autouse=True)
def environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An isolated git set-up and data folder."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.org")


@pytest.fixture
def origin(tmp_path: Path) -> Path:
    bare = tmp_path / "origin.git"
    work = tmp_path / "work"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(bare))
    git(tmp_path, "clone", "-q", str(bare), str(work))
    git(work, "checkout", "-q", "-b", "main")
    git(work, "commit", "-q", "--allow-empty", "-m", "first")
    git(work, "push", "-q", "origin", "main")
    return bare


def configure(folder: Path, origin: Path, *, extra: str = "") -> None:
    (folder / "torca.toml").write_text(
        f"""
[publishers.store]
type = "repos"

[publishers.gh]
type = "github"

[projects.app]
repo = "file://{origin}"
publisher = "store"

[projects.other]
repo = "example-org/other"
publisher = "gh"
{extra}
""",
        encoding="utf-8",
    )


def run(*args: str) -> tuple[int, str, str]:
    result = CliRunner().invoke(app, ["repos", *args])
    return result.exit_code, result.stdout, result.stderr


def run_json(*args: str) -> Any:
    code, out, err = run(*args, "--json")
    assert code == 0, err
    return json.loads(out)


def test_fetch_creates_entry_and_base(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    configure(config_folder, origin)
    head = git(origin, "rev-parse", "main")

    (row,) = run_json("fetch")["projects"]
    assert (row["project"], row["ok"], row["created"], row["commit"]) == ("app", True, True, head)
    entry = tmp_path / "data" / "repos" / "app.git"
    assert git(entry, "rev-parse", "refs/heads/main") == head

    code, out, _ = run("fetch", "app")
    assert code == 0
    assert out == f"app: main at {head[:12]}\n"


def test_fetch_partial_failure_exit_7(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    broken = f"""
[projects.broken]
repo = "file://{tmp_path / "missing.git"}"
publisher = "store"
"""
    configure(config_folder, origin, extra=broken)
    code, out, err = run("fetch")
    assert code == 7
    assert out.startswith("app: main at ")
    assert err.startswith("error: broken: ")


def test_list_shows_waiting_results(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    configure(config_folder, origin)
    (row,) = run_json("list")["entries"]
    assert (row["exists"], row["origin"], row["base_commit"]) == (False, None, None)
    entry = tmp_path / "data" / "repos" / "app.git"
    assert not entry.exists()

    assert run("fetch")[0] == 0
    head = git(entry, "rev-parse", "main")
    store = Store.in_data_dir()
    # Waiting; already has a pull request; still running. A fourth branch has no ticket.
    for number, (state, pr_url) in enumerate(
        [
            (ItemState.IN_REVIEW, None),
            (ItemState.IN_REVIEW, "https://example.org/pr/1"),
            (ItemState.RUNNING, None),
        ]
    ):
        ticket, _ = store.add_ticket(project="app", title=f"t{number}", created_by="test")
        branch = f"torca/{number}"
        git(entry, "update-ref", f"refs/heads/{branch}", head)
        with sqlite3.connect(store.path) as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
                (state.value, branch, pr_url, ticket.id),
            )
    git(entry, "update-ref", "refs/heads/torca/stray", head)

    (row,) = run_json("list")["entries"]
    assert row["project"] == "app"
    assert row["path"] == str(entry)
    assert row["exists"] is True
    assert row["origin"] == f"file://{origin}"
    assert (row["base_branch"], row["base_commit"]) == ("main", head)
    assert (row["result_branches"], row["waiting"]) == (4, 1)

    code, out, _ = run("list")
    assert code == 0
    assert out.splitlines()[1].split()[:6] == ["app", "yes", "main", head[:12], "4", "1"]


def test_url_ssh_and_local(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    configure(config_folder, origin, extra='[repos]\nssh_host = "torca@host-a"\n')
    entry = tmp_path / "data" / "repos" / "app.git"
    assert run("url", "app")[:2] == (0, f"ssh://torca@host-a{entry}\n")
    assert run("url", "app", "--local")[:2] == (0, f"{entry}\n")
    assert run_json("url", "app") == {"project": "app", "url": f"ssh://torca@host-a{entry}"}


def test_url_without_ssh_host_hint(config_folder: Path, origin: Path) -> None:
    configure(config_folder, origin)
    code, out, err = run("url", "app")
    assert (code, out) == (2, "")
    assert "ssh_host" in err
    assert "--local" in err
    assert run("url", "app", "--local")[0] == 0


def test_unknown_project_exit_6(config_folder: Path, origin: Path, tmp_path: Path) -> None:
    configure(config_folder, origin)
    for args in (("url", "nope"), ("url", "other"), ("fetch", "app", "nope")):
        code, _, err = run(*args)
        assert code == 6, args
        assert err.startswith("error: ")
    assert not (tmp_path / "data" / "repos" / "app.git").exists()
