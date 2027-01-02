"""A ticket with ``push_to`` and no ``start_ref`` starts from the ``push_to`` branch."""

import json
import os
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config.resolve import project_for, resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.host.workspace import PushRefused, Workspace
from torca.mcp import server
from torca.model import Delivers, WorkItem
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 1, 1, tzinfo=UTC)
REPO = "https://example.org/example-org/api.git"
BODY = "## Why\n\nx\n"
GIT = shutil.which("git") or "git"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
CONFIG = f"""
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why"]

[projects.api]
repo = "{REPO}"
publisher = "github"
"""


def cfg() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "projects": {"api": {"repo": REPO, "publisher": "github"}},
            "publishers": {"github": {"type": "github"}},
        }
    )


def item(**over: Any) -> WorkItem:
    return WorkItem(
        ref=ItemRef(tracker="tickets", id="7"),
        repo="example-org/api",
        project="api",
        title="Fix it",
        body="Do it.",
        created_at=NOW,
        updated_at=NOW,
        **over,
    )


def start_of(**over: Any) -> str | None:
    return resolve_job(item(**over), "api", cfg(), 1, "inst").repo.start_ref


def test_push_to_only_starts_from_push_to() -> None:
    assert start_of(push_to="fix/x") == "fix/x"


def test_an_own_start_ref_is_kept() -> None:
    assert start_of(push_to="fix/x", start_ref="v1") == "v1"


def test_start_ref_only() -> None:
    assert start_of(start_ref="v1") == "v1"


def test_neither() -> None:
    assert start_of() is None


def test_a_review_with_start_ref() -> None:
    assert start_of(delivers=Delivers.REVIEW, start_ref="v1", from_ref="v0") == "v1"


def test_a_report_without_push_to_has_no_start_ref() -> None:
    assert start_of(delivers=Delivers.REPORT) is None


# ------------------------------------------------------------------- a real local repository


def _git(cwd: Path, *args: str) -> str:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(cwd.parent),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.org",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.org",
    }
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


@pytest.fixture
def remote(tmp_path: Path) -> str:
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "a.txt").write_text("a\n")
    _git(seed, "add", "-A")
    _git(seed, "commit", "-q", "-m", "a")
    _git(seed, "checkout", "-q", "-b", "fix/x")
    (seed / "fix.txt").write_text("fix\n")
    _git(seed, "add", "-A")
    _git(seed, "commit", "-q", "-m", "fix")
    _git(seed, "checkout", "-q", "main")
    bare = tmp_path / "remote.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare))
    return str(bare)


def _workspace(tmp_path: Path, remote: str, **over: Any) -> tuple[Workspace, str | None]:
    spec = resolve_job(item(**over), "api", cfg(), 1, "inst")
    spec = spec.model_copy(
        update={
            "repo": spec.repo.model_copy(update={"url": remote}),
            "git": spec.git.model_copy(update={"name": "t", "email": "t@example.org"}),
        }
    )
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8"}
    ws = Workspace.create(tmp_path / "scratch", spec, base_env=env)
    ws.clone(remote, TOKEN, "main", start_ref=spec.repo.start_ref)
    return ws, spec.repo.start_ref


def _commit_and_push(ws: Workspace) -> str:
    (ws.repo / "more.txt").write_text("more\n")
    _git(ws.repo, "add", "-A")
    _git(ws.repo, "commit", "-q", "-m", "more")
    return ws.push(
        "fix/x",
        TOKEN,
        fence=lambda: True,
        branch_prefix="torca",
        push_to="fix/x",
        base_branch="main",
    )


def test_a_fix_ticket_is_cloned_at_the_branch_tip_and_pushes_a_fast_forward(
    tmp_path: Path, remote: str
) -> None:
    ws, start = _workspace(tmp_path, remote, push_to="fix/x")
    assert start == "fix/x"
    assert _git(ws.repo, "rev-parse", "HEAD") == _git(Path(remote), "rev-parse", "fix/x")
    head = _commit_and_push(ws)
    assert _git(Path(remote), "rev-parse", "fix/x") == head
    assert _git(Path(remote), "rev-list", "--count", "main..fix/x") == "2"


def test_a_clone_from_the_base_is_refused(tmp_path: Path, remote: str) -> None:
    """What the job did before the change: its commits are not on top of the branch."""
    ws, _ = _workspace(tmp_path, remote, push_to="fix/x")
    _git(ws.repo, "reset", "-q", "--hard", "origin/main")
    with pytest.raises(PushRefused):
        _commit_and_push(ws)


# ----------------------------------------------------------- every way in: stored, then resolved


@pytest.fixture
def stack(tmp_path: Path, config_folder: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.delenv("TORCA_CONFIG", raising=False)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return Store.in_data_dir()


def _assert_stored_then_resolved(store: Store) -> None:
    (stored,) = store.list_tickets()
    assert stored.push_to == "fix/x"
    assert stored.start_ref is None  # the stored ticket is not changed
    work = TicketsTracker(store=store)._plain_item(stored)
    config = cfg()
    project = project_for(work, config) or work.project
    assert resolve_job(work, project, config, 1, "inst").repo.start_ref == "fix/x"


def test_ticket_add(stack: Store) -> None:
    result = CliRunner().invoke(
        app,
        ["ticket", "add", "Fix it", "--repo", "api", "--push-to", "fix/x", "--body", BODY],
    )
    assert result.exit_code == 0, result.output
    _assert_stored_then_resolved(stack)


def test_story_file(stack: Store) -> None:
    text = json.dumps(
        {
            "schema": "torca.tickets/1",
            "tickets": [
                {"ref": "a", "title": "Fix it", "project": "api", "body": BODY, "push_to": "fix/x"}
            ],
        }
    )
    result = CliRunner().invoke(app, ["--json", "ticket", "add", "--from", "-"], input=text)
    assert result.exit_code == 0, result.output
    _assert_stored_then_resolved(stack)


def test_mcp_tickets_add(stack: Store) -> None:
    text = json.dumps(
        {
            "schema": "torca.tickets/1",
            "tickets": [
                {"ref": "a", "title": "Fix it", "project": "api", "body": BODY, "push_to": "fix/x"}
            ],
        }
    )

    async def main() -> None:
        async with Client(server.build()) as client:
            answer = await client.call_tool("tickets_add", {"story_file": text})
            assert not answer.is_error

    anyio.run(main)
    _assert_stored_then_resolved(stack)


def test_ticket_show_says_where_the_job_starts(stack: Store) -> None:
    add = CliRunner().invoke(
        app, ["ticket", "add", "Fix it", "--repo", "api", "--push-to", "fix/x", "--body", BODY]
    )
    assert add.exit_code == 0, add.output
    (stored,) = stack.list_tickets()
    shown = CliRunner().invoke(app, ["ticket", "show", str(stored.id)])
    assert "start ref: fix/x (from push to)" in shown.output
    as_json = CliRunner().invoke(app, ["--json", "ticket", "show", str(stored.id)])
    assert json.loads(as_json.stdout)["start_ref"] is None
