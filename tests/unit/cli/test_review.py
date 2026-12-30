import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.codestore import CodeStore
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.control import review
from torca.core.report import FINISHED_EVENT
from torca.model import ItemState
from torca.store import Store, Ticket

BRANCH = "torca/1-add-export/r1"
PR = "https://example.org/example-org/app/pull/1"

CONFIG = """
[bridge]
installation = "inst"

[publishers.store]
type = "github"

[publishers.github]
type = "github"

[projects.app]
repo = "https://example.org/example-org/app.git"
publisher = "store"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""


class Repo:
    """An origin repository, a clone to work in, and the torca repos entry of project ``app``."""

    def __init__(self, tmp_path: Path, data: Path) -> None:
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.work = tmp_path / "work"
        self.work.mkdir()
        self.git("init", "-q", "-b", "main")
        self.commit("README.md", "hi\n")
        self.code = CodeStore(data / "repos", installation="inst")
        self.entry = self.code.ensure_entry("app", str(self.work))
        self.code.refresh_base("app", "main")
        self.git("checkout", "-q", "-b", BRANCH)
        self.commit("export.csv", "a,b\n")
        self.tip = self.commit("export.py", "print()\n")
        self.git("push", "-q", str(self.entry), BRANCH)
        self.git("checkout", "-q", "main")
        self.moved = self.commit("other.txt", "x\n")
        self.code.refresh_base("app", "main")

    def git(self, *args: str) -> str:
        env = {
            "HOME": str(self.home),
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@example.org",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@example.org",
        }
        done = subprocess.run(  # noqa: S603
            ["git", *args],  # noqa: S607
            cwd=self.work,
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
        return done.stdout.strip()

    def commit(self, name: str, text: str) -> str:
        (self.work / name).write_text(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", name)
        return self.git("rev-parse", "HEAD")


def _legacy_repos_project(config: TorcaConfig, name: str) -> ProjectConfig | None:
    """The project ``name`` if its publisher is ``store``: a config file cannot say ``repos``."""
    project = config.projects.get(name)
    return project if project is not None and project.publisher == "store" else None


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(review, "_repos_project", _legacy_repos_project)
    (config_folder / "torca.toml").write_text(CONFIG)
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    return data


@pytest.fixture
def store(bridge: Path) -> Store:
    return Store.in_data_dir()


@pytest.fixture
def repo(tmp_path: Path, bridge: Path) -> Repo:
    return Repo(tmp_path, bridge)


def ticket(
    store: Store,
    *,
    project: str = "app",
    state: ItemState = ItemState.IN_REVIEW,
    pr_url: str | None = None,
) -> int:
    row, _ = store.add_ticket(project=project, title="Add export", created_by="cli:tester")
    with store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
            (state.value, BRANCH, pr_url, row.id),
        )
    store.append_event(
        FINISHED_EVENT,
        dedup_key=f"report:{row.id}",
        ticket_id=row.id,
        data={
            "branch": BRANCH,
            "verify_ran": True,
            "verify_passed": True,
            "summary_md": "Added the export.\x1b[2J\nDECIDE: which separator?",
        },
    )
    store.add_ticket_event(row.id, "flag", body="DECIDE: which separator?")
    return row.id


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["review", *arguments])


def ok(*arguments: str) -> str:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result.stdout


def get(store: Store, ticket_id: int = 1) -> Ticket:
    found = store.get_ticket(ticket_id)
    assert found is not None
    return found


def comments(store: Store) -> list[tuple[str, str | None]]:
    return [(e.body, e.dedup_key) for e in store.ticket_events(1) if e.kind == "comment"]


def test_list_shows_behind_and_pr(store: Store, repo: Repo) -> None:
    ticket(store)
    ticket(store, pr_url=PR)
    ticket(store, project="web")
    ticket(store, state=ItemState.DONE)

    listed: list[dict[str, Any]] = json.loads(ok("--json"))["tickets"]
    assert [t["id"] for t in listed] == [1, 2]
    assert [t["pr_url"] for t in listed] == [None, PR]
    assert (listed[0]["behind"], listed[0]["verify"], listed[0]["branch"]) == (1, "passed", BRANCH)

    text = ok("--project", "app")
    for wanted in ("behind: 1", "not promoted", PR, "verify: passed"):
        assert wanted in text
    assert run("--project", "web").exit_code == 5
    assert run("--project", "nope").exit_code == 6


def test_show_has_diffstat_and_summary(store: Store, repo: Repo) -> None:
    ticket(store)
    view = json.loads(ok("1", "--json"))
    assert "export.csv" in view["diff_stat"]
    assert "other.txt" not in view["diff_stat"]
    assert view["summary"].startswith("Added the export.")
    assert view["flags"] == ["DECIDE: which separator?"]

    text = ok("1")
    assert "summary (untrusted text written by the agent):\n  Added the export." in text
    assert "flag: DECIDE: which separator?" in text
    assert "export.py" in text
    assert "\x1b" not in text


@pytest.mark.parametrize("how", ["none", "merge", "rebase"])
def test_merged_marks_done(store: Store, repo: Repo, how: str) -> None:
    ticket(store)
    arguments = []
    if how == "merge":
        repo.git("merge", "-q", "--no-ff", "-m", "merge", BRANCH)
        arguments = ["--commit", repo.git("rev-parse", "HEAD")]
    elif how == "rebase":
        repo.git("cherry-pick", f"main..{BRANCH}")
        arguments = ["--commit", repo.git("rev-parse", "--short=10", "HEAD")]
    assert "ticket 1 is done" in ok("1", "--merged", *arguments)
    assert get(store).state is ItemState.DONE
    notes = [e.body for e in store.ticket_events(1) if e.data.get("to") == "done"]
    assert notes[0].startswith("marked as merged")


def test_merged_wrong_commit_refused(store: Store, repo: Repo) -> None:
    ticket(store)
    # A commit on the base without the branch, the unmerged branch itself, an unknown id and a ref.
    for commit in (repo.moved, repo.tip, "0" * 40, "main"):
        result = run("1", "--merged", "--commit", commit)
        assert result.exit_code == 5, (commit, result.output)
    assert get(store).state is ItemState.IN_REVIEW


def test_reject_blocks_with_comment(store: Store) -> None:
    ticket(store)
    assert run("1", "--reject").exit_code == 2
    assert "ticket 1 is blocked" in ok("1", "--reject", "--note", "Wrong format.")
    assert get(store).state is ItemState.BLOCKED
    assert comments(store) == [("Wrong format.", f"comment:1:review_reject:1:{BRANCH}")]


def test_reject_requeue(store: Store) -> None:
    ticket(store)
    view = json.loads(ok("1", "--reject", "--note", "Try again.", "--requeue", "--json"))
    assert view == {"id": 1, "state": "ready"}
    assert get(store).state is ItemState.READY
    assert [body for body, _ in comments(store)] == ["Try again."]


def test_not_in_review_refused(store: Store) -> None:
    ticket(store, state=ItemState.READY)
    ticket(store, project="web")
    for ticket_id in ("1", "2"):
        for arguments in ((), ("--merged",), ("--reject", "--note", "no")):
            assert run(ticket_id, *arguments).exit_code == 5
    assert run("99").exit_code == 6
    assert get(store).state is ItemState.READY
    assert get(store, 2).state is ItemState.IN_REVIEW
