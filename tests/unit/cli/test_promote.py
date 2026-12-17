"""``torca promote`` (M1-E6-S10b) and the promotions of ``torca ticket show``.

GitHub is a small stateful emulator of its pull request API (respx); its git remote is a bare
repository. The push goes there because the tests wrap ``promote_target`` and hand the real code
store a ``file://`` URL instead of the project's ``https://github.com/…`` one.
"""

import getpass
import json
import os
import shutil
import socket
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.codestore import CodeStore, clone_url
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretValue
from torca.control import promote as control
from torca.model import ItemState
from torca.promote import PROMOTED_EVENT, BranchPusher, PromoteTarget
from torca.store import Store

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

GIT = shutil.which("git") or "git"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
HOST = "api.github.com"
BRANCH = "torca/1-fix-login/r1"

CONFIG = """
[bridge]
installation = "inst"

[publishers.repos]
type = "repos"

[publishers.gh]
type = "github"
token = "file:{token}"

[projects.app]
repo = "https://github.com/example-org/app.git"
publisher = "repos"
promote_via = "gh"
pr_labels = ["torca"]

[projects.web]
repo = "https://github.com/example-org/web.git"
publisher = "repos"
promote_via = "gh"

[projects.api]
repo = "https://github.com/example-org/api.git"
publisher = "gh"
"""


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=False, env=dict(os.environ)
    )
    assert result.returncode == 0, f"git {args} failed: {result.stderr}"
    return result.stdout


def refs(bare: Path) -> dict[str, str]:
    out = git(bare, "for-each-ref", "--format=%(refname) %(objectname)")
    return dict(line.split(" ", 1) for line in out.splitlines())


# ------------------------------------------------------------------------------ GitHub emulator


@dataclass
class GithubEmulator:
    """The pull request calls that promote makes, with state; ``reject`` answers 401."""

    pulls: list[dict[str, Any]] = field(default_factory=list)
    labels: dict[int, list[str]] = field(default_factory=dict)
    created: int = 0
    reject: bool = False

    def install(self, router: respx.MockRouter) -> None:
        pulls = r"^/repos/(?P<owner>[^/]+)/(?P<repo>[^/]+)/pulls$"
        labels = r"^/repos/[^/]+/[^/]+/issues/(?P<n>\d+)/labels$"
        router.get(host=HOST, path__regex=pulls).mock(side_effect=self._list)
        router.post(host=HOST, path__regex=pulls).mock(side_effect=self._create)
        router.post(host=HOST, path__regex=labels).mock(side_effect=self._label)

    def _denied(self, request: httpx.Request) -> httpx.Response | None:
        if self.reject or request.headers.get("Authorization") != f"Bearer {TOKEN}":
            return httpx.Response(401, json={"message": "Bad credentials"})
        return None

    def _list(self, request: httpx.Request, owner: str, repo: str) -> httpx.Response:
        if denied := self._denied(request):
            return denied
        head = request.url.params.get("head", "").partition(":")[2]
        found = [
            p for p in self.pulls if p["repo"] == f"{owner}/{repo}" and p["head"]["ref"] == head
        ]
        return httpx.Response(200, json=found)

    def _create(self, request: httpx.Request, owner: str, repo: str) -> httpx.Response:
        if denied := self._denied(request):
            return denied
        body = json.loads(request.content)
        self.created += 1
        number = len(self.pulls) + 1
        pr = {
            "repo": f"{owner}/{repo}",
            "number": number,
            "state": "open",
            "merged_at": None,
            "draft": body["draft"],
            "title": body["title"],
            "body": body["body"],
            "base": {"ref": body["base"]},
            "html_url": f"https://github.com/{owner}/{repo}/pull/{number}",
            "updated_at": "2026-01-01T00:00:00Z",
            "head": {"ref": body["head"]},
        }
        self.pulls.append(pr)
        return httpx.Response(201, json=pr)

    def _label(self, request: httpx.Request, n: str) -> httpx.Response:
        if denied := self._denied(request):
            return denied
        self.labels[int(n)] = json.loads(request.content)["labels"]
        return httpx.Response(200, json=[])


# ------------------------------------------------------------------------------------- fixtures


@dataclass
class RedirectPusher:
    """The real code store, pushing to the bare repository that stands in for GitHub."""

    inner: BranchPusher
    url: str
    urls: list[str] = field(default_factory=list)

    def push_branch(
        self, name: str, url: str, branch: str, token: SecretValue | None, *, branch_prefix: str
    ) -> str:
        self.urls.append(url)
        return self.inner.push_branch(name, self.url, branch, token, branch_prefix=branch_prefix)


@dataclass
class Env:
    tmp: Path
    data: Path
    remote: Path
    github: GithubEmulator
    router: respx.MockRouter

    def store(self) -> Store:
        return Store.in_data_dir()

    def ticket(
        self,
        project: str = "app",
        *,
        branch: str | None = BRANCH,
        state: ItemState = ItemState.IN_REVIEW,
    ) -> int:
        store = self.store()
        ticket, _ = store.add_ticket(project=project, title="Fix login", created_by="cli:tester")
        with store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ? WHERE id = ?",
                (state.value, branch, ticket.id),
            )
        return ticket.id

    def result_branch(self, project: str, branch: str) -> str:
        """Push ``branch`` into the project's torca repos entry, as a worker would."""
        codestore = CodeStore(self.data / "repos", installation="inst")
        entry = codestore.ensure_entry(project, f"file://{self.remote}")
        codestore.refresh_base(project, "main")
        work = self.tmp / f"worker-{branch.replace('/', '-')}"
        git(self.tmp, "clone", "-q", clone_url(entry, None), str(work))
        git(work, "checkout", "-q", "-b", branch, "origin/main")
        (work / "fix.txt").write_text(branch + "\n")
        git(work, "add", "fix.txt")
        git(work, "commit", "-q", "-m", "fix")
        git(work, "push", "-q", "origin", branch)
        return git(work, "rev-parse", "HEAD").strip()


@pytest.fixture
def env(tmp_path: Path, config_folder: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Env]:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for key, value in {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }.items():
        monkeypatch.setenv(key, value)
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    token = tmp_path / "token"
    token.write_text(TOKEN + "\n")
    token.chmod(0o600)
    (config_folder / "torca.toml").write_text(CONFIG.format(token=token))

    # The bare repository standing in for GitHub's git remote, with a main branch.
    remote = tmp_path / "github.git"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(remote))
    seed = tmp_path / "seed"
    git(tmp_path, "clone", "-q", str(remote), str(seed))
    git(seed, "checkout", "-q", "-b", "main")
    (seed / "a.txt").write_text("a\n")
    git(seed, "add", "a.txt")
    git(seed, "commit", "-q", "-m", "first")
    git(seed, "push", "-q", "origin", "main")

    real = control.promote_target

    def redirected(config: TorcaConfig, project: str) -> PromoteTarget:
        target = real(config, project)
        return replace(target, pusher=RedirectPusher(target.pusher, f"file://{remote}"))

    monkeypatch.setattr(control, "promote_target", redirected)
    github = GithubEmulator()
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        github.install(router)
        yield Env(tmp_path, data, remote, github, router)


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def promoted_events(store: Store) -> list[dict[str, Any]]:
    return [e.data for e in store.list_events() if e.type == PROMOTED_EVENT]


# ---------------------------------------------------------------------------------------- tests


def test_promote_one_opens_pr_and_links(env: Env) -> None:
    ticket = env.ticket()
    commit = env.result_branch("app", BRANCH)

    result = run("promote", str(ticket), "--json")

    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    url = "https://github.com/example-org/app/pull/1"
    assert view["tickets"] == [
        {
            "id": ticket,
            "project": "app",
            "status": "promoted",
            "branch": BRANCH,
            "pr_url": url,
            "commit": commit,
            "reason": None,
        }
    ]
    assert refs(env.remote)[f"refs/heads/{BRANCH}"] == commit
    pr = env.github.pulls[0]
    assert (pr["head"]["ref"], pr["base"]["ref"], pr["draft"]) == (BRANCH, "main", False)
    assert f"tickets:{ticket}" in pr["body"]
    assert env.github.labels == {1: ["torca"]}
    stored = env.store().get_ticket(ticket)
    assert stored is not None
    assert (stored.pr_url, stored.state) == (url, ItemState.IN_REVIEW)


def test_promote_all_project_filter(env: Env) -> None:
    first = env.ticket("app")
    other = env.ticket("web", branch="torca/2-web/r1")
    env.ticket("app", state=ItemState.READY, branch=None)
    env.result_branch("app", BRANCH)

    result = run("promote", "--all", "--project", "app")

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [
        f"#{first}  promoted  https://github.com/example-org/app/pull/1"
    ]
    assert [p["repo"] for p in env.github.pulls] == ["example-org/app"]
    web = env.store().get_ticket(other)
    assert web is not None
    assert web.pr_url is None


def test_promote_idempotent_cli(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)

    assert run("promote", str(ticket)).exit_code == 0
    again = run("promote", str(ticket))

    assert again.exit_code == 0, again.output
    assert again.stdout.strip() == f"#{ticket}  reused  https://github.com/example-org/app/pull/1"
    assert env.github.created == 1
    assert len(promoted_events(env.store())) == 1
    # Nothing is waiting any more: --all has nothing to promote.
    assert run("promote", "--all").exit_code == 5


def test_dry_run_changes_nothing(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)
    before = refs(env.remote)

    result = run("promote", "--all", "--dry-run", "--json")

    assert result.exit_code == 0, result.output
    row = json.loads(result.stdout)["tickets"][0]
    assert (row["id"], row["status"]) == (ticket, "dry_run")
    assert "would push" in row["reason"]
    assert refs(env.remote) == before
    assert env.github.pulls == []
    assert not env.router.calls
    store = env.store()
    assert promoted_events(store) == []
    stored = store.get_ticket(ticket)
    assert stored is not None
    assert stored.pr_url is None


def test_not_repos_project_refused_exit_5(env: Env) -> None:
    ticket = env.ticket("api", branch="torca/1-api/r1")

    by_project = run("promote", "--all", "--project", "api")
    by_id = run("promote", str(ticket))

    assert by_project.exit_code == 5
    assert 'type = "repos"' in by_project.stderr
    assert by_id.exit_code == 5
    assert f"#{ticket}  skipped" in by_id.stdout
    assert "nothing to promote" in by_id.stderr
    assert not env.router.calls


def test_token_rejected_exit_4(env: Env) -> None:
    first = env.ticket()
    second = env.ticket(branch="torca/2-other/r1")
    env.result_branch("app", BRANCH)
    env.result_branch("app", "torca/2-other/r1")
    env.github.reject = True

    result = run("promote", str(first), str(second))

    assert result.exit_code == 4, result.output
    assert "torca connect github --force" in result.stderr
    lines = result.stdout.splitlines()
    assert [line.split()[:2] for line in lines] == [
        [f"#{first}", "failed"],
        [f"#{second}", "failed"],
    ]
    assert TOKEN not in result.output
    # After the rejection the second ticket is not tried.
    assert len([c for c in env.router.calls if c.request.method == "GET"]) == 1
    assert promoted_events(env.store()) == []


def test_ticket_show_lists_promotion(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)
    assert run("promote", str(ticket)).exit_code == 0
    assert run("promote", str(ticket)).exit_code == 0

    shown = run("ticket", "show", str(ticket), "--json")
    text = run("ticket", "show", str(ticket))

    assert shown.exit_code == 0, shown.output
    promotions = json.loads(shown.stdout)["promotions"]
    source = f"cli:{getpass.getuser()}@{socket.gethostname()}"
    url = "https://github.com/example-org/app/pull/1"
    assert len(promotions) == 1
    assert promotions[0]["source"] == source
    assert (promotions[0]["mode"], promotions[0]["branch"], promotions[0]["pr_url"]) == (
        "manual",
        BRANCH,
        url,
    )
    line = [x for x in text.stdout.splitlines() if x.startswith("Promoted ")]
    assert len(line) == 1
    assert line[0].endswith(f"by {source} (manual): {url}")
