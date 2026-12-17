"""Reconcile and torca repos (M1-E6-S10c): (f0) promote on pass, (f) pull requests of promoted
tickets and (f2) results merged without a pull request.

The doubles are those of ``test_reconcile.py`` (fake Prefect, real tickets store). GitHub is the
stateful emulator; its git remote is a bare repository, reached because the promote target's pusher
is redirected to it. The torca repos entry is a real one, in a temporary folder.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from tests.support.github_api import GithubEmulator, github_api
from tests.unit.core.test_reconcile import INST, T0
from torca.codestore import CodeStore, clone_url
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control.promote import promote_target
from torca.core.reconcile import (
    PROMOTE_LIMIT,
    ReconcileDeps,
    ReconcileOutcome,
    RepairKind,
    reconcile_pass,
)
from torca.core.report import FINISHED_EVENT, INTAKE_DEPLOYMENT
from torca.model import ItemState
from torca.plugins import PublishRequest
from torca.promote import PROMOTED_EVENT, BranchPusher, PromoteTarget
from torca.publishers.github import GithubPublisher
from torca.store import DB_NAME, Store, Ticket
from torca.testing.fake_notifier import FakeNotifier
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

__all__ = ["github_api"]  # keeps the imported fixture from looking unused

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

GIT = shutil.which("git") or "git"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"
SLUG = "example-org/app"
BRANCH = "torca/1-fix-login/r1"


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=False, env=dict(os.environ)
    )
    assert result.returncode == 0, f"git {args} failed: {result.stderr}"
    return result.stdout


def _config(token: Path, remote: Path, **projects: dict[str, Any]) -> TorcaConfig:
    """``app``: torca repos, promoted on pass. ``web``: torca repos, manual promote, its repo the
    bare remote (so (f2) can fetch it). ``api``: a plain GitHub project."""
    data: dict[str, Any] = {
        "bridge": {"installation": INST},
        "publishers": {
            "repos": {"type": "repos"},
            "gh": {"type": "github", "token": f"file:{token}"},
        },
        "projects": {
            "app": {
                "repo": f"https://github.com/{SLUG}.git",
                "publisher": "repos",
                "promote": "on_pass",
                "promote_via": "gh",
                "verify": {"commands": ["make test"]},
            },
            "web": {"repo": f"file://{remote}", "publisher": "repos", "promote_via": "gh"},
            "api": {"repo": "https://github.com/example-org/api.git", "publisher": "gh"},
            **projects,
        },
        "reconcile": {"route_starved_after_s": 10**9},
    }
    return TorcaConfig.model_validate(data)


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
    token: Path
    remote: Path
    github: GithubEmulator
    store: Store
    tracker: TicketsTracker
    io: FakePrefectIO
    codestore: CodeStore
    config: TorcaConfig
    clock: list[datetime]
    targets: list[str] = field(default_factory=list)

    def target(self, project: str) -> PromoteTarget:
        self.targets.append(project)
        found = promote_target(self.config, project)
        pusher = RedirectPusher(self.codestore, f"file://{self.remote}")
        return replace(found, pusher=pusher)

    def deps(self) -> ReconcileDeps:
        return ReconcileDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=self.io,
            clock=lambda: self.clock[0],
            notifiers={"fake": FakeNotifier(self.tmp / "notices.json")},
            promote_target=self.target,
            code_store=self.codestore,
        )

    def reconcile(self) -> ReconcileOutcome:
        return reconcile_pass(self.deps())

    # ------------------------------------------------------------------------------- tickets

    def ticket(
        self,
        project: str = "app",
        branch: str = BRANCH,
        *,
        verify: bool | None = True,
        pr_url: str | None = None,
    ) -> int:
        """An ``in_review`` ticket with a result branch, as the report flow leaves it."""
        ticket, _ = self.store.add_ticket(project=project, title="Fix login", created_by="cli:t")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, pr_url = ?, runs = 1 WHERE id = ?",
                (ItemState.IN_REVIEW.value, branch, pr_url, ticket.id),
            )
        if verify is not None:
            self.store.append_event(
                FINISHED_EVENT,
                dedup_key=f"finished:{ticket.id}",
                ticket_id=ticket.id,
                data={"branch": branch, "verify_ran": True, "verify_passed": verify},
            )
        return ticket.id

    def get(self, ticket_id: int) -> Ticket:
        found = self.store.get_ticket(ticket_id)
        assert found is not None
        return found

    # ------------------------------------------------------------------------------- git

    def result_branch(self, project: str, branch: str) -> str:
        """Push ``branch`` into the project's torca repos entry, as a worker would."""
        entry = self.codestore.ensure_entry(project, f"file://{self.remote}")
        self.codestore.refresh_base(project, "main")
        work = self.tmp / f"worker-{project}-{branch.replace('/', '-')}"
        git(self.tmp, "clone", "-q", clone_url(entry, None), str(work))
        git(work, "checkout", "-q", "-b", branch, "origin/main")
        (work / f"{branch.replace('/', '-')}.txt").write_text(branch + "\n")
        git(work, "add", ".")
        git(work, "commit", "-q", "-m", f"result {branch}")
        git(work, "push", "-q", "origin", branch)
        return git(work, "rev-parse", "HEAD").strip()

    def merge_on_remote(self, project: str, branch: str) -> None:
        """Someone merges the result into the remote's main without a pull request."""
        work = self.tmp / f"merge-{branch.replace('/', '-')}"
        git(self.tmp, "clone", "-q", str(self.remote), str(work))
        git(work, "fetch", "-q", str(self.codestore.entry_path(project)), branch)
        git(work, "merge", "-q", "--no-ff", "-m", "merge result", "FETCH_HEAD")
        git(work, "push", "-q", "origin", "main")

    def promoted(self) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events() if e.type == PROMOTED_EVENT]


@pytest.fixture
def env(tmp_path: Path, github_api: GithubEmulator, monkeypatch: pytest.MonkeyPatch) -> Env:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for key in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{key}_NAME", "test")
        monkeypatch.setenv(f"GIT_{key}_EMAIL", "test@example.org")
    token = tmp_path / "token"
    token.write_text(TOKEN + "\n")
    token.chmod(0o600)

    remote = tmp_path / "github.git"  # GitHub's git remote, with a main branch
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(remote))
    seed = tmp_path / "seed"
    git(tmp_path, "clone", "-q", str(remote), str(seed))
    git(seed, "checkout", "-q", "-b", "main")
    (seed / "a.txt").write_text("a\n")
    git(seed, "add", "a.txt")
    git(seed, "commit", "-q", "-m", "first")
    git(seed, "push", "-q", "origin", "main")

    github_api.add_repo(SLUG)
    github_api.add_repo("example-org/api")
    github_api.add_user("torca-bot", TOKEN)
    github_api.grant(SLUG, "torca-bot", "write")
    github_api.grant("example-org/api", "torca-bot", "write")

    clock = [T0]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    io = FakePrefectIO(installation=INST, clock=lambda: clock[0])
    io.add_deployment(INTAKE_DEPLOYMENT)
    return Env(
        tmp=tmp_path,
        token=token,
        remote=remote,
        github=github_api,
        store=store,
        tracker=TicketsTracker(store=store),
        io=io,
        codestore=CodeStore(tmp_path / "repos", installation=INST),
        config=_config(token, remote),
        clock=clock,
    )


def _pr_number(url: str | None) -> int:
    assert url is not None
    return int(url.rsplit("/", 1)[1])


# ----------------------------------------------------------------------------- (f0) on pass


def test_on_pass_promotes_verified(env: Env) -> None:
    ticket = env.ticket()
    commit = env.result_branch("app", BRANCH)

    out = env.reconcile()

    assert out.kinds() == [RepairKind.PROMOTED]
    stored = env.get(ticket)
    assert stored.state is ItemState.IN_REVIEW
    assert stored.pr_url == f"https://github.com/{SLUG}/pull/1"
    assert git(env.remote, "rev-parse", f"refs/heads/{BRANCH}").strip() == commit
    [event] = env.promoted()
    assert (event["mode"], event["source"], event["branch"]) == ("on_pass", "bridge", BRANCH)
    repairs = [e for e in env.store.list_events() if e.type == "reconcile.promoted"]
    assert [e.dedup_key for e in repairs] == [f"promoted:{ticket}:{BRANCH}"]


def test_on_pass_skips_failed_verify(env: Env) -> None:
    failed = env.ticket(verify=False)
    unknown = env.ticket(branch="torca/2-other/r1", verify=None)  # no job.finished event
    env.result_branch("app", BRANCH)

    out = env.reconcile()

    assert out.kinds() == []
    assert env.get(failed).pr_url is None
    assert env.get(unknown).pr_url is None
    assert env.promoted() == []
    assert not [r for r in env.github.requests if r.path.endswith("/pulls")]


def test_on_pass_no_verify_commands_promotes(env: Env) -> None:
    env.config = _config(
        env.token,
        env.remote,
        app={
            "repo": f"https://github.com/{SLUG}.git",
            "publisher": "repos",
            "promote": "on_pass",
            "promote_via": "gh",
        },
    )
    ticket = env.ticket(verify=None)  # nothing to verify, nothing recorded about it
    env.result_branch("app", BRANCH)

    assert env.reconcile().kinds() == [RepairKind.PROMOTED]
    assert env.get(ticket).pr_url == f"https://github.com/{SLUG}/pull/1"


def test_manual_project_not_promoted(env: Env) -> None:
    ticket = env.ticket("web")
    env.result_branch("web", BRANCH)

    out = env.reconcile()

    assert RepairKind.PROMOTED not in out.kinds()
    assert env.get(ticket).pr_url is None
    assert env.targets == []
    assert env.promoted() == []


def test_second_pass_no_second_pr(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)

    first = env.reconcile()
    second = env.reconcile()

    assert first.kinds() == [RepairKind.PROMOTED]
    assert second.kinds() == []
    creates = [r for r in env.github.requests if r.method == "POST" and r.path.endswith("/pulls")]
    assert len(creates) == 1
    assert len(env.promoted()) == 1
    assert env.get(ticket).state is ItemState.IN_REVIEW


def test_promotion_cap_per_pass(env: Env) -> None:
    count = PROMOTE_LIMIT + 2
    tickets = []
    for n in range(1, count + 1):
        branch = f"torca/{n}-fix/r1"
        tickets.append(env.ticket(branch=branch))
        env.result_branch("app", branch)

    first = env.reconcile()
    second = env.reconcile()

    assert first.kinds() == [RepairKind.PROMOTED] * PROMOTE_LIMIT
    assert second.kinds() == [RepairKind.PROMOTED] * 2
    assert all(env.get(t).pr_url for t in tickets)


def test_rejected_token_logged_once_and_skips(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    first = env.ticket()
    second = env.ticket(branch="torca/2-other/r1")
    env.result_branch("app", BRANCH)
    env.result_branch("app", "torca/2-other/r1")
    env.github.fail_next("/repos/*/pulls", 401, times=5)

    with caplog.at_level(logging.ERROR, logger="torca.core.reconcile"):
        out = env.reconcile()

    assert out.kinds() == []
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert TOKEN not in caplog.text
    assert env.get(first).pr_url is None
    assert env.get(second).pr_url is None


def test_forge_error_skips_ticket_not_pass(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)
    env.github.fail_next("/repos/*/pulls", 502, times=20)

    out = env.reconcile()

    assert out.kinds() == []
    assert any(s.startswith(f"promote of ticket {ticket}") for s in out.skipped)
    assert env.get(ticket).pr_url is None
    # The next pass, with GitHub back, promotes it.
    env.github._faults.clear()
    assert env.reconcile().kinds() == [RepairKind.PROMOTED]


# ----------------------------------------------------------------------- (f) pull requests


def test_squash_merge_marks_done(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)
    env.reconcile()
    pr_url = env.get(ticket).pr_url

    env.github.merge_pr(SLUG, _pr_number(pr_url), method="squash")
    out = env.reconcile()

    assert out.kinds() == [RepairKind.PR_MERGED]
    assert env.get(ticket).state is ItemState.DONE


def test_closed_pr_blocks(env: Env) -> None:
    ticket = env.ticket()
    env.result_branch("app", BRANCH)
    env.reconcile()

    env.github.close_pr(SLUG, _pr_number(env.get(ticket).pr_url))
    out = env.reconcile()

    assert out.kinds() == [RepairKind.PR_CLOSED]
    assert env.get(ticket).state is ItemState.BLOCKED


def test_github_project_unchanged(env: Env) -> None:
    # The pull request a job of a plain GitHub project opened itself.
    url = GithubPublisher(token=f"file:{env.token}").open_pull_request(
        PublishRequest(
            repo=RepoRef(url="https://github.com/example-org/api.git", base_branch="main"),
            branch=BRANCH,
            base="main",
            title="Fix login",
            body_md="",
        )
    )
    ticket = env.ticket("api", pr_url=url)
    env.github.merge_pr("example-org/api", _pr_number(url))

    out = env.reconcile()

    assert out.kinds() == [RepairKind.PR_MERGED]
    assert env.get(ticket).state is ItemState.DONE
    assert env.targets == []


# ------------------------------------------------------------ (f2) merged without a pull request


def test_merged_without_pr_marks_done(env: Env) -> None:
    ticket = env.ticket("web")
    other = env.ticket("web", branch="torca/2-other/r1")
    env.result_branch("web", BRANCH)
    env.result_branch("web", "torca/2-other/r1")
    env.merge_on_remote("web", BRANCH)

    out = env.reconcile()
    again = env.reconcile()

    assert out.kinds() == [RepairKind.RESULT_MERGED]
    assert again.kinds() == []
    assert env.get(ticket).state is ItemState.DONE
    assert env.get(other).state is ItemState.IN_REVIEW
    [event] = [e for e in env.store.list_events() if e.type == "reconcile.result_merged"]
    assert event.dedup_key == f"result_merged:{ticket}:{BRANCH}"
    assert "result merged into main" in [h.body for h in env.store.ticket_events(ticket)]


def test_fetch_failure_skips_not_errors(env: Env) -> None:
    ticket = env.ticket("web")
    env.result_branch("web", BRANCH)
    env.merge_on_remote("web", BRANCH)
    shutil.move(env.remote, env.tmp / "gone.git")  # GitHub is unreachable

    out = env.reconcile()

    assert out.kinds() == []
    assert [s for s in out.skipped if s.startswith("merged results of web")]
    assert env.get(ticket).state is ItemState.IN_REVIEW
