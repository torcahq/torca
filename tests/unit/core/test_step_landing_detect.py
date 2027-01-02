"""The reconcile step ``landing_detect`` (R2-LAND-DETECT): conflicts of waiting results."""

from __future__ import annotations

import os
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import respx

from tests.unit.support.legacy_repos import with_legacy_repos
from torca.codestore import CodeStore
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.steps import landing_detect
from torca.model import ItemState, WorkItem, check_item_transition, job_key
from torca.plugins import (
    ItemRef,
    Landed,
    MergeCheck,
    Notification,
    OpenPull,
    OpenPulls,
    PublisherError,
    PublisherUnavailable,
    TrackerError,
)
from torca.publishers.github import GithubPublisher
from torca.store import Store
from torca.trackers.tickets import NextRun, TicketsTracker

GIT = shutil.which("git") or "git"
pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
BRANCH = "torca/7-fix-it/r1"
API = "https://api.github.com"
PR_URL = "https://github.com/example-org/web/pull/12"
TOKEN = "ghp_" + "FAKE" + "readonly0123456789abcdefghij"


@pytest.fixture(autouse=True)
def isolated_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "test")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "test@example.org")


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - test helper
        [GIT, *args], cwd=cwd, capture_output=True, text=True, check=True, env=dict(os.environ)
    )
    return result.stdout.strip()


def item(
    project: str, *, pr_url: str | None = None, state: ItemState = ItemState.IN_REVIEW
) -> WorkItem:
    extra: dict[str, Any] = {"branch": BRANCH}
    if pr_url:
        extra["pr_url"] = pr_url
    return WorkItem(
        ref=ItemRef(tracker="tickets", id="7"),
        project=project,
        title="fix it",
        created_at=NOW,
        updated_at=NOW,
        runs=1,
        state=state,
        extra=extra,
    )


class Tracker:
    name = "tickets"

    def __init__(self, items: list[WorkItem]) -> None:
        self.items = items
        self.comments: dict[str, str] = {}
        self.states: list[tuple[str, ItemState, str]] = []

    def list_claimed(self) -> list[WorkItem]:
        return self.items

    def comment(self, ref: ItemRef, body_md: str, dedup_key: str) -> None:
        self.comments.setdefault(dedup_key, body_md)

    def get(self, ref: ItemRef) -> WorkItem | None:
        return next((i for i in self.items if i.ref == ref), None)

    def set_state(self, ref: ItemRef, state: ItemState, note: str = "") -> None:
        """Refuses what ITEM_TRANSITIONS does not allow, as the real tracker does."""
        current = self.get(ref)
        if current is not None and current.state is not state:
            check_item_transition(current.state, state)
        self.states.append((ref.id, state, note))


class Pass:
    """Runs the step with a stub tracker and a real store; collects notices and comments."""

    def __init__(
        self,
        tmp_path: Path,
        config: TorcaConfig,
        items: list[WorkItem],
        *,
        code_store: CodeStore | None = None,
        publisher: object = None,
    ) -> None:
        self.store = Store(tmp_path / "torca.db")
        self.tracker = Tracker(items)
        self.notices: list[Notification] = []
        self.deps = SimpleNamespace(
            config=config,
            store=self.store,
            tracker=self.tracker,
            code_store=code_store,
            publisher=lambda name: publisher,
            installation_id=lambda: "test",
        )
        self.snapshots: object = None
        """A publisher read through the pass's open-pull snapshots (``PassPulls``), if set."""

    def run(self) -> None:
        forge = self.snapshots
        ctx = StepContext(
            deps=cast("Any", self.deps),
            now=NOW,
            notice=self.notices.append,
            repair=lambda *args: None,
            pulls=None if forge is None else PassPulls(lambda name: cast("Any", forge)),
        )
        landing_detect.step(ctx)

    def events(self, type: str) -> list[dict[str, Any]]:
        return [e.data for e in self.store.list_events() if e.type == type]


# ------------------------------------------------------------------------------- torca repos


class Repos:
    """An origin with ``main``, a torca repos entry ``app`` and a result branch in it."""

    def __init__(self, tmp_path: Path) -> None:
        self.origin = tmp_path / "origin.git"
        self.work = tmp_path / "work"
        git(tmp_path, "init", "-q", "--bare", "-b", "main", str(self.origin))
        git(tmp_path, "clone", "-q", str(self.origin), str(self.work))
        git(self.work, "checkout", "-q", "-b", "main")
        self.commit({"a.txt": "one\n", "b.txt": "one\n", "c.txt": "one\n"})
        git(self.work, "push", "-q", "origin", "main")
        self.code = CodeStore(tmp_path / "repos", installation="test")
        self.entry = self.code.ensure_entry("app", f"file://{self.origin}")
        self.code.refresh_base("app", "main")
        self.config = with_legacy_repos(
            TorcaConfig.model_validate(
                {
                    "publishers": {"store": {"type": "github"}},
                    "projects": {"app": {"repo": f"file://{self.origin}", "publisher": "store"}},
                }
            ),
            "store",
        )

    def commit(self, files: dict[str, str]) -> None:
        for name, content in files.items():
            (self.work / name).write_text(content)
        git(self.work, "add", "-A")
        git(self.work, "commit", "-q", "-m", "change")

    def result(self, files: dict[str, str]) -> None:
        """Push a result branch that changes ``files`` into the entry."""
        git(self.work, "checkout", "-q", "-B", BRANCH, "main")
        self.commit(files)
        git(self.work, "push", "-q", str(self.entry), f"HEAD:refs/heads/{BRANCH}")
        git(self.work, "checkout", "-q", "main")

    def move_base(self, files: dict[str, str]) -> str:
        """Commit ``files`` on origin's ``main``; return the new base commit."""
        self.commit(files)
        git(self.work, "push", "-q", "origin", "main")
        return git(self.work, "rev-parse", "HEAD")


@pytest.fixture
def repos(tmp_path: Path) -> Repos:
    return Repos(tmp_path)


def test_repos_conflict_names_paths(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n", "b.txt": "mine\n", "c.txt": "one\nmine\n"})
    base = repos.move_base({"a.txt": "theirs\n", "b.txt": "theirs\n"})
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()

    assert run.events("landing.conflict") == [
        {"branch": BRANCH, "base": base, "paths": ["a.txt", "b.txt"]}
    ]
    assert list(run.tracker.comments.values()) == ["CONFLICT: a.txt, b.txt"]
    assert [n.kind for n in run.notices] == ["merge_conflict"]
    assert run.notices[0].dedup_key == f"merge_conflict:7:{base}"


def test_repos_clean_records_base(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    base = repos.move_base({"b.txt": "theirs\n"})
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()

    assert run.events("landing.checked") == [{"branch": BRANCH, "base": base, "result": "clean"}]
    assert run.events("landing.conflict") == []
    assert run.tracker.comments == {}
    assert run.notices == []
    # The merge check wrote no ref into the entry.
    assert set(repos.code.result_branches("app", "torca")) == {BRANCH}


def test_repos_old_git_is_unknown(tmp_path: Path, repos: Repos, caplog: Any) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.code._git_version = (2, 37, 1)
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()
    run.run()

    assert run.events("landing.checked") == []
    warnings = [r for r in caplog.records if "older than 2.38" in r.getMessage()]
    assert len(warnings) == 2  # one per pass


def test_same_base_checked_once(
    tmp_path: Path, repos: Repos, monkeypatch: pytest.MonkeyPatch
) -> None:
    repos.result({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    calls: list[str] = []
    real = CodeStore.merge_check

    def counted(self: CodeStore, name: str, branch: str, base: str) -> MergeCheck:
        calls.append(branch)
        return real(self, name, branch, base)

    monkeypatch.setattr(CodeStore, "merge_check", counted)
    run.run()
    run.run()
    assert len(calls) == 1

    repos.move_base({"b.txt": "theirs\n"})
    run.run()
    assert len(calls) == 2
    assert len(run.events("landing.checked")) == 2


def test_notice_once_per_base(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    first = repos.move_base({"a.txt": "theirs\n"})
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()
    # A crash before ``landing.checked`` was recorded: the next pass checks again.
    with run.store.transaction() as db:
        db.execute("DELETE FROM events WHERE type = 'landing.checked'")
    run.run()
    assert [n.dedup_key for n in run.notices] == [f"merge_conflict:7:{first}"]
    assert len(run.tracker.comments) == 1

    second = repos.move_base({"a.txt": "theirs again\n"})
    run.run()
    run.run()
    assert [n.dedup_key for n in run.notices] == [
        f"merge_conflict:7:{first}",
        f"merge_conflict:7:{second}",
    ]
    assert len(run.tracker.comments) == 2
    assert [e["base"] for e in run.events("landing.conflict")] == [first, second]


def test_tickets_not_in_review_ignored(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"a.txt": "theirs\n"})
    run = Pass(
        tmp_path, repos.config, [item("app", state=ItemState.RUNNING)], code_store=repos.code
    )
    run.run()
    assert run.store.list_events() == []


# ------------------------------------------------------------------------------------- github

GITHUB_CONFIG = TorcaConfig.model_validate(
    {
        "publishers": {"gh": {"type": "github"}},
        "projects": {"web": {"repo": "example-org/web", "publisher": "gh"}},
    }
)


def _github(tmp_path: Path) -> GithubPublisher:
    secret = tmp_path / "read"
    secret.write_text(TOKEN + "\n")
    secret.chmod(0o600)
    return GithubPublisher(read_token=f"file:{secret}")


def _mock_github(router: respx.Router, base_sha: str, pull: dict[str, Any]) -> respx.Route:
    router.get(f"{API}/repos/example-org/web/git/ref/heads/main").mock(
        return_value=httpx.Response(200, json={"object": {"sha": base_sha}})
    )
    return router.get(f"{API}/repos/example-org/web/pulls/12").mock(
        return_value=httpx.Response(200, json=pull)
    )


def test_github_dirty_is_conflict(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    with respx.mock(assert_all_called=False) as router:
        pull = _mock_github(
            router, "b" * 40, {"state": "open", "mergeable": True, "mergeable_state": "dirty"}
        )
        router.get(url__regex=rf"{API}/repos/example-org/web/compare/.*").mock(
            return_value=httpx.Response(200, json={"status": "diverged"})
        )
        run.run()
        assert pull.call_count == 2  # the merge check, then the pull request's file count
        assert pull.calls[0].request.headers["Authorization"] == f"Bearer {TOKEN}"

    assert run.events("landing.conflict") == [{"branch": BRANCH, "base": "b" * 40, "paths": []}]
    assert list(run.tracker.comments.values()) == ["CONFLICT: see PR"]
    assert run.notices[0].links == {"pull request": PR_URL}

    repo = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")
    with respx.mock(assert_all_called=False) as router:
        _mock_github(router, "b" * 40, {"state": "open", "mergeable": False})
        assert pub.merge_check(repo, BRANCH, "main", pr_url=PR_URL).status == "conflict"
        _mock_github(
            router, "b" * 40, {"state": "open", "mergeable": True, "mergeable_state": "clean"}
        )
        assert pub.merge_check(repo, BRANCH, "main", pr_url=PR_URL) == MergeCheck.clean()


def test_github_null_mergeable_is_unknown_and_retried(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    with respx.mock(assert_all_called=False) as router:
        pull = _mock_github(router, "c" * 40, {"state": "open", "mergeable": None})
        run.run()
        assert run.store.list_events() == []
        run.run()
        assert pull.call_count == 2  # asked again: GitHub computes it lazily

        pull.mock(
            return_value=httpx.Response(
                200, json={"state": "open", "mergeable": True, "mergeable_state": "clean"}
            )
        )
        run.run()
        run.run()
        assert pull.call_count == 3
    assert run.events("landing.checked") == [
        {"branch": BRANCH, "base": "c" * 40, "result": "clean"}
    ]


class NoMergeCheck:
    """A publisher without the optional methods."""

    def pr_state(self, repo: RepoRef, head: str) -> str:
        raise AssertionError("not called")


def test_publisher_without_merge_check_skipped(tmp_path: Path) -> None:
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=NoMergeCheck())

    def no_tickets() -> list[WorkItem]:
        raise AssertionError("tickets are not listed when no project can be checked")

    run.tracker.list_claimed = no_tickets  # type: ignore[method-assign]
    run.run()
    assert run.store.list_events() == []
    assert run.notices == []


# ------------------------------------------------------------------------ landed another way


def _force_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    """The merge check says conflict (a batch pull request can leave one behind)."""
    monkeypatch.setattr(
        CodeStore, "merge_check", lambda self, name, branch, base: MergeCheck.conflict(["a.txt"])
    )


def test_repos_squashed_into_base_is_done(
    tmp_path: Path, repos: Repos, monkeypatch: pytest.MonkeyPatch
) -> None:
    repos.result({"a.txt": "mine\n", "b.txt": "mine\n"})
    squash = repos.move_base({"a.txt": "mine\n", "b.txt": "mine\n", "c.txt": "later\n"})
    _force_conflict(monkeypatch)
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()

    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {squash}")]
    assert [e["ref"] for e in run.events("landing.landed")] == [squash]
    assert run.events("landing.conflict") == []
    assert run.notices == []


def test_repos_ancestor_is_done(
    tmp_path: Path, repos: Repos, monkeypatch: pytest.MonkeyPatch
) -> None:
    repos.result({"a.txt": "mine\n"})
    git(repos.work, "fetch", "-q", str(repos.entry), BRANCH)
    git(repos.work, "merge", "-q", "--no-ff", "-m", "batch", "FETCH_HEAD")
    git(repos.work, "push", "-q", "origin", "main")
    head = git(repos.entry, "rev-parse", f"refs/heads/{BRANCH}")
    _force_conflict(monkeypatch)
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {head}")]


def test_repos_partial_landing_is_not_done(
    tmp_path: Path, repos: Repos, monkeypatch: pytest.MonkeyPatch
) -> None:
    repos.result({"a.txt": "mine\n", "b.txt": "mine\n"})
    repos.move_base({"a.txt": "mine\n"})  # b.txt did not land
    _force_conflict(monkeypatch)
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()
    assert run.tracker.states == []
    assert len(run.events("landing.conflict")) == 1


def test_repos_landed_crash_is_repaired(
    tmp_path: Path, repos: Repos, monkeypatch: pytest.MonkeyPatch
) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"a.txt": "mine\n"})
    _force_conflict(monkeypatch)
    run = Pass(tmp_path, repos.config, [item("app")], code_store=repos.code)
    run.run()
    run.tracker.states.clear()  # the state change was lost; the event stayed
    run.run()
    assert [s[1] for s in run.tracker.states] == [ItemState.DONE]
    assert len(run.events("landing.landed")) == 1


def test_github_landed_by_files_closes_pull_request(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    repo_api = f"{API}/repos/example-org/web"
    with respx.mock(assert_all_called=False) as router:
        _mock_github(
            router,
            "b" * 40,
            {"state": "open", "mergeable": False, "mergeable_state": "dirty", "changed_files": 2},
        )
        router.get(f"{repo_api}/compare/main...{BRANCH.replace('/', '%2F')}").mock(
            return_value=httpx.Response(200, json={"status": "diverged"})
        )
        router.get(f"{repo_api}/pulls/12/files").mock(
            return_value=httpx.Response(
                200,
                json=[
                    {"filename": "a.txt", "sha": "s1", "status": "modified"},
                    {"filename": "old.txt", "sha": "s2", "status": "removed"},
                ],
            )
        )
        router.get(f"{repo_api}/contents/a.txt").mock(
            return_value=httpx.Response(200, json={"sha": "s1"})
        )
        router.get(f"{repo_api}/contents/old.txt").mock(return_value=httpx.Response(404))
        router.get(f"{repo_api}/commits").mock(
            return_value=httpx.Response(200, json=[{"sha": "c" * 40}])
        )
        run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {'c' * 40}")]
    assert run.events("landing.conflict") == []


def test_github_partial_is_a_normal_conflict(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    repo_api = f"{API}/repos/example-org/web"
    with respx.mock(assert_all_called=False) as router:
        _mock_github(
            router,
            "b" * 40,
            {"state": "open", "mergeable": False, "mergeable_state": "dirty", "changed_files": 1},
        )
        router.get(f"{repo_api}/compare/main...{BRANCH.replace('/', '%2F')}").mock(
            return_value=httpx.Response(200, json={"status": "ahead"})
        )
        router.get(f"{repo_api}/pulls/12/files").mock(
            return_value=httpx.Response(
                200, json=[{"filename": "a.txt", "sha": "s1", "status": "modified"}]
            )
        )
        router.get(f"{repo_api}/contents/a.txt").mock(
            return_value=httpx.Response(200, json={"sha": "other"})
        )
        run.run()
    assert run.tracker.states == []
    assert len(run.events("landing.conflict")) == 1


def _blocked_rebuild(run: Pass, outcome: str = "no_changes") -> None:
    """The ticket's run 2 was a rebuild of ``BRANCH`` that ended with ``outcome``."""
    run.store.append_event(
        "landing.rebuild",
        dedup_key="landing.rebuild:7:2",
        ticket_id=7,
        data={"run": 2, "pr_url": None, "previous_attempt": {"branch": BRANCH, "base": "x"}},
    )
    run.store.append_event(
        "job.finished",
        dedup_key="finished:test:tickets:7:2",
        ticket_id=7,
        job_key=job_key("test", "tickets", "7", 2),
        data={"outcome": outcome},
    )


def _blocked_item(project: str) -> WorkItem:
    return item(project, state=ItemState.BLOCKED).model_copy(update={"runs": 2})


def test_blocked_no_changes_rebuild_of_landed_work_is_done(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _blocked_rebuild(run)
    run.run()
    assert [s[1] for s in run.tracker.states] == [ItemState.DONE]


def test_blocked_no_changes_rebuild_not_proven_stays_blocked_with_note(
    tmp_path: Path, repos: Repos
) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"b.txt": "other\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _blocked_rebuild(run)
    run.run()
    run.run()  # the same base is not asked again
    assert run.tracker.states == []
    assert [c for c in run.tracker.comments.values() if "may already be in the base" in c]
    assert len(run.events("landing.landed_checked")) == 1


def test_blocked_other_outcome_is_left_alone(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _blocked_rebuild(run, outcome="task_failed")
    run.run()
    assert run.tracker.states == []


# ----------------------------------------------- a batch that resolved a conflict (review of #215)


class MergedPulls:
    """A ``promote_via`` forge that knows which commits a merged pull request contained."""

    def __init__(self, merged: dict[str, str]) -> None:
        self.merged = merged  # commit -> pull request URL
        self.asked: list[str] = []
        self.closed: list[str] = []

    def landed(self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None) -> Any:
        raise AssertionError("not called for a repos project")

    def landed_commit(self, repo: RepoRef, sha: str, base: str) -> Landed:
        self.asked.append(sha)
        if sha in self.merged:
            return Landed.yes(self.merged[sha], f"merged into {base}")
        return Landed.no("no merged pull request")

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        self.closed.append(pr_url)


def _with_promote_via(repos: Repos) -> TorcaConfig:
    return with_legacy_repos(
        TorcaConfig.model_validate(
            {
                "publishers": {"store": {"type": "github"}, "gh": {"type": "github"}},
                "projects": {
                    "app": {
                        "repo": f"file://{repos.origin}",
                        "publisher": "store",
                        "promote_via": "gh",
                    }
                },
            }
        ),
        "store",
    )


def _squashed_batch(repos: Repos) -> str:
    """Tickets A (``BRANCH``) and B edit adjacent lines of ``a.txt``; a batch of both is squashed
    into ``main``. Returns the head commit of A's result branch."""
    repos.move_base({"a.txt": "1\n2\n3\n4\n"})
    repos.code.refresh_base("app", "main")
    git(repos.work, "checkout", "-q", "-B", BRANCH, "main")
    repos.commit({"a.txt": "1\nA\n3\n4\n"})
    git(repos.work, "push", "-q", str(repos.entry), f"HEAD:refs/heads/{BRANCH}")
    head = git(repos.work, "rev-parse", "HEAD")
    git(repos.work, "checkout", "-q", "-B", "batch", BRANCH)
    repos.commit({"a.txt": "1\nA\nB\n4\n"})  # B's change on top, conflict resolved in the batch
    git(repos.work, "checkout", "-q", "main")
    git(repos.work, "merge", "-q", "--squash", "batch")
    git(repos.work, "commit", "-q", "-m", "batch (squashed)")
    git(repos.work, "push", "-q", "origin", "main")
    return head


def test_repos_squashed_batch_with_real_conflict_is_done(tmp_path: Path, repos: Repos) -> None:
    """No monkeypatched merge check: git really reports the conflict, and the merged pull
    request that contains the head is the proof."""
    head = _squashed_batch(repos)
    batch_pr = "https://github.com/example-org/app/pull/40"
    forge = MergedPulls({head: batch_pr})
    run = Pass(
        tmp_path,
        _with_promote_via(repos),
        [item("app", pr_url=PR_URL)],
        code_store=repos.code,
        publisher=forge,
    )
    run.run()

    assert run.events("landing.conflict") == []
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {batch_pr}")]
    assert forge.asked == [head]
    assert forge.closed == [PR_URL]
    assert run.notices == []


def test_repos_real_conflict_not_in_a_merged_pull_request_is_a_conflict(
    tmp_path: Path, repos: Repos
) -> None:
    _squashed_batch(repos)
    forge = MergedPulls({})
    run = Pass(
        tmp_path,
        _with_promote_via(repos),
        [item("app", pr_url=PR_URL)],
        code_store=repos.code,
        publisher=forge,
    )
    run.run()

    assert run.tracker.states == []
    assert len(run.events("landing.conflict")) == 1
    assert [n.kind for n in run.notices] == ["merge_conflict"]
    assert forge.closed == []


def test_blocked_rebuild_of_squashed_batch_is_done(tmp_path: Path, repos: Repos) -> None:
    head = _squashed_batch(repos)
    batch_pr = "https://github.com/example-org/app/pull/40"
    run = Pass(
        tmp_path,
        _with_promote_via(repos),
        [_blocked_item("app")],
        code_store=repos.code,
        publisher=MergedPulls({head: batch_pr}),
    )
    _blocked_rebuild(run)
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {batch_pr}")]
    assert len(run.events("landing.landed_checked")) == 1  # settled: not read again


def _merged_pull_mocks(router: respx.Router, pulls: Any, files: Any = None) -> None:
    repo_api = f"{API}/repos/example-org/web"
    _mock_github(
        router,
        "b" * 40,
        {
            "state": "open",
            "mergeable": False,
            "mergeable_state": "dirty",
            "changed_files": 1,
            "head": {"sha": "d" * 40},
        },
    )
    router.get(f"{repo_api}/compare/main...{BRANCH.replace('/', '%2F')}").mock(
        return_value=httpx.Response(200, json={"status": "diverged"})
    )
    router.get(f"{repo_api}/commits/{'d' * 40}/pulls").mock(
        return_value=httpx.Response(200, json=pulls)
    )
    router.get(f"{repo_api}/pulls/12/files").mock(
        return_value=httpx.Response(
            200,
            json=files
            if files is not None
            else [{"filename": "a.txt", "sha": "s1", "status": "modified"}],
        )
    )
    router.get(f"{repo_api}/contents/a.txt").mock(
        return_value=httpx.Response(200, json={"sha": "other"})
    )


def test_github_head_in_merged_batch_pull_request_is_done(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    batch = "https://github.com/example-org/web/pull/40"
    pulls = [
        {"number": 12, "merged_at": None, "base": {"ref": "main"}, "html_url": PR_URL},
        {"number": 39, "merged_at": "2026-12-17T10:00:00Z", "base": {"ref": "dev"}},
        {
            "number": 40,
            "merged_at": "2026-12-17T11:00:00Z",
            "base": {"ref": "main"},
            "html_url": batch,
        },
    ]
    with respx.mock(assert_all_called=False) as router:
        _merged_pull_mocks(router, pulls)
        router.post(f"{API}/repos/example-org/web/issues/12/comments").mock(
            return_value=httpx.Response(201, json={})
        )
        router.patch(f"{API}/repos/example-org/web/pulls/12").mock(
            return_value=httpx.Response(200, json={})
        )
        run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {batch}")]
    assert run.events("landing.conflict") == []


@pytest.mark.parametrize(
    "pulls",
    [
        [],  # only in open pull requests
        [{"number": 12, "merged_at": None, "base": {"ref": "main"}, "html_url": PR_URL}],
        [{"number": 39, "merged_at": "2026-12-17T10:00:00Z", "base": {"ref": "dev"}}],
    ],
)
def test_github_head_not_in_merged_pull_request_into_base_is_a_conflict(
    tmp_path: Path, pulls: Any
) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    with respx.mock(assert_all_called=False) as router:
        _merged_pull_mocks(router, pulls)
        run.run()
    assert run.tracker.states == []
    assert len(run.events("landing.conflict")) == 1


@pytest.mark.parametrize(
    "files",
    [
        [{"sha": "s1", "status": "modified"}],  # no filename
        [{"filename": "a.txt", "sha": "s1", "status": "renamed"}],  # no previous_filename
        ["a.txt"],
    ],
)
def test_github_odd_answer_is_unknown_not_a_failure(tmp_path: Path, files: Any) -> None:
    pub = _github(tmp_path)
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=pub)
    with respx.mock(assert_all_called=False) as router:
        _merged_pull_mocks(router, [], files)
        run.run()  # does not raise
    assert run.tracker.states == []
    assert len(run.events("landing.conflict")) == 1


def test_github_bad_json_is_unknown(tmp_path: Path) -> None:
    pub = _github(tmp_path)
    repo = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")
    with respx.mock(assert_all_called=False) as router:
        router.get(url__regex=rf"{API}/repos/example-org/web/compare/.*").mock(
            return_value=httpx.Response(200, content=b"<html>not json")
        )
        assert pub.landed(repo, BRANCH, "main", pr_url=PR_URL).status == "unknown"
        router.get(f"{API}/repos/example-org/web/commits/{'d' * 40}/pulls").mock(
            return_value=httpx.Response(200, content=b"<html>not json")
        )
        assert pub.landed_commit(repo, "d" * 40, "main").status == "unknown"


def test_settled_rebuilds_are_not_read_again(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"b.txt": "other\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _blocked_rebuild(run)
    gets: list[str] = []
    real = run.tracker.get

    def counted(ref: ItemRef) -> WorkItem | None:
        gets.append(ref.id)
        return real(ref)

    run.tracker.get = counted  # type: ignore[method-assign]
    run.run()
    repos.move_base({"c.txt": "moved again\n"})
    run.run()
    run.run()
    assert gets == ["7"]  # checked once; a moved base does not ask again
    assert len(run.events("landing.landed_checked")) == 1


def test_rebuild_still_running_costs_no_tracker_call(tmp_path: Path, repos: Repos) -> None:
    run = Pass(tmp_path, repos.config, [], code_store=repos.code)
    run.store.append_event(
        "landing.rebuild",
        dedup_key="landing.rebuild:7:2",
        ticket_id=7,
        data={"run": 2, "pr_url": None, "previous_attempt": {"branch": BRANCH}},
    )

    def no_get(ref: ItemRef) -> WorkItem | None:
        raise AssertionError("not asked before the rebuild finished")

    run.tracker.get = no_get  # type: ignore[method-assign]
    run.run()


def test_other_outcome_is_settled(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _blocked_rebuild(run, outcome="task_failed")
    run.run()
    assert [e["skipped"] for e in run.events("landing.landed_checked")] == [
        "the rebuild did not end with no_changes"
    ]


# ------------------------------------ the real tracker: a blocked ticket whose work landed


class CannotClose(MergedPulls):
    """A forge without a write token: closing a pull request fails."""

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        self.closed.append(pr_url)
        raise PublisherError("no token is configured for this publisher")


class RealPass(Pass):
    """The step with the real :class:`TicketsTracker` over the same store, not the stub."""

    def __init__(self, tmp_path: Path, repos: Repos, forge: MergedPulls) -> None:
        super().__init__(
            tmp_path, _with_promote_via(repos), [], code_store=repos.code, publisher=forge
        )
        self.real = TicketsTracker(store=self.store)
        self.deps.tracker = self.real
        ticket, _ = self.store.add_ticket(project="app", title="fix it", created_by="test")
        self.tid = ticket.id
        self.ref = ItemRef(tracker="tickets", id=str(ticket.id))
        waiting, _ = self.store.add_ticket(
            project="app", title="after it", created_by="test", after=[ticket.id]
        )
        self.waiting = waiting.id

    def item(self) -> WorkItem:
        found = self.real.get(self.ref)
        assert found is not None
        return found

    def _claim(self, run: int) -> str:
        claim = f"claim-{run}"
        assert self.real.claim(self.item(), claim, run).ok
        self.real.set_state(self.ref, ItemState.RUNNING, f"run r{run} accepted")
        return claim

    def rebuild_ended_no_changes(self) -> None:
        """Run 1 left ``BRANCH`` in review with PR_URL; run 2 rebuilt it and found nothing."""
        claim = self._claim(1)
        self.real.set_state(self.ref, ItemState.IN_REVIEW, "run r1: success")
        self.real.release(self.ref, claim, "ready", "run r1: success", "attempt")
        self.real.link_pr(self.ref, PR_URL)
        self.real.set_state(self.ref, ItemState.BLOCKED, "rebuild")
        self.real.requeue(self.ref)
        self.store.append_event(
            "landing.rebuild",
            dedup_key=f"landing.rebuild:{self.tid}:2",
            ticket_id=self.tid,
            data={
                "run": 2,
                "pr_url": PR_URL,
                "previous_attempt": {"branch": BRANCH, "base": "x"},
            },
        )
        claim = self._claim(2)
        self.store.append_event(
            "job.finished",
            dedup_key=f"finished:test:tickets:{self.tid}:2",
            ticket_id=self.tid,
            job_key=job_key("test", "tickets", str(self.tid), 2),
            data={"outcome": "no_changes"},
        )
        self.real.release(self.ref, claim, "blocked", "run r2: no_changes", "attempt")
        assert (self.item().state, self.item().runs) == (ItemState.BLOCKED, 2)

    def history(self) -> list[tuple[str, str, Any]]:
        return [(e.kind, e.body, e.data.get("to")) for e in self.store.ticket_events(self.tid)]

    def ready_ids(self) -> list[str]:
        return [i.ref.id for i in self.real.list_ready(10)]


def _landed_base(repos: Repos) -> str:
    """The result's work reached the base by another commit; returns that commit."""
    repos.result({"a.txt": "mine\n"})
    return repos.move_base({"a.txt": "mine\n", "c.txt": "later\n"})


def _assert_done_once(run: RealPass, commit: str) -> None:
    item = run.item()
    assert item.state is ItemState.DONE
    states = [(body, to) for kind, body, to in run.history() if kind == "state" and to]
    assert states[-1] == (f"landed elsewhere: {commit}", "done")
    assert [c for k, c, _ in run.history() if k == "comment" and commit in c]
    assert len(run.events("landing.landed_checked")) == 1
    assert [e["ref"] for e in run.events("landing.landed")] == [commit]
    assert str(run.waiting) in run.ready_ids()  # `after` it: free now


def test_real_tracker_blocked_rebuild_of_landed_work_is_done(tmp_path: Path, repos: Repos) -> None:
    squash = _landed_base(repos)
    forge = MergedPulls({})
    run = RealPass(tmp_path, repos, forge)
    run.rebuild_ended_no_changes()
    assert str(run.waiting) not in run.ready_ids()

    run.run()  # does not raise

    _assert_done_once(run, squash)
    assert forge.closed == [PR_URL]
    before, asked = run.history(), list(forge.asked)
    run.run()  # settled: nothing changes, the forge is not asked again
    assert run.history() == before
    assert (forge.asked, forge.closed) == (asked, [PR_URL])


def test_real_tracker_stuck_ticket_repairs_itself(tmp_path: Path, repos: Repos) -> None:
    """The state before the fix: ``landing.landed`` recorded, the ticket still blocked, the
    rebuild not settled. The first pass makes it done."""
    squash = _landed_base(repos)
    forge = MergedPulls({})
    run = RealPass(tmp_path, repos, forge)
    run.rebuild_ended_no_changes()
    run.store.append_event(
        "landing.landed",
        dedup_key=f"landing.landed:{run.tid}:{BRANCH}",
        ticket_id=run.tid,
        data={"branch": BRANCH, "base": squash, "ref": squash, "how": "files", "pr_url": PR_URL},
    )
    assert run.events("landing.landed_checked") == []

    run.run()

    _assert_done_once(run, squash)
    assert forge.closed == [PR_URL]
    before = run.history()
    run.run()
    assert run.history() == before
    assert forge.closed == [PR_URL]


def test_real_tracker_pull_request_that_cannot_be_closed_is_still_done(
    tmp_path: Path, repos: Repos
) -> None:
    squash = _landed_base(repos)
    forge = CannotClose({})
    run = RealPass(tmp_path, repos, forge)
    run.rebuild_ended_no_changes()

    run.run()

    _assert_done_once(run, squash)
    run.run()
    assert forge.closed == [PR_URL]  # tried once, never again


def test_real_tracker_not_proven_stays_blocked(tmp_path: Path, repos: Repos) -> None:
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"b.txt": "other\n"})
    forge = MergedPulls({})
    run = RealPass(tmp_path, repos, forge)
    run.rebuild_ended_no_changes()

    run.run()
    run.run()

    assert run.item().state is ItemState.BLOCKED
    notes = [c for k, c, _ in run.history() if k == "comment" and "may already be in the base" in c]
    assert len(notes) == 1
    assert len(run.events("landing.landed_checked")) == 1
    assert run.events("landing.landed") == []
    assert forge.closed == []
    assert str(run.waiting) not in run.ready_ids()


@pytest.mark.parametrize("started", [False, True])
def test_real_tracker_ticket_requeued_while_the_proof_is_read_is_left_alone(
    tmp_path: Path, repos: Repos, started: bool
) -> None:
    """A person requeues the ticket (and it may start) between the proof and the move."""
    _landed_base(repos)

    class RequeuedMeanwhile(MergedPulls):
        def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
            run.real.requeue(run.ref)
            if started:
                run._claim(3)

    run = RealPass(tmp_path, repos, RequeuedMeanwhile({}))
    run.rebuild_ended_no_changes()

    run.run()

    want = (ItemState.RUNNING, 3) if started else (ItemState.READY, 2)
    assert (run.item().state, run.item().runs) == want
    assert not [c for k, c, _ in run.history() if k == "comment" and "is done" in c]
    before = run.history()
    run.run()
    assert run.history() == before


def test_real_tracker_blocked_ticket_cancelled_while_the_proof_is_read_stays_cancelled(
    tmp_path: Path, repos: Repos
) -> None:
    """``torca ticket cancel`` now takes a blocked ticket: the proof does not undo it."""
    _landed_base(repos)

    class CancelledMeanwhile(MergedPulls):
        def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
            run.real.cancel(run.ref, "cancelled by torca ticket cancel")

    run = RealPass(tmp_path, repos, CancelledMeanwhile({}))
    run.rebuild_ended_no_changes()

    run.run()

    assert run.item().state is ItemState.CANCELLED
    assert not [c for k, c, _ in run.history() if k == "comment" and "is done" in c]
    before = run.history()
    run.run()
    assert run.history() == before


def test_real_tracker_set_state_never_takes_blocked_to_done(tmp_path: Path, repos: Repos) -> None:
    """What reconcile, ``torca review`` and the batch step call after an older look."""
    run = RealPass(tmp_path, repos, MergedPulls({}))
    run.rebuild_ended_no_changes()
    with pytest.raises(TrackerError):
        run.real.set_state(run.ref, ItemState.DONE, "pull request merged")
    assert run.item().state is ItemState.BLOCKED


# ------------------------------- LANDED-RECHECK: a retry, a later merge, an older branch (#3700)

INSTALL = "test"


def _key(run: int, tid: str = "7") -> str:
    return job_key(INSTALL, "tickets", tid, run)


def _rebuild(run: Pass, rebuild_run: int, branch: str, pr_url: str | None = None) -> None:
    run.store.append_event(
        "landing.rebuild",
        dedup_key=f"landing.rebuild:7:{rebuild_run}",
        ticket_id=7,
        data={"run": rebuild_run, "pr_url": pr_url, "previous_attempt": {"branch": branch}},
    )


def _finished(
    run: Pass,
    n: int,
    outcome: str,
    *,
    requeue: bool = False,
    branch: str | None = None,
    pr_url: str | None = None,
    tid: str = "7",
) -> None:
    run.store.append_event(
        "job.finished",
        dedup_key=f"finished:{_key(n, tid)}",
        ticket_id=int(tid),
        job_key=_key(n, tid),
        data={"outcome": outcome, "requeue": requeue, "branch": branch, "pr_url": pr_url},
    )


def _claimed(run: Pass, n: int, claim_id: str) -> None:
    run.store.append_event(
        "item.claimed",
        dedup_key=f"item.claimed:{_key(n)}",
        ticket_id=7,
        job_key=_key(n),
        data={"claim_id": claim_id, "run": n, "project": "app"},
    )


def _set(run: Pass, state: ItemState, runs: int) -> None:
    run.tracker.items = [run.tracker.items[0].model_copy(update={"state": state, "runs": runs})]


def test_retry_by_torca_is_followed_to_its_last_run(tmp_path: Path, repos: Repos) -> None:
    """Gap 1: run 2 (the rebuild) ended with infra_failure and torca queued run 3 itself."""
    repos.result({"a.txt": "mine\n"})
    squash = repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _rebuild(run, 2, BRANCH)
    _finished(run, 2, "infra_failure", requeue=True)
    _set(run, ItemState.RETRY, 2)
    run.run()  # torca's next run is not claimed yet: wait
    assert run.events("landing.landed_checked") == []
    _claimed(run, 3, f"requeue:{_key(2)}")
    _set(run, ItemState.RUNNING, 3)
    run.run()  # run 3 is running: wait
    assert run.events("landing.landed_checked") == []
    _finished(run, 3, "no_changes")
    _set(run, ItemState.BLOCKED, 3)
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {squash}")]
    assert [(e["run"], e["last_run"]) for e in run.events("landing.landed_checked")] == [(2, 3)]


def test_real_tracker_retry_is_followed_without_its_claimed_event(
    tmp_path: Path, repos: Repos
) -> None:
    """``item.claimed`` is written after the job was submitted (never, when Prefect is down): the
    claim itself must be enough, while run 3 is claimed and after it ended."""
    repos.result({"a.txt": "mine\n"})
    commit = repos.move_base({"a.txt": "mine\n"})
    run = RealPass(tmp_path, repos, MergedPulls({}))
    tid = str(run.tid)
    claim = run._claim(1)
    run.real.set_state(run.ref, ItemState.IN_REVIEW, "run r1: success")
    run.real.release(run.ref, claim, "ready", "run r1: success", "attempt")
    run.real.set_state(run.ref, ItemState.BLOCKED, "rebuild")
    run.real.requeue(run.ref)
    run.store.append_event(
        "landing.rebuild",
        dedup_key=f"landing.rebuild:{tid}:2",
        ticket_id=run.tid,
        data={"run": 2, "pr_url": PR_URL, "previous_attempt": {"branch": BRANCH}},
    )
    claim = run._claim(2)
    _finished(run, 2, "infra_failure", requeue=True, tid=tid)
    run.real.release(run.ref, claim, "retry", "run r2: infra_failure", "infra")
    claim = f"requeue:{_key(2, tid)}"
    assert run.real.claim(run.item(), claim, 3).ok
    run.run()
    assert run.events("landing.landed_checked") == []

    run.real.set_state(run.ref, ItemState.RUNNING, "run r3 accepted")
    _finished(run, 3, "no_changes", tid=tid)
    run.real.release(run.ref, claim, "blocked", "run r3: no_changes", "attempt")
    run.run()
    assert run.item().state is ItemState.DONE
    assert [e["ref"] for e in run.events("landing.landed")] == [commit]


def test_retry_after_a_persons_requeue_is_left_alone(tmp_path: Path, repos: Repos) -> None:
    """Run 3 was claimed by intake (a person's requeue with new instructions), not by torca's
    retry of run 2: its no_changes is not the rebuild's outcome."""
    repos.result({"a.txt": "mine\n"})
    repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _rebuild(run, 2, BRANCH)
    _finished(run, 2, "infra_failure", requeue=True)
    _claimed(run, 3, "0123456789abcdef0123456789abcdef")
    _finished(run, 3, "no_changes")
    _set(run, ItemState.BLOCKED, 3)
    run.run()
    run.run()
    assert run.tracker.states == []
    assert run.tracker.comments == {}
    assert [e["skipped"] for e in run.events("landing.landed_checked")] == [
        "the rebuild did not end with no_changes"  # run 2's own outcome: the chain ends there
    ]


def _push(repos: Repos, branch: str, files: dict[str, str]) -> None:
    git(repos.work, "checkout", "-q", "-B", branch, "main")
    repos.commit(files)
    git(repos.work, "push", "-q", str(repos.entry), f"HEAD:refs/heads/{branch}")
    git(repos.work, "checkout", "-q", "main")


B1, B2 = "torca/7-fix-it/r1", "torca/7-fix-it/r2"


def _older_branch_history(run: Pass) -> None:
    """Run 1 left B1, run 2 left B2, run 3 rebuilt B2 and ended with no_changes."""
    _finished(run, 1, "success", branch=B1)
    _finished(run, 2, "success", branch=B2)
    _rebuild(run, 3, B2)
    _finished(run, 3, "no_changes")
    _set(run, ItemState.BLOCKED, 3)


def test_older_branch_is_checked_newest_first(tmp_path: Path, repos: Repos) -> None:
    """Gap 3: the work landed through run 1's branch, not through the rebuilt run 2's."""
    _push(repos, B1, {"a.txt": "mine\n"})
    _push(repos, B2, {"a.txt": "mine, rebuilt\n"})
    squash = repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _older_branch_history(run)
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {squash}")]
    assert [e["branch"] for e in run.events("landing.landed")] == [B1]


def test_no_proof_on_any_branch_stays_blocked(tmp_path: Path, repos: Repos) -> None:
    _push(repos, B1, {"a.txt": "mine\n"})
    _push(repos, B2, {"a.txt": "mine, rebuilt\n"})
    repos.move_base({"b.txt": "other\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _older_branch_history(run)
    run.run()
    run.run()
    assert run.tracker.states == []
    assert list(run.tracker.comments) == [f"landing.landed_checked:{B2}"]
    assert [e["checked"] for e in run.events("landing.landed_checked")] == [[B2, B1]]


class Forge:
    """A github-like forge read through the pass's open-pull snapshot; counts every call."""

    def __init__(self) -> None:
        self.open = [PR_URL]
        self.merged: dict[str, str] = {}  # branch -> merge commit
        self.down = False  # GitHub's limit is used up, or it is unreachable
        self.calls: list[str] = []

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        self.calls.append("open_pulls")
        pulls = [OpenPull(number=12, url=u, head=BRANCH, base="main") for u in self.open]
        return OpenPulls(pulls=pulls, base_heads={"main": "b" * 40})

    def base_head(self, repo: RepoRef, base: str) -> str:
        self.calls.append("base_head")
        return "b" * 40

    def merge_check(
        self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None
    ) -> MergeCheck:
        self.calls.append("merge_check")
        return MergeCheck.conflict()

    def landed(self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None) -> Landed:
        self.calls.append(f"landed {head}")
        if self.down:
            raise PublisherUnavailable("rate limited")
        if head in self.merged:
            return Landed.yes(self.merged[head], "merged")
        return Landed.no("not in the base")

    def landed_commit(self, repo: RepoRef, sha: str, base: str) -> Landed:
        self.calls.append("landed_commit")
        return Landed.no("no")

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        self.calls.append("close_landed")


def _github_blocked(tmp_path: Path) -> tuple[Pass, Forge]:
    forge = Forge()
    run = Pass(tmp_path, GITHUB_CONFIG, [_blocked_item("web")], publisher=forge)
    run.snapshots = forge
    _rebuild(run, 2, BRANCH, PR_URL)
    _finished(run, 2, "no_changes")
    return run, forge


def _quiet(run: Pass, forge: Forge) -> None:
    """Two more passes: no forge call and no new event."""
    events, calls = run.store.list_events(), list(forge.calls)
    run.run()
    run.run()
    assert forge.calls == calls
    assert run.store.list_events() == events


def test_merged_later_is_checked_again_once_the_pull_request_left(tmp_path: Path) -> None:
    """Gap 2: no proof while the old pull request is open; it is merged later."""
    run, forge = _github_blocked(tmp_path)
    run.run()
    assert run.tracker.states == []
    assert [e.get("watch") for e in run.events("landing.landed_checked")] == [[PR_URL]]
    forge.calls.clear()
    run.run()  # still open: only the pass's one snapshot read, no event
    assert forge.calls == ["open_pulls"]
    assert len(run.events("landing.landed_checked")) == 1

    forge.open, forge.merged = [], {BRANCH: "c" * 40}
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {'c' * 40}")]
    assert len(run.tracker.comments) == 2  # the note once, then "Already in the base branch"
    _set(run, ItemState.DONE, 2)
    _quiet(run, forge)


def test_unread_open_pulls_do_not_count_as_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, forge = _github_blocked(tmp_path)
    run.run()
    forge.calls.clear()

    def refused(repo: RepoRef) -> OpenPulls:
        raise PublisherUnavailable("rate limited")

    with monkeypatch.context() as patch:
        patch.setattr(forge, "open_pulls", refused)
        run.run()
    assert forge.calls == []
    assert len(run.events("landing.landed_checked")) == 1

    forge.open, forge.merged = [], {BRANCH: "c" * 40}
    run.run()  # still watched
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {'c' * 40}")]


def test_forge_down_at_the_recheck_is_asked_again(tmp_path: Path) -> None:
    """No answer is not "no proof": the one check after the merge must not be lost."""
    run, forge = _github_blocked(tmp_path)
    run.run()
    forge.open, forge.merged, forge.down = [], {BRANCH: "c" * 40}, True
    with pytest.raises(RuntimeError, match="rate limited"):
        run.run()
    assert run.tracker.states == []
    assert len(run.events("landing.landed_checked")) == 1

    forge.down = False
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {'c' * 40}")]


def test_forge_down_during_a_conflict_check_starts_no_rebuild(tmp_path: Path) -> None:
    forge = Forge()
    forge.down = True
    run = Pass(tmp_path, GITHUB_CONFIG, [item("web", pr_url=PR_URL)], publisher=forge)
    with pytest.raises(RuntimeError, match="rate limited"):
        run.run()
    assert run.events("landing.conflict") == []
    forge.down = False
    run.run()
    assert len(run.events("landing.conflict")) == 1


@pytest.mark.parametrize(
    "answer",
    [
        {"side_effect": httpx.ConnectError("down")},
        {"return_value": httpx.Response(429, json={"message": "rate limit"})},
    ],
    ids=["unreachable", "rate-limit"],
)
def test_github_that_cannot_answer_now_is_raised(tmp_path: Path, answer: dict[str, Any]) -> None:
    pub = _github(tmp_path)
    repo = RepoRef(url="https://github.com/example-org/web.git", base_branch="main")
    with respx.mock() as router:
        router.get(url__startswith=API).mock(**answer)
        with pytest.raises(PublisherUnavailable):
            pub.landed(repo, BRANCH, "main", pr_url=PR_URL)
        with pytest.raises(PublisherUnavailable):
            pub.landed_commit(repo, "d" * 40, "main")


def test_closed_without_merge_is_settled_for_good(tmp_path: Path) -> None:
    run, forge = _github_blocked(tmp_path)
    run.run()
    forge.open = []  # closed, never merged
    run.run()
    assert run.tracker.states == []
    assert [e.get("recheck") for e in run.events("landing.landed_checked")] == [True, None]
    assert len(run.tracker.comments) == 1  # the note is not written again
    _quiet(run, forge)


def test_old_history_of_a_retry_is_repaired_once(tmp_path: Path, repos: Repos) -> None:
    """What the old version wrote for gap 1: run 2 settled although torca retried it."""
    repos.result({"a.txt": "mine\n"})
    squash = repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _rebuild(run, 2, BRANCH)
    _finished(run, 2, "infra_failure", requeue=True)
    run.store.append_event(
        "landing.landed_checked",
        dedup_key="landing.landed_checked:7:2",
        ticket_id=7,
        data={"run": 2, "skipped": "the rebuild did not end with no_changes"},
    )
    _claimed(run, 3, f"requeue:{_key(2)}")
    _finished(run, 3, "no_changes")
    _set(run, ItemState.BLOCKED, 3)
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {squash}")]
    _set(run, ItemState.DONE, 3)
    events = run.store.list_events()
    run.run()
    run.run()
    assert run.store.list_events() == events


def test_old_history_of_an_older_branch_is_repaired_once(tmp_path: Path, repos: Repos) -> None:
    _push(repos, B1, {"a.txt": "mine\n"})
    _push(repos, B2, {"a.txt": "mine, rebuilt\n"})
    squash = repos.move_base({"a.txt": "mine\n"})
    run = Pass(tmp_path, repos.config, [_blocked_item("app")], code_store=repos.code)
    _older_branch_history(run)
    run.store.append_event(
        "landing.landed_checked",
        dedup_key="landing.landed_checked:7:3",
        ticket_id=7,
        data={"run": 3, "branch": B2, "base": "x"},
    )
    run.tracker.comments[f"landing.landed_checked:{B2}"] = "the old note"
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {squash}")]
    assert run.tracker.comments[f"landing.landed_checked:{B2}"] == "the old note"


def test_old_histories_are_repaired_over_several_passes(tmp_path: Path, repos: Repos) -> None:
    run = Pass(tmp_path, repos.config, [], code_store=repos.code)
    gets: list[str] = []
    run.tracker.get = lambda ref: gets.append(ref.id)  # type: ignore[method-assign]
    count = landing_detect.REPAIRS_PER_PASS + 2
    for tid in range(1, count + 1):
        run.store.append_event(
            "landing.rebuild",
            dedup_key=f"landing.rebuild:{tid}:2",
            ticket_id=tid,
            data={"run": 2, "previous_attempt": {"branch": BRANCH}},
        )
        _finished(run, 2, "task_failed", tid=str(tid))
        run.store.append_event(
            "landing.landed_checked",
            dedup_key=f"landing.landed_checked:{tid}:2",
            ticket_id=tid,
            data={"run": 2, "skipped": "the rebuild did not end with no_changes"},
        )

    def repaired() -> int:
        return sum(1 for e in run.events("landing.landed_checked") if e.get("v"))

    run.run()
    assert repaired() == landing_detect.REPAIRS_PER_PASS
    run.run()
    assert repaired() == count
    run.run()
    assert repaired() == count
    assert gets == []  # an outcome other than no_changes costs no tracker call


def test_repair_of_an_unreadable_project_does_not_hold_up_the_others(
    tmp_path: Path, repos: Repos
) -> None:
    count = landing_detect.REPAIRS_PER_PASS
    gone = f"file://{tmp_path / 'gone.git'}"

    def config(bad_repo: str) -> TorcaConfig:
        return with_legacy_repos(
            TorcaConfig.model_validate(
                {
                    "publishers": {"store": {"type": "github"}},
                    "projects": {
                        "app": {"repo": f"file://{repos.origin}", "publisher": "store"},
                        "bad": {"repo": bad_repo, "publisher": "store"},
                    },
                }
            ),
            "store",
        )

    run = Pass(tmp_path, config(gone), [], code_store=repos.code)
    items = []
    for tid in range(1, count + 2):
        project = "bad" if tid <= count else "app"
        items.append(
            _blocked_item(project).model_copy(
                update={"ref": ItemRef(tracker="tickets", id=str(tid))}
            )
        )
        run.store.append_event(
            "landing.rebuild",
            dedup_key=f"landing.rebuild:{tid}:2",
            ticket_id=tid,
            data={"run": 2, "previous_attempt": {"branch": BRANCH}},
        )
        _finished(run, 2, "no_changes", tid=str(tid))
        run.store.append_event(
            "landing.landed_checked",
            dedup_key=f"landing.landed_checked:{tid}:2",
            ticket_id=tid,
            data={"run": 2, "branch": BRANCH, "base": "x"},
        )
    run.tracker.items = items

    def repaired() -> list[int]:
        return sorted(
            e.ticket_id
            for e in run.store.list_events()
            if e.type == "landing.landed_checked" and e.data.get("v") and e.ticket_id is not None
        )

    with pytest.raises(RuntimeError, match="base of bad"):
        run.run()
    assert repaired() == [count + 1]  # the five of the unreadable project did not take the places
    before = len(run.store.list_events())
    with pytest.raises(RuntimeError, match="base of bad"):
        run.run()
    assert len(run.store.list_events()) == before  # a put-off repair writes nothing
    run.deps.config = config(f"file://{repos.origin}")  # the project can be read again
    run.run()
    assert repaired() == list(range(1, count + 2))


# ------------------------- LANDED-WHILE-READY: the old pull request of a waiting rebuild merged


class ReadyPass(Pass):
    """A github project with the real tracker: run 1 left ``BRANCH`` in review with PR_URL, then
    a conflict queued the rebuild run 2 (``landing.rebuild``) and the ticket waits ``ready``."""

    def __init__(self, tmp_path: Path) -> None:
        self.forge = Forge()
        super().__init__(tmp_path, GITHUB_CONFIG, [], publisher=self.forge)
        self.snapshots = self.forge
        self.real = TicketsTracker(store=self.store)
        self.deps.tracker = self.real
        ticket, _ = self.store.add_ticket(project="web", title="fix it", created_by="test")
        self.tid = ticket.id
        self.ref = ItemRef(tracker="tickets", id=str(ticket.id))
        waiting, _ = self.store.add_ticket(
            project="web", title="after it", created_by="test", after=[ticket.id]
        )
        self.waiting = waiting.id
        claim = "claim-1"
        assert self.real.claim(self.item(), claim, 1).ok
        self.real.set_state(self.ref, ItemState.RUNNING, "run r1 accepted")
        self.real.set_state(self.ref, ItemState.IN_REVIEW, "run r1: success")
        self.real.release(self.ref, claim, "ready", "run r1: success", "attempt")
        self.real.link_pr(self.ref, PR_URL)
        prev = {"branch": BRANCH, "base": "x", "paths": ["a.txt"]}
        self.store.append_event(
            "landing.rebuild",
            dedup_key=f"landing.rebuild:{self.tid}:2",
            ticket_id=self.tid,
            data={"run": 2, "pr_url": PR_URL, "previous_attempt": prev},
        )
        self.real.requeue(
            self.ref, note="landing: rebuild as run r2", once=NextRun(run=2, previous_attempt=prev)
        )
        assert (self.item().state, self.item().runs) == (ItemState.READY, 1)

    def item(self) -> WorkItem:
        found = self.real.get(self.ref)
        assert found is not None
        return found

    def ready_ids(self) -> list[str]:
        return [i.ref.id for i in self.real.list_ready(10)]

    def merge(self) -> None:
        """A person resolved the conflict and merged the old pull request."""
        self.forge.open, self.forge.merged = [], {BRANCH: "c" * 40}

    def quiet(self, *calls: str) -> None:
        """Two more passes: only ``calls`` to the forge, no new event, the ticket unchanged."""
        events, history, state = self.store.list_events(), self.history(), self.item()
        self.forge.calls.clear()
        self.run()
        self.run()
        assert self.forge.calls == [*calls, *calls]
        assert self.store.list_events() == events
        assert self.history() == history
        assert self.item() == state

    def history(self) -> list[tuple[str, str, Any]]:
        return [(e.kind, e.body, e.data.get("to")) for e in self.store.ticket_events(self.tid)]


def test_ready_rebuild_whose_old_pull_request_was_merged_is_done(tmp_path: Path) -> None:
    run = ReadyPass(tmp_path)
    assert str(run.waiting) not in run.ready_ids()
    run.merge()

    run.run()

    item = run.item()
    assert (item.state, item.runs) == (ItemState.DONE, 1)  # the rebuild run never started
    assert [e["ref"] for e in run.events("landing.landed")] == ["c" * 40]
    assert [c for k, c, _ in run.history() if k == "comment" and "Already in the base" in c]
    assert run.history()[-2][1:] == (f"landed elsewhere: {'c' * 40}", "done")
    assert str(run.waiting) in run.ready_ids()  # `after` it: may start now
    assert str(run.tid) not in run.ready_ids()
    assert [e.get("landed") for e in run.events("landing.ready_checked")] == ["c" * 40]
    run.quiet()  # settled: no call at all


def test_ready_rebuild_with_open_pull_request_costs_no_call(tmp_path: Path) -> None:
    run = ReadyPass(tmp_path)
    run.run()
    assert run.forge.calls == ["open_pulls"]  # the pass's snapshot only
    assert run.events("landing.ready_checked") == []
    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    run.quiet("open_pulls")  # still open: the snapshot read only

    run.merge()  # merged later: noticed while the ticket still waits
    run.run()
    assert run.item().state is ItemState.DONE


def test_ready_rebuild_closed_without_merge_goes_on_and_is_not_asked_again(
    tmp_path: Path,
) -> None:
    run = ReadyPass(tmp_path)
    run.forge.open = []  # closed, never merged
    run.run()
    assert run.forge.calls == ["open_pulls", f"landed {BRANCH}"]
    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    assert run.events("landing.landed") == []
    assert [e.get("landed", "-") for e in run.events("landing.ready_checked")] == [None]
    assert str(run.tid) in run.ready_ids()  # the rebuild goes on
    run.quiet()  # settled: no call at all


def test_ready_rebuild_with_failed_snapshot_is_not_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = ReadyPass(tmp_path)
    run.merge()

    def refused(repo: RepoRef) -> OpenPulls:
        raise PublisherError("page 2 of the open pull requests could not be read")

    with monkeypatch.context() as patch:
        patch.setattr(run.forge, "open_pulls", refused)
        run.run()
    assert run.forge.calls == []
    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    assert run.events("landing.ready_checked") == []
    assert run.events("landing.landed") == []

    run.run()  # read again next pass
    assert run.item().state is ItemState.DONE


def test_ready_rebuild_claimed_while_the_proof_is_read_is_left_alone(tmp_path: Path) -> None:
    run = ReadyPass(tmp_path)
    run.merge()

    def claim_meanwhile(repo: RepoRef, pr_url: str, ref: str) -> None:
        assert run.real.claim(run.item(), "intake-2", 2).ok  # intake wins the race

    run.forge.close_landed = claim_meanwhile  # type: ignore[method-assign]
    run.run()

    item = run.item()
    assert (item.state, item.runs, item.extra["claim_id"]) == (ItemState.CLAIMED, 2, "intake-2")
    assert not [c for k, c, _ in run.history() if k == "comment" and "Already in the base" in c]
    run.run()  # the claimed run goes on: settled, left alone
    assert (run.item().state, run.item().runs) == (ItemState.CLAIMED, 2)
    assert [e.get("skipped") for e in run.events("landing.ready_checked")] == [
        "the rebuild run was claimed"
    ]


@pytest.mark.parametrize("how", ["cancel and requeue", "reset", "held"])
def test_ready_rebuild_requeued_by_a_person_is_left_alone(tmp_path: Path, how: str) -> None:
    run = ReadyPass(tmp_path)
    if how == "cancel and requeue":
        run.real.cancel(run.ref, "not now")
        run.real.requeue(run.ref, note="wanted after all")
    elif how == "reset":
        run.real.requeue(run.ref, reset=True, note="wanted")
    else:
        run.real.set_state(run.ref, ItemState.HELD, "hold")
        run.real.set_state(run.ref, ItemState.READY, "approve")
    run.merge()

    run.run()

    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    assert run.events("landing.landed") == []
    assert run.forge.calls == []  # not even the snapshot: the ticket is not watched
    assert [e.get("skipped") for e in run.events("landing.ready_checked")] == [
        "the ticket moved on"
    ]


def test_ready_rebuild_cancelled_and_requeued_while_the_proof_is_read_is_left_alone(
    tmp_path: Path,
) -> None:
    run = ReadyPass(tmp_path)
    run.merge()

    def requeued_meanwhile(repo: RepoRef, pr_url: str, ref: str) -> None:
        run.real.cancel(run.ref, "not now")
        run.real.requeue(run.ref, note="wanted after all")

    run.forge.close_landed = requeued_meanwhile  # type: ignore[method-assign]
    run.run()
    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    run.forge.close_landed = lambda *a: None  # type: ignore[method-assign]
    run.run()
    assert (run.item().state, run.item().runs) == (ItemState.READY, 1)
    assert not [c for k, c, _ in run.history() if k == "comment" and "Already in the base" in c]


def test_the_watch_reads_the_base_of_the_ticket_not_the_projects(tmp_path: Path) -> None:
    """LEAN-TICKET-BASE: two tickets on different bases of one repository do not share a base."""
    pub = _github(tmp_path)
    on_release = item("web", pr_url=PR_URL).model_copy(
        update={"base": "release/2", "base_source": "ticket"}
    )
    run = Pass(tmp_path, GITHUB_CONFIG, [on_release], publisher=pub)
    with respx.mock(assert_all_called=False) as router:
        main = router.get(f"{API}/repos/example-org/web/git/ref/heads/main").mock(
            return_value=httpx.Response(200, json={"object": {"sha": "a" * 40}})
        )
        release = router.get(f"{API}/repos/example-org/web/git/ref/heads/release/2").mock(
            return_value=httpx.Response(200, json={"object": {"sha": "d" * 40}})
        )
        router.get(f"{API}/repos/example-org/web/pulls/12").mock(
            return_value=httpx.Response(
                200, json={"state": "open", "mergeable": True, "mergeable_state": "clean"}
            )
        )
        run.run()
        assert main.call_count == 0
        assert release.call_count >= 1
    assert run.events("landing.checked") == [
        {"branch": BRANCH, "base": "d" * 40, "result": "clean"}
    ]


# ---------------------------------- a rebuild whose old pull request was merged meanwhile (7382)

NEW_PR = "https://github.com/example-org/web/pull/13"
NEW_BRANCH = "torca/7-fix-it/r2"
NEW_COMMIT = "e" * 40


class DupForge(Forge):
    """The old pull request (``PR_URL``) and the rebuild's (``NEW_PR``) on a github-like forge."""

    def __init__(self) -> None:
        super().__init__()
        self.open = [PR_URL, NEW_PR]
        self.merged_prs: dict[str, str] = {}  # pull request -> merge commit
        self.touched = False
        self.closed: list[tuple[str, str]] = []

    def merge_check(
        self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None
    ) -> MergeCheck:
        self.calls.append("merge_check")
        return MergeCheck.clean()

    def merged_pull(self, repo: RepoRef, pr_url: str) -> Any:
        from torca.forges import MergedPull

        self.calls.append(f"merged_pull {pr_url}")
        sha = self.merged_prs.get(pr_url)
        return None if sha is None else MergedPull(base="main", sha=sha)

    def pull_touched(self, repo: RepoRef, pr_url: str, head_sha: str) -> bool:
        self.calls.append(f"pull_touched {pr_url}")
        assert head_sha == NEW_COMMIT
        return self.touched

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        self.calls.append("close_landed")
        self.closed.append((pr_url, ref))


def _success(run: Pass) -> None:
    run.store.append_event(
        "job.finished",
        dedup_key=f"finished:{_key(2, '7')}",
        ticket_id=7,
        job_key=_key(2, "7"),
        data={
            "outcome": "success",
            "requeue": False,
            "branch": NEW_BRANCH,
            "pr_url": NEW_PR,
            "commit": NEW_COMMIT,
        },
    )


def _dup(tmp_path: Path, *, ended: bool = True) -> tuple[Pass, DupForge]:
    forge = DupForge()
    review = item("web").model_copy(
        update={"runs": 2, "extra": {"branch": NEW_BRANCH, "pr_url": NEW_PR}}
    )
    run = Pass(tmp_path, GITHUB_CONFIG, [review], publisher=forge)
    run.snapshots = forge
    _rebuild(run, 2, BRANCH, PR_URL)
    if ended:
        _success(run)
    return run, forge


def test_old_pull_request_merged_while_the_rebuild_ran_makes_the_ticket_done(
    tmp_path: Path,
) -> None:
    run, forge = _dup(tmp_path)
    forge.open, forge.merged_prs = [NEW_PR], {PR_URL: "c" * 40}
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {PR_URL}")]
    assert forge.closed == [(NEW_PR, PR_URL)]
    assert forge.calls.count(f"merged_pull {PR_URL}") == 1


def test_old_pull_request_merged_after_the_rebuild_ended(tmp_path: Path) -> None:
    run, forge = _dup(tmp_path)
    run.run()
    assert run.tracker.states == []
    assert [e.get("watch") for e in run.events("landing.landed_checked")] == [[PR_URL]]
    forge.calls.clear()
    run.run()  # still open: the pass's snapshot only
    assert forge.calls == ["open_pulls"]
    forge.open, forge.merged_prs = [NEW_PR], {PR_URL: "c" * 40}
    run.run()
    assert run.tracker.states == [("7", ItemState.DONE, f"landed elsewhere: {PR_URL}")]
    assert forge.closed == [(NEW_PR, PR_URL)]


def test_old_pull_request_closed_without_a_merge_changes_nothing(tmp_path: Path) -> None:
    run, forge = _dup(tmp_path)
    run.run()
    forge.open = [NEW_PR]
    run.run()
    assert run.tracker.states == []
    assert forge.closed == []
    calls = list(forge.calls)
    run.run()
    run.run()
    assert [c for c in forge.calls[len(calls) :] if c.startswith("merged_pull")] == []


def test_old_pull_request_still_open_changes_nothing(tmp_path: Path) -> None:
    run, forge = _dup(tmp_path)
    run.run()
    run.run()
    assert run.tracker.states == []
    assert forge.closed == []
    assert not [c for c in forge.calls if c.startswith("merged_pull")]


def test_merged_new_pull_request_is_left_to_the_person(tmp_path: Path) -> None:
    run, forge = _dup(tmp_path)
    run.tracker.items[0] = run.tracker.items[0].model_copy(update={"state": ItemState.DONE})
    forge.open, forge.merged_prs = [], {PR_URL: "c" * 40}
    run.run()
    assert run.tracker.states == []
    assert forge.closed == []


def test_new_pull_request_with_a_persons_work_stays_open_with_one_comment(
    tmp_path: Path,
) -> None:
    run, forge = _dup(tmp_path)
    forge.open, forge.merged_prs, forge.touched = [NEW_PR], {PR_URL: "c" * 40}, True
    run.run()
    run.run()
    run.run()
    assert run.tracker.states == []
    assert forge.closed == []
    assert len(run.tracker.comments) == 1
    body = next(iter(run.tracker.comments.values()))
    assert PR_URL in body
    assert NEW_PR in body
    assert forge.calls.count(f"pull_touched {NEW_PR}") == 1


@pytest.mark.parametrize("method", ["merged_pull", "pull_touched"])
def test_a_refused_read_is_settled_and_an_outage_is_asked_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    run, forge = _dup(tmp_path)
    forge.open, forge.merged_prs = [NEW_PR], {PR_URL: "c" * 40}
    asked: list[str] = []
    error: list[Exception] = [PublisherUnavailable("502"), PublisherError("404 not found")]

    def fail(*args: object) -> None:
        asked.append(method)
        raise error[0]

    monkeypatch.setattr(forge, method, fail)
    with pytest.raises((RuntimeError, PublisherUnavailable)):
        run.run()
    assert run.events("landing.landed_checked") == []
    error.pop(0)
    run.run()  # refused for good: settled, the step does not fail
    run.run()
    assert len(asked) == 2
    assert "could not be read" in str(run.events("landing.landed_checked")[-1]["skipped"])
    assert run.tracker.states == []
    assert forge.closed == []


def test_forge_calls_do_not_grow_with_the_number_of_duplicate_tickets(tmp_path: Path) -> None:
    def calls(count: int) -> list[str]:
        forge = DupForge()
        items: list[WorkItem] = []
        (tmp_path / str(count)).mkdir()
        run = Pass(tmp_path / str(count), GITHUB_CONFIG, items, publisher=forge)
        run.snapshots = forge
        for n in range(count):
            tid = str(10 + n)
            items.append(
                item("web").model_copy(
                    update={
                        "ref": ItemRef(tracker="tickets", id=tid),
                        "runs": 2,
                        "extra": {"branch": f"b{n}", "pr_url": f"{NEW_PR}{n}"},
                    }
                )
            )
            run.store.append_event(
                "landing.rebuild",
                dedup_key=f"landing.rebuild:{tid}:2",
                ticket_id=int(tid),
                data={"run": 2, "pr_url": f"{PR_URL}{n}", "previous_attempt": {"branch": "o"}},
            )
            run.store.append_event(
                "job.finished",
                dedup_key=f"finished:{_key(2, tid)}",
                ticket_id=int(tid),
                job_key=_key(2, tid),
                data={
                    "outcome": "success",
                    "requeue": False,
                    "branch": f"b{n}",
                    "pr_url": f"{NEW_PR}{n}",
                    "commit": NEW_COMMIT,
                },
            )
            forge.open += [f"{PR_URL}{n}", f"{NEW_PR}{n}"]
        run.run()  # settles each: still open, watched
        forge.calls.clear()
        run.run()
        run.run()
        return forge.calls

    assert calls(1) == calls(4) == ["open_pulls", "open_pulls"]


@pytest.mark.parametrize(
    ("head", "reviews", "touched"),
    [(NEW_COMMIT, [], False), ("f" * 40, [], True), (NEW_COMMIT, [{"id": 1}], True)],
)
def test_github_pull_touched_by_a_push_or_a_review(
    tmp_path: Path, head: str, reviews: list[dict[str, int]], touched: bool
) -> None:
    repo = RepoRef(url="example-org/web", base_branch="main")
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{API}/repos/example-org/web/pulls/13").mock(
            return_value=httpx.Response(200, json={"head": {"sha": head}})
        )
        router.get(f"{API}/repos/example-org/web/pulls/13/reviews").mock(
            return_value=httpx.Response(200, json=reviews)
        )
        assert _github(tmp_path).pull_touched(repo, NEW_PR, NEW_COMMIT) is touched
