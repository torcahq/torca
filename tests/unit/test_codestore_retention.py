"""Pruning old result branches from torca repos (M2-E6-S6b), against real git repositories."""

from __future__ import annotations

import dataclasses
import os
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca.codestore import CodeStore
from torca.codestore_retention import prune, prune_entry, prune_plan
from torca.config.schema import ProjectConfig
from torca.model import ItemState
from torca.store import Store, Ticket

GIT = shutil.which("git") or "git"
pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
OLD = NOW - timedelta(days=40)
RECENT = NOW - timedelta(days=3)
PROJECT = ProjectConfig(repo="example-org/app", publisher="store")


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


class Env:
    """An entry ``app`` with ``main`` from an origin, a work clone to push result branches from
    and a ticket store."""

    def __init__(self, tmp_path: Path) -> None:
        origin = tmp_path / "origin.git"
        self.work = tmp_path / "work"
        git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
        git(tmp_path, "clone", "-q", str(origin), str(self.work))
        git(self.work, "checkout", "-q", "-b", "main")
        git(self.work, "commit", "-q", "--allow-empty", "-m", "first")
        git(self.work, "push", "-q", "origin", "main")
        self.code = CodeStore(tmp_path / "repos", installation="test")
        self.entry = self.code.ensure_entry("app", f"file://{origin}")
        self.code.refresh_base("app", "main")
        self.tickets = Store(tmp_path / "torca.db")

    def push(self, branch: str) -> str:
        """Push a new commit on ``branch`` into the entry, as a worker does; return it."""
        git(self.work, "checkout", "-q", "-B", branch, "main")
        if git(self.work, "ls-remote", str(self.entry), f"refs/heads/{branch}"):
            git(self.work, "fetch", "-q", str(self.entry), f"refs/heads/{branch}")
            git(self.work, "reset", "-q", "--hard", "FETCH_HEAD")
        git(self.work, "commit", "-q", "--allow-empty", "-m", f"work on {branch}")
        git(self.work, "push", "-q", str(self.entry), f"HEAD:refs/heads/{branch}")
        return git(self.work, "rev-parse", "HEAD")

    def ticket(
        self, state: ItemState, updated: datetime, *, branch: str | None = None, run: int = 1
    ) -> Ticket:
        """A ticket of ``app`` in ``state``; its result branch ``torca/<id>-fix-it/r<run>``."""
        added, _ = self.tickets.add_ticket(project="app", title="fix it", created_by="test")
        branch = branch or f"torca/{added.id}-fix-it/r{run}"
        return dataclasses.replace(added, state=state, updated_at=updated, branch=branch)

    def branches(self) -> set[str]:
        return set(self.code.result_branches("app", "torca"))

    def plan(self, tickets: list[Ticket], keep_days: int = 30) -> list[str]:
        return prune_plan(self.code, "app", PROJECT, NOW, keep_days, tickets=tickets)

    def run(self, tickets: list[Ticket], keep_days: int = 30) -> list[str]:
        result = prune_entry(
            self.code, "app", PROJECT, NOW, keep_days, tickets=tickets, dry_run=False
        )
        assert result.changed == {}
        return result.pruned


@pytest.fixture
def env(tmp_path: Path) -> Env:
    return Env(tmp_path)


def test_done_old_pruned(env: Env) -> None:
    done = env.ticket(ItemState.DONE, OLD)
    cancelled = env.ticket(ItemState.CANCELLED, OLD)
    for t in (done, cancelled):
        assert t.branch
        env.push(t.branch)
    env.push("torca/999-no-such-ticket/r1")

    assert env.run([done, cancelled]) == sorted([done.branch or "", cancelled.branch or ""])
    assert env.branches() == {"torca/999-no-such-ticket/r1"}


def test_in_review_kept(env: Env) -> None:
    kept = [
        env.ticket(state, OLD)
        for state in ItemState
        if state not in (ItemState.DONE, ItemState.CANCELLED)
    ]
    for t in kept:
        env.push(t.branch or "")
    assert env.plan(kept) == []
    assert env.run(kept) == []
    assert env.branches() == {t.branch for t in kept}


def test_recent_done_kept(env: Env) -> None:
    recent = env.ticket(ItemState.DONE, RECENT)
    env.push(recent.branch or "")
    assert env.plan([recent]) == []
    # The same ticket with a shorter keep_days goes.
    assert env.plan([recent], keep_days=2) == [recent.branch]


def test_earlier_runs_pruned(env: Env) -> None:
    done = env.ticket(ItemState.DONE, OLD, run=2)
    # r1 had another title, so another slug; the id is what counts.
    earlier = f"torca/{done.id}-old-title/r1"
    env.push(earlier)
    env.push(done.branch or "")
    # Earlier runs of a ticket still in review stay.
    review = env.ticket(ItemState.IN_REVIEW, OLD, run=2)
    env.push(f"torca/{review.id}-fix-it/r1")
    env.push(review.branch or "")

    assert env.run([done, review]) == sorted([earlier, done.branch or ""])
    assert env.branches() == {f"torca/{review.id}-fix-it/r1", review.branch}


def test_base_never_pruned(env: Env) -> None:
    # A project whose base branch sits under the result prefix, and a batch branch: both kept,
    # even if a done ticket claims them.
    project = ProjectConfig(repo="example-org/app", publisher="store", base_branch="torca/1/r1")
    env.push("torca/1/r1")
    env.push("torca/batch/b-1")
    done = env.ticket(ItemState.DONE, OLD, branch="torca/batch/b-1")
    assert done.id == 1
    plan = prune_plan(env.code, "app", project, NOW, 30, tickets=[done])
    assert plan == []
    assert "main" in git(env.entry, "for-each-ref", "--format=%(refname:short)")
    env.run([done])
    assert git(env.entry, "rev-parse", "--verify", "-q", "refs/heads/main")


def test_keep_days_zero_off(env: Env) -> None:
    done = env.ticket(ItemState.DONE, NOW - timedelta(days=3650))
    env.push(done.branch or "")
    assert env.plan([done], keep_days=0) == []
    assert env.run([done], keep_days=0) == []
    assert env.branches() == {done.branch}


def test_cas_old_value(env: Env) -> None:
    done = env.ticket(ItemState.DONE, OLD)
    other = env.ticket(ItemState.DONE, OLD)
    seen = {b: env.push(b) for b in (done.branch or "", other.branch or "")}
    plan = env.plan([done, other])
    assert plan == sorted(seen)

    # A worker adds a commit after the plan was made: that branch is kept.
    moved = env.push(done.branch or "")
    result = prune(env.code, "app", {b: seen[b] for b in plan}, dry_run=False)
    assert result.pruned == [other.branch]
    assert list(result.changed) == [done.branch]
    assert env.code.result_branches("app", "torca") == {done.branch: moved}

    # The entry still refuses deletes by push: pruning is a local ref update and leaves the
    # receive settings and hook as they were.
    assert git(env.entry, "config", "receive.denyDeletes") == "true"
    refused = subprocess.run(  # noqa: S603 - test helper
        [GIT, "push", "-q", str(env.entry), f":refs/heads/{done.branch}"],
        cwd=env.work,
        capture_output=True,
        text=True,
        check=False,
    )
    assert refused.returncode != 0
    assert env.branches() == {done.branch}


def test_dry_run_deletes_nothing(env: Env) -> None:
    done = env.ticket(ItemState.DONE, OLD)
    env.push(done.branch or "")
    result = prune_entry(env.code, "app", PROJECT, NOW, 30, tickets=[done], dry_run=True)
    assert (result.pruned, result.dry_run) == ([done.branch], True)
    assert env.branches() == {done.branch}


def test_other_project_kept(env: Env) -> None:
    done = dataclasses.replace(env.ticket(ItemState.DONE, OLD), project="other")
    env.push(done.branch or "")
    assert env.plan([done]) == []
