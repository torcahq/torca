"""MERGER-STUCK: a merger whose passes fail says so, once, and once when it goes on again."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from tests.unit.core.test_step_merger import REPO, T0, Env, Forge, make_config, would
from torca import merger_store
from torca.cli import merger as cli
from torca.control import merger as control
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.steps import merger
from torca.forges import GuardedMerge
from torca.plugins import (
    Notification,
    OpenPulls,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PullRequestState,
)
from torca.store import DB_NAME, Store


class FlakyForge(Forge):
    """A fake forge that can fail its snapshot, or the calls about some pull requests."""

    def __init__(self) -> None:
        super().__init__()
        self.down: Exception | None = None
        self.unreadable: set[str] = set()
        """Head branches whose pull request cannot be read."""
        self.refuse: set[int] = set()
        """Pull request numbers whose merge call fails."""
        self.auth_fails_merge = False

    def open_pulls(self, repo: Any) -> OpenPulls:
        if self.down is not None:
            raise self.down
        return super().open_pulls(repo)

    def pr_state(self, repo: Any, head: str) -> PullRequestState:
        if head in self.unreadable:
            raise PublisherError(f"GitHub answered 502 for {head}")
        return super().pr_state(repo, head)

    def merge_at(self, repo: Any, pr_url: str, **kwargs: Any) -> GuardedMerge:
        if self.auth_fails_merge:
            raise PublisherAuthError("the token was rejected (401)")
        if self._by_url(pr_url).number in self.refuse:
            raise PublisherError(f"GitHub answered 500 for {pr_url}")
        return super().merge_at(repo, pr_url, **kwargs)


class StuckEnv(Env):
    forge: FlakyForge

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(tmp_path)
        self.tmp_path = tmp_path
        self.forge = FlakyForge()
        self.forge.seed_branch(REPO, "develop")
        self.notices: list[Notification] = []
        self.errors: list[str] = []

    def run(self) -> None:
        deps = SimpleNamespace(config=self.config, store=self.store, code_store=None)
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=self.clock[0],
            notice=self.notices.append,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: cast("Any", self.forge)),
        )
        try:
            merger.step(ctx)
        except merger.MergerError as exc:
            self.errors.append(str(exc))
        self.clock[0] += timedelta(minutes=1)

    def restart(self) -> None:
        """A new Bridge process on the same store."""
        self.store = Store(self.tmp_path / DB_NAME, clock=lambda: self.clock[0])

    def stuck(self) -> list[Notification]:
        return [n for n in self.notices if n.kind == "merger_stuck"]

    def lane_view(self) -> control.LaneView:
        (view,) = control.status(self.config, self.store, now=self.clock[0]).lanes
        return view


def test_66_failed_passes_give_one_notice_and_the_next_good_pass_one(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.pr(1)
    env.run()  # a good pass at 14:00
    assert env.stuck() == []
    health = merger_store.pass_health(env.store, "app")
    assert health is not None
    assert health.last_good_at == T0
    assert health.failing_since is None

    env.forge.down = PublisherError("GitHub answered 503 (token ghp_" + "a" * 36 + ")")
    for i in range(66):
        env.run()
        if i == 30:
            env.restart()  # the Bridge restarts in between: no second notice
    assert len(env.errors) == 66
    (notice,) = env.stuck()
    assert notice.severity == "error"
    assert "66" not in notice.body_md  # sent after ten minutes, not at the end
    assert "ghp_" not in notice.body_md

    view = env.lane_view()
    assert view.stuck.startswith("no pass since 14:00 (66 passes failed): ")
    assert "GitHub answered 503" in view.stuck
    assert "ghp_a" not in view.stuck
    assert view.line.startswith(f"merger app: {view.stuck} · ")
    assert cli.render_status(control.MergerStatusView(lanes=[view])).startswith(
        "merger app: no pass since 14:00 (66 passes failed)"
    )
    data = view.model_dump(mode="json")
    assert data["last_good_pass_at"].startswith("2026-12-21T14:00")
    assert data["failing_since"].startswith("2026-12-21T14:01")
    assert data["failed_passes"] == 66
    assert "GitHub answered 503" in data["failure_reason"]

    env.forge.down = None
    env.run()
    env.run()
    stuck, going = env.stuck()
    assert stuck is notice
    assert (going.severity, going.title) == ("info", "merger: app goes on again")
    assert "66 failed passes" in going.body_md

    view = env.lane_view()
    assert view.stuck == ""
    assert "no pass since" not in view.line
    data = view.model_dump(mode="json")
    assert (data["failing_since"], data["failed_passes"], data["failure_reason"]) == (None, 0, "")
    assert data["last_good_pass_at"] is not None

    # A new failure period gets its own notice.
    env.forge.down = PublisherError("GitHub answered 503")
    for _ in range(11):
        env.run()
    assert [n.severity for n in env.stuck()] == ["error", "info", "error"]


def test_no_notice_before_ten_minutes(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.run()
    env.forge.down = PublisherError("GitHub answered 503")
    for _ in range(10):
        env.run()  # failures at 14:01 … 14:10: the last one is 9 minutes after the first
    assert env.stuck() == []
    env.run()
    assert len(env.stuck()) == 1


def test_a_rate_limit_with_a_known_end_is_not_reported_before_it(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.run()
    env.forge.down = PublisherUnavailable("rate limit used up", retry_after_s=30 * 60)
    env.run()  # 14:01: the forge says 14:31
    env.forge.down = PublisherUnavailable("rate limit used up")
    for _ in range(29):
        env.run()  # until 14:30
    assert env.stuck() == []
    env.run()  # 14:31
    assert len(env.stuck()) == 1


def test_one_unreadable_pull_request_does_not_stop_the_others(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    env = StuckEnv(tmp_path)
    gone = env.pr(1, passed=False)  # waits: its verify failed
    env.run()
    # #1 leaves the open list and cannot be read; #3's merge call fails.
    pr = env.forge._by_url(env.entry(gone).pr_url)
    env.forge.close(pr.url)
    env.forge.unreadable.add(pr.head)
    first, refused, last = env.pr(2), env.pr(3), env.pr(4)
    env.forge.refuse.add(refused)
    env.run()
    env.run()
    assert env.errors == []
    assert "#1 skipped in this pass: GitHub answered 502" in caplog.text
    assert sorted(env.forge.merged()) == [first, last]
    assert env.entry(refused).state.value == "merging"  # asked again next pass
    assert env.entry(gone).state.value == "waiting"
    health = merger_store.pass_health(env.store, "app")
    assert health is not None
    assert health.failing_since is None


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_ready_one_that_could_not_be_checked_is_not_merged(tmp_path: Path, dry_run: bool) -> None:
    """Its row still says ``ready`` from the pass before, but the pull request may be closed."""
    env = StuckEnv(tmp_path)
    env.config = make_config({"dry_run": True, "batch_size": 1})
    first, second = env.pr(1), env.pr(2)
    env.run()  # one per pass: #1 was reported, #2 is ready for the next one
    assert env.entry(second).state.value == "ready"
    pr = env.forge._by_url(env.entry(second).pr_url)
    env.forge.close(pr.url)
    env.forge.unreadable.add(pr.head)
    env.config = make_config({"dry_run": dry_run, "batch_size": 1})
    env.run()
    env.run()
    assert env.errors == []
    assert env.entry(second).state.value == "ready"
    assert would(env) == [first]
    assert env.forge.merged() == ([] if dry_run else [first])
    assert env.forge.names().count("merge_at") == (0 if dry_run else 1)

    env.forge.unreadable.clear()
    env.run()
    assert env.entry(second).state.value == "closed"


def test_switched_off_while_failing_then_on_again_is_a_new_period(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.run()
    env.forge.down = PublisherError("GitHub answered 503")
    for _ in range(11):
        env.run()
    assert len(env.stuck()) == 1

    env.config = make_config({"enabled": False})
    env.run()
    data = env.lane_view().model_dump(mode="json")
    assert (data["failing_since"], data["failed_passes"], data["failure_reason"]) == (None, 0, "")
    assert data["stuck"] == ""

    env.clock[0] += timedelta(days=20)
    env.config = make_config()
    env.run()
    health = merger_store.pass_health(env.store, "app")
    assert health is not None
    assert (health.failures, health.last_good_at) == (1, T0)
    assert len(env.stuck()) == 1
    for _ in range(10):
        env.run()
    assert [n.severity for n in env.stuck()] == ["error", "error"]


def test_a_failure_of_the_credential_ends_the_pass(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.pr(1)
    env.pr(2)
    env.forge.auth_fails_merge = True
    env.run()
    assert env.forge.merged() == []
    assert len(env.errors) == 1
    assert "token was rejected" in env.errors[0]
    health = merger_store.pass_health(env.store, "app")
    assert health is not None
    assert health.failures == 1


def test_without_the_merger_nothing_is_recorded(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.config = make_config({"enabled": False})
    env.run()
    assert env.forge.names() == []
    with env.store.read() as db:
        assert db.execute("SELECT COUNT(*) FROM merger_passes").fetchone()[0] == 0


def test_status_before_any_good_pass(tmp_path: Path) -> None:
    env = StuckEnv(tmp_path)
    env.forge.down = PublisherError("GitHub answered 503")
    env.run()
    env.run()
    assert env.lane_view().stuck == "no good pass yet (2 passes failed since 14:00): " + (
        "the open pull requests were not read in this pass: GitHub answered 503"
    )
