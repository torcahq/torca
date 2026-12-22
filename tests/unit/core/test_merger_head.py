"""The merger tests the head of its base branch (MERGER-HEAD): one run per burst, verdicts,
retest, flaky, red, lost, restarts and ``test now``."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from torca import merger_store
from torca.config.schema import TorcaConfig
from torca.contracts.jobresult import JobResult, VerifyResult
from torca.contracts.jobspec import PUBLISH_NONE, JobSpec, RepoRef
from torca.control import ControlError
from torca.control import merger as control
from torca.core.merger import Reason
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT, report_pass
from torca.core.steps import merger
from torca.merger_model import EntryState, LaneState, RunKind, RunState
from torca.model import ItemState, Outcome
from torca.plugins import Notification, OpenPulls, PublishRequest
from torca.prefect_io import PrefectError, RunInfo, StateInfo, StateType
from torca.store import DB_NAME, Store
from torca.testing.fake_forge import FakeForge

T0 = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
REPO = RepoRef(url="https://github.com/example-org/app.git", base_branch="develop")
INSTALLATION = "a1b2"
FAIL_TAIL = "$ make test\nFAILED tests/test_x.py::test_y\n[torca] exit 1\n"


class Prefect:
    """Submitting the same job key twice is one job, as Prefect's idempotency key does."""

    def __init__(self) -> None:
        self.jobs: dict[str, JobSpec] = {}
        self.calls = 0

        self.ended: dict[str, datetime] = {}

    def find_runs(self, tags: list[str]) -> list[RunInfo]:
        """The job of a ``torca-key:`` tag: running, or crashed at ``ended[key]``."""
        key = tags[0].removeprefix("torca-key:")
        if key not in self.jobs:
            return []
        end = self.ended.get(key)
        kind = StateType.RUNNING if end is None else StateType.CRASHED
        return [RunInfo(id="1", name=key, state=StateInfo(kind, kind.value.title(), None, end))]

    def submit_job(self, spec: JobSpec) -> None:
        self.calls += 1
        self.jobs.setdefault(spec.job_key, spec)


def make_config(**merger_keys: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "runners": {"merger": {"type": "merge"}},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": REPO.url,
                    "publisher": "github",
                    "base_branch": "develop",
                    "verify": {"commands": ["make test"]},
                    "merger": {"enabled": True, **merger_keys},
                }
            },
        }
    )


class Env:
    def __init__(self, tmp_path: Path, config: TorcaConfig | None = None) -> None:
        self.clock = [T0]
        self.store = Store(tmp_path / DB_NAME, clock=lambda: self.clock[0])
        self.forge = FakeForge()
        self.forge.seed_branch(REPO, "develop")
        self.config = config or make_config()
        self.prefect = Prefect()
        self.notices: list[Notification] = []
        self.n = 0

    def pr(self) -> int:
        self.n += 1
        n = self.n
        branch = f"torca/{n}-fix/r1"
        self.forge.seed_branch(REPO, branch)
        url = self.forge.open_pull_request(
            PublishRequest(repo=REPO, branch=branch, base="develop", title=f"Fix {n}")
        )
        t, _ = self.store.add_ticket(project="app", title=f"Fix {n}", created_by="cli:t")
        with self.store.transaction() as db:
            db.execute(
                "UPDATE tickets SET state = ?, branch = ?, pr_url = ? WHERE id = ?",
                (ItemState.IN_REVIEW.value, branch, url, t.id),
            )
        self.store.append_event(
            FINISHED_EVENT,
            job_key=f"job-{t.id}:r1",
            ticket_id=t.id,
            data={
                "branch": branch,
                "commit": self.forge.head_of(REPO, branch),
                "verify_ran": True,
                "verify_passed": True,
                "host": "host-a",
            },
        )
        return self.forge._by_url(url).number

    def run(self, minutes: int = 1) -> None:
        deps = SimpleNamespace(
            config=self.config,
            store=self.store,
            code_store=None,
            prefect=self.prefect,
            installation_id=lambda: INSTALLATION,
        )
        ctx = StepContext(
            deps=deps,  # type: ignore[arg-type]
            now=self.clock[0],
            notice=self.notices.append,
            repair=lambda *a: None,
            pulls=PassPulls(lambda name: cast("Any", self.forge)),
        )
        merger.step(ctx)
        self.clock[0] += timedelta(minutes=minutes)

    def lane(self) -> merger_store.Lane:
        lane = merger_store.get_lane(self.store, "app")
        assert lane is not None
        return lane

    def runs(self) -> list[merger_store.Run]:
        return merger_store.runs(self.store, "app")

    def states(self) -> list[EntryState]:
        return [e.state for e in merger_store.entries(self.store, "app")]

    def report(self, outcome: Outcome = Outcome.SUCCESS, *, key: str | None = None) -> None:
        """The report of the newest submitted job (or ``key``)."""
        key = key or list(self.prefect.jobs)[-1]
        failed = outcome is Outcome.TASK_FAILED
        result = JobResult(
            job_key=key,
            outcome=outcome,
            detail="verify failed" if failed else "",
            host="host-a",
            verify=VerifyResult(ran=True, passed=not failed, tail=FAIL_TAIL if failed else "ok"),
        )
        report_pass(result, SimpleNamespace(store=self.store))  # type: ignore[arg-type]

    def settle(self) -> None:
        """Passes until the test delay after the last merge has gone by."""
        for _ in range(3):
            self.run()


def test_17_merges_in_two_passes_give_one_head_test_then_all_landed(tmp_path: Path) -> None:
    env = Env(tmp_path)
    for _ in range(17):
        env.pr()
    env.run()
    env.run()
    assert env.states().count(EntryState.MERGED) == 17
    assert env.prefect.jobs == {}  # within test_delay of the last merge
    env.settle()
    assert len(env.prefect.jobs) == 1
    (run,) = env.runs()
    assert run.kind is RunKind.HEAD
    assert run.sha == env.lane().head_sha
    assert run.state is RunState.RUNNING
    assert env.lane().state is LaneState.TESTING
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED] * 17
    lane = env.lane()
    assert lane.state is LaneState.GREEN
    assert lane.green_sha == run.sha
    events = len(env.store.list_events())
    env.settle()
    assert len(env.prefect.jobs) == 1
    assert len(env.store.list_events()) == events


def test_a_merge_during_a_test_counts_for_its_own_commit_and_one_more_follows(
    tmp_path: Path,
) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    first = next(iter(env.prefect.jobs))
    env.pr()
    env.run()  # merged while the first run runs
    assert env.lane().state is LaneState.UNTESTED
    env.settle()
    assert len(env.prefect.jobs) == 1  # one at a time
    env.report(key=first)
    env.run()
    assert env.states() == [EntryState.LANDED, EntryState.MERGED]
    env.settle()
    assert len(env.prefect.jobs) == 2
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED, EntryState.LANDED]
    assert env.lane().state is LaneState.GREEN


def test_red_then_green_on_retest_is_flaky(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    env.report(Outcome.TASK_FAILED)
    env.run()
    head, retest = env.runs()
    assert head.state is RunState.FAILED
    assert head.signature == "$ make test [torca] exit 1"
    assert retest.kind is RunKind.RETEST
    assert retest.sha == head.sha
    assert len(env.prefect.jobs) == 2
    assert env.lane().state is LaneState.TESTING
    env.report()
    env.run()
    assert [r.state for r in env.runs()] == [RunState.FLAKY, RunState.FLAKY]
    assert env.lane().state is LaneState.GREEN
    assert env.states() == [EntryState.LANDED]
    flaky = [e for e in env.store.list_events() if e.type == "merger.flaky"]
    assert len(flaky) == 1
    assert flaky[0].data["signature"] == head.signature
    assert env.notices == []


def test_red_twice_holds_merges_and_sends_one_notice(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    env.report(Outcome.TASK_FAILED)
    env.run()
    env.report(Outcome.TASK_FAILED)
    env.run()
    assert env.lane().state is LaneState.FIXING  # red, with a fix ticket (MERGER-RED)
    number = env.pr()
    for _ in range(5):
        env.run()
    entry = merger_store.entry_by_pr(env.store, "app", number)
    assert entry is not None
    assert entry.state is EntryState.WAITING
    assert entry.reason == Reason.BASE_RED
    assert [n.kind for n in env.notices] == ["merger_red"]
    assert len(env.prefect.jobs) == 2


def test_lost_three_times_needs_you(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    for outcome in (Outcome.DECLINED, Outcome.INFRA_FAILURE, Outcome.DECLINED):
        env.report(outcome)
        env.run()
    assert [r.tries for r in env.runs()] == [1, 2, 3]
    assert [r.state for r in env.runs()] == [RunState.LOST] * 3
    assert [k[-2:] for k in env.prefect.jobs] == ["r1", "r2", "r3"]
    assert env.lane().state is LaneState.NEEDS_YOU
    for _ in range(3):
        env.run()
    assert len(env.prefect.jobs) == 3
    assert [n.kind for n in env.notices] == ["merger_needs_you"]


def test_lost_again_after_test_now_needs_you_again(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    for _ in range(3):
        env.report(Outcome.INFRA_FAILURE)
        env.run()
    assert env.lane().state is LaneState.NEEDS_YOU
    control.test_now(
        env.store,
        "app",
        by="cli:t",
        installation=INSTALLATION,
        settings=env.config.merger_of("app"),
    )
    env.run()
    env.report(Outcome.INFRA_FAILURE)
    env.run()
    assert env.lane().state is LaneState.NEEDS_YOU
    assert len(env.notices) == 2


def test_a_job_that_died_without_a_report_is_lost_and_tested_again(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    [key] = env.prefect.jobs
    for _ in range(5):  # a long test is not a lost one
        env.run()
    assert len(env.prefect.jobs) == 1
    env.prefect.ended[key] = env.clock[0]
    env.run()  # its report may still come
    assert env.runs()[0].state is RunState.RUNNING
    env.run(minutes=3)
    env.run()
    assert env.runs()[0].state is RunState.LOST
    assert [k[-2:] for k in env.prefect.jobs] == ["r1", "r2"]
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED]


def test_a_head_that_comes_back_is_a_new_change(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config(require=["approved"]))
    env.pr()
    seen = []
    for sha in ("a" * 40, "b" * 40, "a" * 40):
        env.forge._heads[(REPO.url, "develop")] = sha
        env.run()
        seen.append((env.lane().head_sha or "")[:1])
    assert seen == ["a", "b", "a"]


def test_the_last_pull_request_merged_by_hand_is_not_landed_by_an_older_run(
    tmp_path: Path,
) -> None:
    """GitHub names a base head only while a pull request into it is open."""

    class Forge(FakeForge):
        def open_pulls(self, repo: RepoRef) -> OpenPulls:
            snap = super().open_pulls(repo)
            heads = {p.base: snap.base_heads[p.base] for p in snap.pulls}
            return snap.model_copy(update={"base_heads": heads})

        def base_head(self, repo: RepoRef, base: str) -> str:
            self.calls.append(("base_head", (repo, base)))
            return self.head_of(repo, base)

    env = Env(tmp_path, make_config(require=["approved"], test_delay=0))
    env.forge = Forge()
    env.forge.seed_branch(REPO, "develop")
    number = env.pr()
    env.run()
    old = env.lane().head_sha
    pr = env.forge.prs[number - 1]
    pr.state, pr.merge_sha = "merged", "f" * 40
    env.forge._heads[(REPO.url, "develop")] = "f" * 40
    env.run()
    assert old != "f" * 40
    assert env.lane().head_sha == "f" * 40
    assert env.states() == [EntryState.MERGED]
    env.report()  # the run of the older head
    env.run()
    assert env.states() == [EntryState.MERGED]
    assert [r.sha for r in env.runs()] == [old, "f" * 40]
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED]
    env.run()
    reads = env.forge.names().count("base_head")
    env.run()
    assert env.forge.names().count("base_head") == reads  # nothing under way: not read


class RealForge(FakeForge):
    """With a read of the branch itself, which a list may lag behind."""

    stale: str | None = None

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        snap = super().open_pulls(repo)
        if self.stale is None:
            return snap
        return snap.model_copy(update={"base_heads": {"develop": self.stale}})

    def base_head(self, repo: RepoRef, base: str) -> str:
        return self.head_of(repo, base)


def _merged_on(env: Env) -> tuple[str, str]:
    """One pull request merged on a :class:`RealForge`: the head before and after."""
    env.forge = RealForge()
    env.forge.seed_branch(REPO, "develop")
    before = env.forge.head_of(REPO, "develop")
    env.pr()
    env.run()
    return before, env.forge.head_of(REPO, "develop")


def test_a_base_that_went_back_lands_nothing_it_lacks(tmp_path: Path) -> None:
    env = Env(tmp_path)
    before, after = _merged_on(env)
    env.forge.not_contained |= {(before, after)}
    env.forge._heads[(REPO.url, "develop")] = before
    env.settle()
    env.settle()
    assert [r.sha for r in env.runs()] == [before]
    env.report()
    env.run()
    assert env.lane().state is LaneState.GREEN
    [entry] = merger_store.entries(env.store, "app")
    assert (entry.state, entry.reason) == (EntryState.MERGED, Reason.NOT_IN_BASE)


def test_a_run_does_not_land_what_the_base_lost_while_it_ran(tmp_path: Path) -> None:
    env = Env(tmp_path)
    before, after = _merged_on(env)
    env.settle()
    env.settle()
    [run] = env.runs()
    assert (run.sha, run.covers) == (after, 1)
    env.forge.not_contained |= {(before, after)}
    env.forge._heads[(REPO.url, "develop")] = before
    env.run()
    env.report(key=run.job_key)
    env.run()
    [entry] = merger_store.entries(env.store, "app")
    assert (entry.state, entry.reason) == (EntryState.MERGED, Reason.NOT_IN_BASE)
    [notice] = env.notices
    assert "#1" in notice.body_md


def test_a_run_queued_under_another_installation_id_is_queued_again(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    control.test_now(
        env.store, "app", by="cli:t", installation="old1", settings=env.config.merger_of("app")
    )
    env.run()
    env.run()
    assert [r.state for r in env.runs()] == [RunState.CANCELLED, RunState.RUNNING]
    [key] = env.prefect.jobs
    assert INSTALLATION in key
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED]


def test_a_job_that_does_not_end_is_told_once_and_not_repeated(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    env.run(minutes=80)
    env.run(minutes=20)
    assert env.notices == []
    for _ in range(5):
        env.run(minutes=60)
    assert [n.kind for n in env.notices] == ["merger_needs_you"]
    assert len(env.prefect.jobs) == 1
    env.report()
    env.run()
    assert env.states() == [EntryState.LANDED]


def test_a_list_older_than_the_merge_is_not_a_base_that_went_back(tmp_path: Path) -> None:
    env = Env(tmp_path)
    before, after = _merged_on(env)
    env.forge.not_contained |= {(before, after)}
    cast("RealForge", env.forge).stale = before
    env.run()
    [entry] = merger_store.entries(env.store, "app")
    assert (entry.state, entry.reason) == (EntryState.MERGED, "")
    assert env.lane().head_sha == after


def test_a_run_lands_only_what_it_covers(tmp_path: Path) -> None:
    """``test_now`` during a pass: its run is queued later than the merge the pass still makes."""
    env = Env(tmp_path, make_config(batch_size=1))
    env.pr()
    env.run()
    env.pr()
    real = env.forge.merge_at

    def test_now_then_merge(*args: Any, **kwargs: Any) -> Any:
        env.clock[0] += timedelta(seconds=5)
        control.test_now(
            env.store,
            "app",
            by="cli:t",
            installation=INSTALLATION,
            settings=env.config.merger_of("app"),
        )
        return real(*args, **kwargs)

    env.forge.merge_at = test_now_then_merge  # type: ignore[method-assign]
    env.run()
    assert env.states() == [EntryState.MERGED] * 2
    [run] = env.runs()
    env.report(key=run.job_key)
    env.run()
    assert env.states() == [EntryState.LANDED, EntryState.MERGED]


def test_test_now_is_refused_in_a_dry_run(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config(dry_run=True))
    env.pr()
    env.run()
    with pytest.raises(ControlError, match="dry run"):
        control.test_now(
            env.store,
            "app",
            by="cli:t",
            installation=INSTALLATION,
            settings=env.config.merger_of("app"),
        )
    assert env.runs() == []


def test_an_error_of_prefect_leaves_the_other_projects_alone(tmp_path: Path) -> None:
    config = make_config(test_delay=0).model_dump(exclude_unset=True)
    config["projects"]["zeta"] = config["projects"]["app"] | {
        "repo": "https://github.com/example-org/zeta.git"
    }
    env = Env(tmp_path, TorcaConfig.model_validate(config))
    env.pr()
    real = env.prefect.submit_job

    def submit_job(spec: JobSpec) -> None:
        if ".head." in spec.job_key and ":app." in spec.job_key:
            raise PrefectError("no answer")
        real(spec)

    env.prefect.submit_job = submit_job  # type: ignore[method-assign]
    with pytest.raises(merger.MergerError, match="app: no answer"):
        env.run()
    assert merger_store.get_lane(env.store, "zeta") is not None
    env.prefect.submit_job = real  # type: ignore[method-assign]
    env.run()
    assert any(":app." in k for k in env.prefect.jobs)


def test_a_crash_after_the_submit_submits_the_same_job_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.run()
    real = merger_store.save_run

    def crash(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("crash after the submit")

    monkeypatch.setattr(merger_store, "save_run", crash)
    with pytest.raises(RuntimeError):
        env.run()
    assert [r.state for r in env.runs()] == [RunState.QUEUED]
    monkeypatch.setattr(merger_store, "save_run", real)
    env.run()
    assert env.prefect.calls == 2
    assert len(env.prefect.jobs) == 1
    assert [r.state for r in env.runs()] == [RunState.RUNNING]
    env.report()
    env.report()  # a report delivered twice
    env.run()
    assert env.lane().state is LaneState.GREEN


def test_each_write_survives_a_restart(tmp_path: Path) -> None:
    """A new Env on the same store is a restarted Bridge: the pass carries on from the rows."""
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    clock = env.clock[0]
    again = Env(tmp_path)
    again.clock[0] = clock
    again.prefect = env.prefect
    again.report()
    again.run()
    assert again.lane().state is LaneState.GREEN
    assert len(again.prefect.jobs) == 1


def test_the_run_job_pushes_nothing(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    env.settle()
    (spec,) = env.prefect.jobs.values()
    assert spec.job_key.startswith(f"torca:{INSTALLATION}:merger:app.head.")
    assert spec.publish.type == PUBLISH_NONE
    assert spec.publish.clone_type == "github"
    assert spec.publish.open_pr is False
    assert spec.publish.push_to is None
    assert spec.repo.start_ref == env.lane().head_sha
    assert spec.runner.options == {"base": "develop", "empty_commit": True}
    assert spec.verify.commands == ["make test"]
    assert spec.verify.on_fail == "fail"


def test_without_a_merge_runner_nothing_is_tested(tmp_path: Path) -> None:
    config = make_config()
    env = Env(tmp_path, config.model_copy(update={"runners": {}}))
    env.pr()
    env.run()
    env.settle()
    assert env.runs() == []
    assert env.prefect.jobs == {}
    assert [n.kind for n in env.notices] == ["merger_needs_you"]  # once, not in every pass


def test_max_untested_holds_merges(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config(max_untested=2, batch_size=1))
    for _ in range(3):
        env.pr()
    for _ in range(3):
        env.run()
    entries = merger_store.entries(env.store, "app")
    assert [e.state for e in entries] == [EntryState.MERGED, EntryState.MERGED, EntryState.WAITING]
    assert entries[2].reason == Reason.MAX_UNTESTED


def test_live_after_a_dry_run_tests_what_people_merged_and_then_merges(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config(max_untested=1, dry_run=True))
    for _ in range(3):
        number = env.pr()
        env.run()
        env.forge.merge(REPO, env.forge.prs[number - 1].url, "squash")  # by a person
        env.forge.push(REPO, "develop")
    env.pr()
    env.settle()
    assert env.states() == [EntryState.MERGED] * 3 + [EntryState.READY]
    assert env.prefect.jobs == {}  # a dry run tests nothing

    env.config = make_config(max_untested=1)
    env.run()
    last = merger_store.entries(env.store, "app")[3]
    assert (last.state, last.reason) == (EntryState.WAITING, Reason.MAX_UNTESTED)
    [run] = env.runs()
    assert (run.kind, run.sha) == (RunKind.HEAD, env.lane().head_sha)
    assert "merge_at" not in env.forge.names()
    env.report()
    env.run()
    env.run()
    assert env.states() == [EntryState.LANDED] * 3 + [EntryState.MERGED]


def test_test_now_skips_the_delay_and_is_one_job(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    run = control.test_now(
        env.store,
        "app",
        by="cli:t",
        installation=INSTALLATION,
        settings=env.config.merger_of("app"),
    )
    assert (
        control.test_now(
            env.store,
            "app",
            by="cli:t",
            installation=INSTALLATION,
            settings=env.config.merger_of("app"),
        )
        == run
    )
    assert env.lane().state is LaneState.TESTING
    env.run()
    assert list(env.prefect.jobs) == [run.job_key]
    env.report()
    env.run()
    assert env.lane().state is LaneState.GREEN
    # A green head tested again on request.
    again = control.test_now(
        env.store,
        "app",
        by="cli:t",
        installation=INSTALLATION,
        settings=env.config.merger_of("app"),
    )
    assert again.tries == 2
    env.run()
    assert env.lane().state is LaneState.TESTING
    env.report()
    env.run()
    assert env.lane().state is LaneState.GREEN


def test_a_paused_lane_starts_no_run(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    control.pause(env.store, "app", by="cli:t")
    env.settle()
    assert env.prefect.jobs == {}
    lane = env.lane()
    assert lane.state is LaneState.UNTESTED
    assert replace(lane, paused=False).paused is False
