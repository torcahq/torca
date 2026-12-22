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
from torca.control import merger as control
from torca.core.merger import Reason
from torca.core.pull_snapshots import PassPulls
from torca.core.reconcile_steps import StepContext
from torca.core.report import FINISHED_EVENT, report_pass
from torca.core.steps import merger
from torca.merger_model import EntryState, LaneState, RunKind, RunState
from torca.model import ItemState, Outcome
from torca.plugins import Notification, PublishRequest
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
    assert env.lane().state is LaneState.RED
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


def test_max_untested_holds_merges(tmp_path: Path) -> None:
    env = Env(tmp_path, make_config(max_untested=2, batch_size=1))
    for _ in range(3):
        env.pr()
    for _ in range(3):
        env.run()
    entries = merger_store.entries(env.store, "app")
    assert [e.state for e in entries] == [EntryState.MERGED, EntryState.MERGED, EntryState.WAITING]
    assert entries[2].reason == Reason.MAX_UNTESTED


def test_test_now_skips_the_delay_and_is_one_job(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.pr()
    env.run()
    run = control.test_now(env.store, "app", by="cli:t", installation=INSTALLATION)
    assert control.test_now(env.store, "app", by="cli:t", installation=INSTALLATION) == run
    assert env.lane().state is LaneState.TESTING
    env.run()
    assert list(env.prefect.jobs) == [run.job_key]
    env.report()
    env.run()
    assert env.lane().state is LaneState.GREEN
    # A green head tested again on request.
    again = control.test_now(env.store, "app", by="cli:t", installation=INSTALLATION)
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
