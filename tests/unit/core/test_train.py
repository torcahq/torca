"""The batch landing train's core (``torca.core.train``) with a fake git and tester."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from torca.core.train import (
    FAILED_EVENT,
    LANDED_EVENT,
    LOST_EVENT,
    RED_EVENT,
    STARTED_EVENT,
    Build,
    Candidate,
    Result,
    Train,
    candidate_order,
    record_lost,
    record_tested,
)
from torca.store import DB_NAME, Store

T0 = datetime(2026, 12, 1, tzinfo=UTC)


@dataclass
class FakeGit:
    """Builds always succeed unless a ticket is in ``conflicts``; ``push`` checks the base."""

    base: str = "b0"
    conflicts: set[int] = field(default_factory=set)
    refused: set[int] = field(default_factory=set)
    pairs: list[tuple[int, int]] = field(default_factory=list)
    """``(a, b)``: ``b`` conflicts when merged after ``a`` (not with the base)."""
    builds: list[tuple[str, list[int]]] = field(default_factory=list)
    pushed: list[str] = field(default_factory=list)
    move_base_after_heads: int | None = None
    """Move the base once ``base_head`` was read this many times."""
    heads_read: int = 0

    def base_head(self) -> str:
        self.heads_read += 1
        if self.move_base_after_heads is not None and self.heads_read > self.move_base_after_heads:
            self.base = "b1"
            self.move_base_after_heads = None
        return self.base

    def build(self, name: str, base: str, results: Sequence[Result]) -> Build:
        tickets = [r.ticket for r in results]
        self.builds.append((base, tickets))
        for i, r in enumerate(results):
            if r.ticket in self.conflicts or any((a, r.ticket) in self.pairs for a in tickets[:i]):
                return Build(ok=False, conflict_ticket=r.ticket, files=("a.txt",))
        return Build(ok=True, branch=f"torca/batch/{name}", commit=f"c-{name}")

    def refused_commits(self, base: str, result: Result) -> int:
        return 2 if result.ticket in self.refused else 0

    def push(self, base: str, commit: str) -> bool:
        if base != self.base:
            return False
        self.pushed.append(commit)
        self.base = commit
        return True


@dataclass
class FakeTester:
    """Answers at once: red when any ticket of the candidate is in ``bad`` (or the whole set is
    in ``red_sets``), unless ``later`` keeps the answers for :meth:`finish`."""

    store: Store
    project: str = "web"
    bad: set[int] = field(default_factory=set)
    red_sets: list[set[int]] = field(default_factory=list)
    later: bool = False
    runs: list[list[int]] = field(default_factory=list)
    waiting: list[Candidate] = field(default_factory=list)

    def submit(self, candidate: Candidate, build: Build, run: int) -> None:
        self.runs.append(candidate.tickets)
        if self.later:
            self.waiting.append(candidate)
        else:
            self.answer(candidate)

    def answer(self, candidate: Candidate) -> None:
        tickets = set(candidate.tickets)
        passed = not (tickets & self.bad) and tickets not in self.red_sets
        record_tested(self.store, self.project, candidate.key, passed)

    def finish(self) -> None:
        for candidate in self.waiting:
            self.answer(candidate)
        self.waiting.clear()


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / DB_NAME)


def results(n: int, store: Store) -> list[Result]:
    out = []
    for i in range(n):
        ticket = store.add_ticket(project="web", title=f"t{i}", created_by="test")[0].id
        out.append(Result(ticket, f"torca/{ticket}-x-r1", f"h{ticket}", 50, T0 + timedelta(i)))
    return out


def events(store: Store, kind: str) -> list[dict[str, object]]:
    return [e.data for e in store.list_events() if e.type == kind]


def test_candidate_order_priority_then_age_then_id() -> None:
    a = Result(1, "torca/1", "h1", 50, T0 + timedelta(hours=2))
    b = Result(2, "torca/2", "h2", 80, T0 + timedelta(hours=3))
    c = Result(3, "torca/3", "h3", 50, T0 + timedelta(hours=1))
    d = Result(4, "torca/4", "h4", 50, T0 + timedelta(hours=1))
    assert [r.ticket for r in candidate_order([a, b, c, d])] == [2, 3, 4, 1]


def test_all_green_lands_in_one_push_with_one_test(store: Store) -> None:
    rs = results(4, store)
    git, tester = FakeGit(), FakeTester(store)
    out = Train("web", git, tester, store).run(rs)
    assert out.state == "landed"
    assert out.landed == [r.ticket for r in rs]
    assert len(tester.runs) == 1
    assert len(git.pushed) == 1
    assert events(store, STARTED_EVENT)[0]["tickets"] == out.landed
    assert events(store, LANDED_EVENT)[0]["tickets"] == out.landed


def test_conflict_is_left_out_and_handed_on(store: Store) -> None:
    rs = results(3, store)
    git, tester = FakeGit(conflicts={rs[1].ticket}), FakeTester(store)
    handed: list[tuple[int, str, list[str]]] = []
    train = Train(
        "web", git, tester, store, on_conflict=lambda r, b, f: handed.append((r.ticket, b, list(f)))
    )
    out = train.run(rs)
    assert out.left_out == [rs[1].ticket]
    assert handed == [(rs[1].ticket, "b0", ["a.txt"])]
    assert out.landed == [rs[0].ticket, rs[2].ticket]
    assert tester.runs == [[rs[0].ticket, rs[2].ticket]]


def test_conflict_only_within_the_batch_waits_for_the_next_pass(store: Store) -> None:
    rs = results(3, store)
    git, tester = FakeGit(pairs=[(rs[0].ticket, rs[1].ticket)]), FakeTester(store)
    handed: list[int] = []
    train = Train("web", git, tester, store, on_conflict=lambda r, _b, _f: handed.append(r.ticket))
    out = train.run(rs)
    assert handed == []  # it merges cleanly on the base alone: no landing.conflict
    assert out.left_out == []
    assert out.deferred == [rs[1].ticket]
    assert out.landed == [rs[0].ticket, rs[2].ticket]
    assert ("b0", [rs[1].ticket]) in git.builds  # built alone on the base
    assert not events(store, RED_EVENT)
    # The next pass, on the new base, tries it again.
    out = Train("web", git, FakeTester(store), store).run([rs[1]])
    assert out.landed == [rs[1].ticket]


def test_max_batch_caps_the_candidate(store: Store) -> None:
    rs = results(5, store)
    out = Train("web", FakeGit(), FakeTester(store), store, max_batch=2).run(rs)
    assert out.landed == [rs[0].ticket, rs[1].ticket]


@pytest.mark.parametrize("bad_index", range(8))
def test_halving_finds_one_bad_result_among_8(store: Store, bad_index: int) -> None:
    rs = results(8, store)
    bad = rs[bad_index]
    git, tester = FakeGit(), FakeTester(store, bad={bad.ticket})
    reds: list[int] = []
    train = Train("web", git, tester, store, on_red=lambda r, _why: reds.append(r.ticket))
    out = train.run(rs)
    assert out.state == "landed"
    assert out.failed == [bad.ticket] == reds
    assert sorted(out.landed) == sorted(r.ticket for r in rs if r is not bad)
    # Finding the bad one takes at most 2·log2(8)+1 runs; landing the rest one confirming run.
    finding = len(tester.runs) - 1
    assert finding <= 2 * math.log2(8) + 1
    assert tester.runs[-1] == out.landed
    assert len(git.pushed) == 1
    assert events(store, FAILED_EVENT)[0]["tickets"] == [bad.ticket]


def test_failure_memory_by_head(store: Store) -> None:
    rs = results(2, store)
    tester = FakeTester(store, bad={rs[1].ticket})
    Train("web", FakeGit(), tester, store).run(rs)
    assert [e.ticket_id for e in store.list_events() if e.type == RED_EVENT] == [rs[1].ticket]

    # Same head: skipped, nothing is tested again.
    tester.runs.clear()
    out = Train("web", FakeGit(), tester, store).run([rs[1]])
    assert out.state == "idle"
    assert tester.runs == []

    # A new push (a new head) is tried again, and lands once it is fixed.
    tester.bad.clear()
    fixed = Result(rs[1].ticket, rs[1].branch, "h-new", 50, rs[1].since)
    out = Train("web", FakeGit(), tester, store).run([fixed])
    assert out.landed == [fixed.ticket]


def test_base_moved_during_the_test_rebuilds_on_the_new_tip(store: Store) -> None:
    rs = results(3, store)
    # read 1: the candidate's base; read 2 (before the push) sees it moved.
    git, tester = FakeGit(move_base_after_heads=1), FakeTester(store)
    out = Train("web", git, tester, store).run(rs)
    assert out.state == "landed"
    assert {b for b, _ in git.builds} == {"b0", "b1"}
    assert len(tester.runs) == 2  # tested again on the new tip
    assert git.pushed == [out.commit]


def test_base_that_keeps_moving_gives_up_after_three_rebuilds(store: Store) -> None:
    rs = results(2, store)

    class Moving(FakeGit):
        def base_head(self) -> str:
            self.heads_read += 1
            self.base = f"b{self.heads_read}"
            return self.base

    git, tester = Moving(), FakeTester(store)
    out = Train("web", git, tester, store).run(rs)
    assert out.state == "base_moved"
    assert len(tester.runs) == 4  # the first build and three rebuilds
    assert git.pushed == []


def test_identity_guard_refuses_a_result(store: Store) -> None:
    rs = results(3, store)
    git, tester = FakeGit(refused={rs[0].ticket}), FakeTester(store)
    reasons: list[str] = []
    out = Train("web", git, tester, store, on_red=lambda _r, why: reasons.append(why)).run(rs)
    assert out.refused == [rs[0].ticket]
    assert "allowed_emails" in reasons[0]
    assert out.landed == [rs[1].ticket, rs[2].ticket]


def test_tests_that_answer_later_carry_on_in_the_next_pass(store: Store) -> None:
    rs = results(4, store)
    tester = FakeTester(store, bad={rs[3].ticket}, later=True)
    git = FakeGit()
    passes = 0
    out = Train("web", git, tester, store).run(rs)
    while out.state == "pending":
        passes += 1
        assert passes < 10
        tester.finish()
        out = Train("web", git, tester, store).run(rs)
    assert out.landed == [r.ticket for r in rs[:3]]
    assert out.failed == []  # recorded in an earlier pass
    assert [e.ticket_id for e in store.list_events() if e.type == RED_EVENT] == [rs[3].ticket]
    # Both halves were started in the same pass.
    assert [rs[0].ticket, rs[1].ticket] in tester.runs
    assert [
        rs[2].ticket,
        rs[3].ticket,
    ] in tester.runs
    assert len(git.pushed) == 1


def test_red_together_green_apart_lands_the_largest_green_set(store: Store) -> None:
    rs = results(4, store)
    tester = FakeTester(store, red_sets=[{r.ticket for r in rs}])
    git = FakeGit()
    out = Train("web", git, tester, store).run(rs)
    assert out.state == "landed"
    assert out.landed == [rs[0].ticket, rs[1].ticket]
    assert out.failed == []


def test_a_test_run_without_a_verdict_is_started_again_then_counts_red(store: Store) -> None:
    rs = results(1, store)
    tester = FakeTester(store, later=True)
    git = FakeGit()
    assert Train("web", git, tester, store).run(rs).state == "pending"
    for run in (1, 2, 3):
        record_lost(store, "web", tester.waiting[-1].key, run, "infra_failure")
        out = Train("web", git, tester, store).run(rs)
        if run < 3:
            assert out.state == "pending"
    assert len(tester.runs) == 3
    assert out.state == "failed"
    assert out.failed == [rs[0].ticket]


def test_report_of_a_test_job_is_recorded_for_its_candidate(store: Store) -> None:
    from types import SimpleNamespace
    from typing import cast

    from torca.contracts.jobresult import JobResult
    from torca.core.report import ReportDeps, report_pass
    from torca.core.train import TRAIN_TRACKER, tested
    from torca.model import Outcome, job_key

    deps = cast(ReportDeps, SimpleNamespace(store=store))
    for key, outcome, want in (
        ("k1", Outcome.SUCCESS, True),
        ("k2", Outcome.TASK_FAILED, False),
        ("k3", Outcome.INFRA_FAILURE, None),
    ):
        jk = job_key("inst", TRAIN_TRACKER, f"my.app.{key}", 1)
        report_pass(JobResult(job_key=jk, outcome=outcome, detail="verify failed"), deps)
        assert tested(store, "my.app", key) is want
    assert [e.data["key"] for e in store.list_events() if e.type == LOST_EVENT] == ["k3"]


@pytest.mark.parametrize(
    ("outcome", "detail", "verify", "want"),
    [
        ("success", "", None, True),
        ("timeout", "verify timed out", None, False),
        ("task_failed", "verify failed", {"ran": True, "passed": False}, False),
        ("task_failed", "the test said no", {"ran": True, "passed": False}, False),
        ("task_failed", "merge_conflict: a.txt", None, None),
        ("task_failed", "no base branch to merge", None, None),
        ("task_failed", "commit abc by an e-mail outside allowed_emails", None, None),
        ("task_failed", "workflow_push_refused: .github/workflows/ci.yml", None, None),
        ("infra_failure", "publish failed: x", None, None),
    ],
)
def test_report_verdict_only_for_a_failed_test(
    store: Store, outcome: str, detail: str, verify: dict[str, bool] | None, want: bool | None
) -> None:
    from torca.contracts.jobresult import JobResult
    from torca.core.train import record_report, tested
    from torca.model import Outcome, job_key

    jk = job_key("inst", "train", "app.k1", 1)
    result = JobResult(job_key=jk, outcome=Outcome(outcome), detail=detail, verify=verify or {})
    record_report(store, "app.k1", 1, result)
    assert tested(store, "app", "k1") is want
    assert len(events(store, LOST_EVENT)) == (1 if want is None else 0)
