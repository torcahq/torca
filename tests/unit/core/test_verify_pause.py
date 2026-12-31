"""One notice, and no pause, when the same verify failure hits several tickets (G23)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_notifier import FakeNotifier
from torca_testing.fake_prefect_io import FakePrefectIO

from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.contracts.jobresult import JobResult, VerifyResult
from torca.contracts.parts import ItemRef
from torca.core import verify_pause
from torca.core.intake import IntakeDeps, intake_pass
from torca.core.report import INTAKE_DEPLOYMENT, ReportDeps, report_pass
from torca.model import ItemState, Outcome, Pause, PauseReason, PauseScope, job_key
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

INST = "ut01"
NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
BASE = "a" * 40
OTHER_BASE = "b" * 40
TAIL = "$ uv sync\n$ uv run pytest\nFAILED tests/test_app.py::test_x\n[torca] exit 1"
SIG = "$ uv run pytest\n[torca] exit 1"


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": INST},
            "projects": {
                "api": {"repo": "https://example.com/example-org/api.git", "publisher": "github"}
            },
            "publishers": {"github": {"type": "github"}},
        }
    )


class Env:
    def __init__(self, tmp_path: Path) -> None:
        self.store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
        self.tracker = TicketsTracker(store=self.store)
        self.io = FakePrefectIO(installation=INST, clock=lambda: NOW)
        self.io.add_deployment(INTAKE_DEPLOYMENT)
        self.notifier = FakeNotifier(tmp_path / "notices.json")
        self.config = _config()
        self.deps = ReportDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=self.io,
            clock=lambda: NOW,
            notifiers={"fake": self.notifier},
        )

    def ticket(self, base: str | None = None) -> int:
        """A new ticket of project ``api``, claimed and submitted for run 1 (what intake does)."""
        ticket, _ = self.store.add_ticket(
            project="api", title="Fix it", created_by="cli:tester", base=base
        )
        ref = ItemRef(tracker="tickets", id=str(ticket.id))
        item = self.tracker.get(ref)
        assert item is not None
        assert self.tracker.claim(item, f"intake-{ticket.id}", 1).ok
        item = self.tracker.get(ref)
        assert item is not None
        self.io.submit_job(resolve_job(item, "api", self.config, 1, INST))
        return ticket.id

    def fail_verify(self, ticket: int, base: str = BASE, tail: str = TAIL) -> None:
        result = JobResult(
            job_key=job_key(INST, "tickets", str(ticket), 1),
            outcome=Outcome.SUCCESS,
            host="worker-1",
            branch=f"torca/{ticket}-fix-it/r1",
            pr_url=f"https://example.com/example-org/api/pull/{ticket}",
            base_commit=base,
            verify=VerifyResult(ran=True, passed=False, tail=tail),
        )
        report_pass(result, self.deps)

    def finished(self, ticket: int, project: str = "api", **data: Any) -> None:
        """Store a ``job.finished`` event directly (only the fields the check reads)."""
        self.store.append_event(
            "job.finished",
            dedup_key=f"report:{ticket}:{len(self.store.list_events())}",
            ticket_id=ticket,
            data={"project": project, **data},
        )

    def check(self, base: str | None = BASE, sig: str | None = SIG) -> bool:
        return verify_pause.check(
            self.store,
            "api",
            base,
            sig,
            notify_cfg=self.config.notify,
            now=NOW,
            notifiers={"fake": self.notifier},
        )

    def pauses(self) -> list[Pause]:
        return self.io.read_pauses().pauses

    def notices(self) -> list[str]:
        return [n.body_md for n in self.notifier.sent() if n.kind == "verify_pause"]


def test_a_broken_other_base_sends_nothing(tmp_path: Path) -> None:
    env = Env(tmp_path)
    for ticket in [env.ticket(base="release/2") for _ in range(3)]:
        env.fail_verify(ticket)
    assert env.pauses() == []
    assert env.notices() == []

    own = [env.ticket() for _ in range(3)]
    for ticket in own:
        env.fail_verify(ticket, base="b" * 40)
    assert env.pauses() == []
    [body] = env.notices()
    assert "b" * 40 in body


def test_three_same_failures_send_one_notice_and_no_pause(tmp_path: Path) -> None:
    env = Env(tmp_path)
    tickets = [env.ticket() for _ in range(4)]
    for ticket in tickets[:2]:
        env.fail_verify(ticket)
    assert env.notices() == []

    env.fail_verify(tickets[2])
    assert env.pauses() == []
    [sent] = [n for n in env.notifier.sent() if n.kind == "verify_pause"]
    assert sent.severity == "warning"
    assert "paused" not in sent.title
    body = sent.body_md
    assert "uv run pytest" in body
    assert BASE in body
    assert ", ".join(str(t) for t in tickets[:3]) in body
    assert "Nothing was paused" in body
    assert "clean copy of the base commit" in body
    assert "torca pause repo:api" in body
    assert "is broken" not in body.replace("Either the base branch is broken", "")

    # A fourth failure and a replay send no second notice.
    env.fail_verify(tickets[3])
    env.fail_verify(tickets[2])
    assert env.pauses() == []
    assert len(env.notices()) == 1

    # The tickets themselves are handled as before: verify failed means a draft for review.
    for ticket in tickets:
        item = env.tracker.get(ItemRef(tracker="tickets", id=str(ticket)))
        assert item is not None
        assert item.state is ItemState.IN_REVIEW


def test_a_ready_ticket_still_starts_after_the_notice(tmp_path: Path) -> None:
    env = Env(tmp_path)
    for ticket in [env.ticket() for _ in range(3)]:
        env.fail_verify(ticket)
    assert len(env.notices()) == 1
    env.io.publish_host_report(
        HostReport(
            host="worker-1",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=10, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    waiting, _ = env.store.add_ticket(project="api", title="Next", created_by="cli:tester")
    intake_pass(
        IntakeDeps(
            config=env.config,
            tracker=env.tracker,
            prefect=env.io,
            store=env.store,
            clock=lambda: NOW,
            notifiers={"fake": env.notifier},
        )
    )
    item = env.tracker.get(ItemRef(tracker="tickets", id=str(waiting.id)))
    assert item is not None
    assert item.state is not ItemState.READY
    assert env.pauses() == []


def test_two_failures_send_nothing(tmp_path: Path) -> None:
    env = Env(tmp_path)
    for ticket in (env.ticket(), env.ticket()):
        env.fail_verify(ticket)
    assert env.pauses() == []
    assert env.notices() == []

    # The same ticket failing again does not count twice.
    env.finished(1, base_commit=BASE, verify_signature=SIG)
    assert not env.check()
    assert env.pauses() == []


@pytest.mark.parametrize("status", ["verify timed out after 1200 s", "exit 137"])
def test_overloaded_host_sends_nothing(tmp_path: Path, status: str) -> None:
    env = Env(tmp_path)
    for ticket in [env.ticket() for _ in range(4)]:
        env.fail_verify(ticket, tail=f"$ uv sync\n$ uv run pytest\n[torca] {status}")
    assert env.pauses() == []
    assert env.notices() == []


def test_different_base_commit_not_counted(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.finished(1, base_commit=BASE, verify_signature=SIG)
    env.finished(2, base_commit=BASE, verify_signature=SIG)
    env.finished(3, base_commit=OTHER_BASE, verify_signature=SIG)
    assert not env.check()
    assert not env.check(base=OTHER_BASE)
    # Only a ticket's newest result counts: ticket 1 has moved on to another base.
    env.finished(3, base_commit=BASE, verify_signature=SIG)
    env.finished(1, base_commit=OTHER_BASE, verify_signature=SIG)
    assert not env.check()
    assert env.pauses() == []


def test_different_command_not_counted(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.finished(1, base_commit=BASE, verify_signature=SIG)
    env.finished(2, base_commit=BASE, verify_signature=SIG)
    env.finished(3, base_commit=BASE, verify_signature="$ uv run mypy\n[torca] exit 1")
    env.finished(4, base_commit=BASE, verify_signature="$ uv run pytest\n[torca] exit 2")
    env.finished(5, project="web", base_commit=BASE, verify_signature=SIG)
    assert not env.check()
    assert not env.check(sig=None)
    assert env.pauses() == []


@pytest.mark.parametrize("set_by", ["cli", "verify_pause"])
def test_existing_pause_is_left_as_it_is(tmp_path: Path, set_by: str) -> None:
    """A pause of a person or of an earlier version stays; the notice is sent once."""
    env = Env(tmp_path)
    old = Pause(
        scope=PauseScope("repo", "api"),
        reason=PauseReason.MANUAL,
        since=NOW - timedelta(hours=1),
        until=None,
        set_by=set_by,
        auto_resume=False,
    )
    env.io.update_pauses(lambda e: e.model_copy(update={"pauses": [old]}))
    for ticket in (1, 2, 3):
        env.finished(ticket, base_commit=BASE, verify_signature=SIG)

    assert env.check()
    assert not env.check()
    assert env.pauses() == [old]
    assert len(env.notices()) == 1


def test_a_failed_send_is_retried_on_replay(tmp_path: Path) -> None:
    env = Env(tmp_path)
    for ticket in (1, 2, 3):
        env.finished(ticket, base_commit=BASE, verify_signature=SIG)
    env.notifier.set_failing()
    assert not env.check()
    assert env.notices() == []
    env.notifier.set_failing(False)
    assert env.check()
    assert not env.check()
    assert len(env.notices()) == 1
    assert env.pauses() == []


def test_signature_parsing() -> None:
    def sig(tail: str, *, ran: bool = True, passed: bool = False) -> str | None:
        return verify_pause.signature(VerifyResult(ran=ran, passed=passed, tail=tail))

    assert sig(TAIL) == SIG
    assert sig("$ make check\n[torca] signal 11") == "$ make check\n[torca] signal 11"
    # Timed out (before the command started, and while it ran) or killed: the host, not the base.
    assert sig("$ ok\n$ slow\n[torca] verify timed out after 600 s") is None
    assert sig("$ slow\npartial output\n[torca] verify timed out after 600 s") is None
    for status in ("signal 9", "signal 15", "exit 137", "exit 143"):
        assert sig(f"$ make check\n[torca] {status}") is None
    # Passed, did not run, or the tail lost a line: no signature.
    assert sig("$ uv run pytest\n5 passed", passed=True) is None
    assert sig("", ran=False) is None
    assert sig("...[truncated]... more output\n[torca] exit 1") is None
    assert sig("$ uv run pytest\nno status line") is None


# ----------------------------------------------------------------------- EVENT-TYPES


def test_signature_from_the_fields_of_the_result() -> None:
    new = VerifyResult(
        ran=True, passed=False, tail="", failed_command="uv run pytest", failed_status="exit 1"
    )
    old = VerifyResult(ran=True, passed=False, tail=TAIL)
    # A result of a new worker and one of an older worker count as the same failure.
    assert verify_pause.signature(new) == verify_pause.signature(old) == SIG
    # The fields win over a tail that lost its lines.
    cut = VerifyResult(
        ran=True, passed=False, tail="…", failed_command="make test", failed_status="exit 2"
    )
    assert verify_pause.signature(cut) == "$ make test\n[torca] exit 2"
    # A command of several lines: the tail gives its first line only, so the fields do too.
    lines = "make lint\nmake test"
    status = "[torca] exit 2"
    tail = VerifyResult(ran=True, passed=False, tail=f"$ {lines}\nboom\n{status}")
    fields = tail.model_copy(update={"failed_command": lines, "failed_status": "exit 2"})
    assert (
        verify_pause.signature(fields) == verify_pause.signature(tail) == f"$ make lint\n{status}"
    )


@pytest.mark.parametrize("status", ["timed out", "exit 137", "exit 143", "signal 9", "signal 15"])
def test_signature_from_fields_skips_host_trouble(status: str) -> None:
    verify = VerifyResult(ran=True, passed=False, failed_command="make", failed_status=status)
    assert verify_pause.signature(verify) is None


def test_mixed_old_and_new_worker_results_notify_together(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.fail_verify(env.ticket())  # an older worker: the tail only
    for _ in range(2):
        ticket = env.ticket()
        result = JobResult(
            job_key=job_key(INST, "tickets", str(ticket), 1),
            outcome=Outcome.SUCCESS,
            host="worker-1",
            branch=f"torca/{ticket}-fix-it/r1",
            base_commit=BASE,
            verify=VerifyResult(
                ran=True, passed=False, failed_command="uv run pytest", failed_status="exit 1"
            ),
        )
        report_pass(result, env.deps)
    assert len(env.notices()) == 1


def test_a_broken_newest_row_does_not_count_nor_lets_an_older_one_count(tmp_path: Path) -> None:
    env = Env(tmp_path)
    env.finished(1, base_commit=BASE, verify_signature=SIG)
    env.finished(1, base_commit=BASE, verify_signature=SIG, changed_files="not a list")
    env.finished(2, base_commit=BASE, verify_signature=SIG)
    env.finished(3, base_commit=BASE, verify_signature=SIG)
    assert env.check() is False  # tickets 2 and 3 only
    env.finished(4, base_commit=BASE, verify_signature=SIG)
    assert env.check() is True
