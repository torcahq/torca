"""The report pass (SPEC §3.3, §3.5, §4.6 T4-T8, §9.1, F16): real tickets store, fake Prefect."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_notifier import FakeNotifier
from torca_testing.fake_prefect_io import FakePrefectIO

from torca import queue_store
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.cause import Cause
from torca.contracts.jobresult import DECLINE_PAUSED, DECLINE_SCOPE_HOST, JobResult, VerifyResult
from torca.contracts.parts import ItemRef, QuotaKind, QuotaSignal, QuotaWindow, Usage
from torca.core.report import (
    FINISHED_EVENT,
    INTAKE_DEPLOYMENT,
    MAX_FLAGS,
    ReportDeps,
    ReportOutcome,
    changed_files,
    extract_flags,
    parse_job_key,
    report_pass,
    requeue_claim_id,
)
from torca.flows.job import no_token_hint
from torca.machines import MACHINES_VARIABLE, MachinesEnvelope
from torca.model import ItemState, Outcome, PauseReason, WorkItem, job_key
from torca.plugins import TrackerUnavailable
from torca.policy import HOST_LOST_DETAIL, PUBLISHER_AUTH_DETAIL
from torca.prefect_io import StateType
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

INST = "ut01"
NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
PR = "https://example.com/example-org/api/pull/7"


def _config(**extra: Any) -> TorcaConfig:
    data: dict[str, Any] = {
        "bridge": {"installation": INST},
        "projects": {
            "api": {"repo": "https://example.com/example-org/api.git", "publisher": "github"}
        },
        "publishers": {"github": {"type": "github"}},
    }
    data.update(extra)
    return TorcaConfig.model_validate(data)


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    io: FakePrefectIO
    notifier: FakeNotifier
    deps: ReportDeps
    clock: list[datetime]

    def item(self, ticket_id: int = 1) -> WorkItem:
        found = self.tracker.get(ItemRef(tracker="tickets", id=str(ticket_id)))
        assert found is not None
        return found

    def kinds(self, ticket_id: int = 1, kind: str | None = None) -> list[str]:
        events = self.store.ticket_events(ticket_id)
        return [e.kind for e in events if kind is None or e.kind == kind]

    def job_runs(self) -> list[str]:
        return sorted(
            r.idempotency_key or "" for r in self.io.runs.values() if r.deployment == "job/pool"
        )

    def intake_runs(self) -> int:
        return sum(1 for r in self.io.runs.values() if r.deployment == INTAKE_DEPLOYMENT)

    def report(self, result: JobResult) -> ReportOutcome:
        return report_pass(result, self.deps)


def _env(tmp_path: Path, config: TorcaConfig | None = None, **ticket: Any) -> Env:
    clock = [NOW]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    tracker = TicketsTracker(store=store)
    io = FakePrefectIO(installation=INST, clock=lambda: clock[0])
    io.add_deployment(INTAKE_DEPLOYMENT)
    notifier = FakeNotifier(tmp_path / "notices.json")
    cfg = config or _config()
    deps = ReportDeps(
        config=cfg,
        tracker=tracker,
        store=store,
        prefect=io,
        clock=lambda: clock[0],
        notifiers={"fake": notifier},
    )
    env = Env(store, tracker, io, notifier, deps, clock)
    store.add_ticket(project="api", title="Fix login", created_by="cli:tester", **ticket)
    _start_run(env, 1)
    return env


def _start_run(env: Env, run: int, claim_id: str | None = None) -> None:
    """What intake does: claim run ``run`` and submit its job run."""
    item = env.item()
    assert env.tracker.claim(item, claim_id or f"intake-{run}", run).ok
    env.io.submit_job(resolve_job(env.item(), "api", env.deps.config, run, INST))


def _key(run: int = 1, ticket_id: int = 1) -> str:
    return job_key(INST, "tickets", str(ticket_id), run)


def _result(outcome: Outcome, run: int = 1, **kw: Any) -> JobResult:
    kw.setdefault("host", "worker-1")
    return JobResult(job_key=_key(run), outcome=outcome, **kw)


# ------------------------------------------------------------------------------- criterion 1

QUOTA = QuotaSignal(kind=QuotaKind.USAGE_WINDOW, resets_at=NOW + timedelta(hours=2))
CASES: list[tuple[Outcome, dict[str, Any], ItemState, int]] = [
    # outcome, result fields, ticket state after, runs after
    (Outcome.SUCCESS, {"pr_url": PR, "branch": "torca/1-fix-login/r1"}, ItemState.IN_REVIEW, 1),
    (Outcome.NO_CHANGES, {}, ItemState.BLOCKED, 1),
    (Outcome.TASK_FAILED, {"detail": "verify failed"}, ItemState.BLOCKED, 1),
    (Outcome.TIMEOUT, {}, ItemState.BLOCKED, 1),
    (Outcome.INFRA_FAILURE, {"detail": "clone failed"}, ItemState.CLAIMED, 2),
    (Outcome.QUOTA_EXHAUSTED, {"quota": QUOTA}, ItemState.READY, 1),
    (Outcome.AUTH_EXPIRED, {}, ItemState.READY, 1),
    (Outcome.DECLINED, {"detail": "guard disk_free"}, ItemState.CLAIMED, 2),
    (Outcome.CANCELLED, {}, ItemState.CANCELLED, 1),
]


@pytest.mark.parametrize(
    ("outcome", "fields", "state", "runs"), CASES, ids=[c[0].value for c in CASES]
)
def test_outcome_to_ticket_state(
    tmp_path: Path, outcome: Outcome, fields: dict[str, Any], state: ItemState, runs: int
) -> None:
    env = _env(tmp_path)
    assert env.item().state is ItemState.CLAIMED  # The job flow does not report T2.

    out = env.report(_result(outcome, **fields))

    item = env.item()
    assert (out.state, item.state, item.runs) == (state, state, runs)
    assert len(env.kinds(kind="comment")) == 1
    if state is ItemState.CLAIMED:
        assert item.extra["claim_id"] == requeue_claim_id(_key(1))
        assert out.next_job_key == _key(2)
    else:
        assert item.extra["claim_id"] is None
        assert out.next_job_key is None
    counted_attempt = outcome in (
        Outcome.SUCCESS,
        Outcome.NO_CHANGES,
        Outcome.TASK_FAILED,
        Outcome.TIMEOUT,
    )
    assert item.attempts == (1 if counted_attempt else 0)
    assert item.infra_failures == (1 if outcome is Outcome.INFRA_FAILURE else 0)


def test_success_without_pr_is_done_and_stores_result(tmp_path: Path) -> None:
    env = _env(tmp_path)
    usage = Usage(cost_usd=1.25)
    env.report(_result(Outcome.SUCCESS, branch="torca/1-fix-login/r1", usage=usage))
    item = env.item()
    assert item.state is ItemState.DONE
    assert (item.extra["branch"], item.extra["cost_usd"]) == ("torca/1-fix-login/r1", 1.25)


def test_success_links_pr_and_stores_cost(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.SUCCESS, pr_url=PR, usage=Usage(cost_usd=0.5)))
    item = env.item()
    assert (item.extra["pr_url"], item.extra["cost_usd"]) == (PR, 0.5)
    comment = env.store.ticket_events(1)
    assert any(PR in e.body for e in comment if e.kind == "comment")


def test_finished_event_has_verify_and_summary(tmp_path: Path) -> None:
    env = _env(tmp_path)
    verify = VerifyResult(ran=True, passed=False, tail="1 failed")
    env.report(_result(Outcome.SUCCESS, pr_url=PR, verify=verify, summary_md="Fixed it."))
    found = [e for e in env.store.list_events(1) if e.type == FINISHED_EVENT]
    assert len(found) == 1
    data = found[0].data
    assert (data["verify_ran"], data["verify_passed"], data["summary_md"]) == (
        True,
        False,
        "Fixed it.",
    )


def test_changed_files_of_the_latest_run_are_stored(tmp_path: Path) -> None:
    env = _env(tmp_path)
    assert changed_files(env.store, 1) == []
    env.report(_result(Outcome.INFRA_FAILURE, changed_files=["old.py"]))
    assert changed_files(env.store, 1) == ["old.py"]
    env.report(_result(Outcome.SUCCESS, run=2, pr_url=PR, changed_files=["a.py", "b.py"]))
    assert changed_files(env.store, 1) == ["a.py", "b.py"]


def test_no_changes_done_when_project_says_so(tmp_path: Path) -> None:
    cfg = _config(
        projects={
            "api": {
                "repo": "https://example.com/example-org/api.git",
                "publisher": "github",
                "on_no_changes": "done",
            }
        }
    )
    env = _env(tmp_path, cfg)
    assert env.report(_result(Outcome.NO_CHANGES)).state is ItemState.DONE


def test_outcome_on_running_ticket_needs_no_t2(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.tracker.set_state(env.item().ref, ItemState.RUNNING)
    assert env.report(_result(Outcome.SUCCESS, pr_url=PR)).state is ItemState.IN_REVIEW


def test_result_of_cancelled_ticket_changes_no_state(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.tracker.cancel(env.item().ref, "not wanted")
    out = env.report(_result(Outcome.INFRA_FAILURE))
    assert out.state is ItemState.CANCELLED
    assert env.job_runs() == [_key(1)]


@pytest.mark.parametrize("first", [Outcome.NO_CHANGES, Outcome.TASK_FAILED])
@pytest.mark.parametrize("host", ["worker-1", "worker-2"])
def test_late_success_of_a_blocked_ticket_does_not_make_it_done(
    tmp_path: Path, first: Outcome, host: str
) -> None:
    """``blocked → done`` (T17) is the landing proof's edge only, never a job report's."""
    env = _env(tmp_path)
    assert env.report(_result(first)).state is ItemState.BLOCKED

    out = env.report(_result(Outcome.SUCCESS, host=host, branch="torca/1-fix-login/r1"))

    assert out.state is ItemState.BLOCKED
    assert env.item().state is ItemState.BLOCKED
    assert ItemState.DONE.value not in [
        e.data.get("to") for e in env.store.ticket_events(1) if e.data
    ]


def test_missing_ticket_does_nothing(tmp_path: Path) -> None:
    env = _env(tmp_path)
    result = JobResult(job_key=_key(1, ticket_id=99), outcome=Outcome.SUCCESS)
    out = env.report(result)
    assert out.state is None
    assert env.intake_runs() == 0


# ------------------------------------------------------------------------------- criterion 2

REPLAY_SUMMARY = "Changed the login form.\nDECIDE: keep the old endpoint?\nGAP: no test for SSO\n"


@pytest.mark.parametrize(
    ("outcome", "fields"),
    [
        (Outcome.INFRA_FAILURE, {"detail": "push failed"}),
        (Outcome.TASK_FAILED, {}),
        (Outcome.SUCCESS, {"pr_url": PR, "usage": Usage(cost_usd=2.0)}),
        (Outcome.QUOTA_EXHAUSTED, {"quota": QUOTA}),
    ],
    ids=["infra", "task_failed", "success", "quota"],
)
def test_replay_is_idempotent(tmp_path: Path, outcome: Outcome, fields: dict[str, Any]) -> None:
    env = _env(tmp_path)
    result = _result(outcome, summary_md=REPLAY_SUMMARY, **fields)

    first = env.report(result)
    events_before = env.store.ticket_events(1)
    pauses_before = env.io.read_pauses()
    env.clock[0] = NOW + timedelta(minutes=5)  # A flow retry comes later.
    second = env.report(result)

    assert (first.replayed, second.replayed) == (False, True)
    assert second.state is first.state
    assert env.store.ticket_events(1) == events_before
    assert len(env.kinds(kind="comment")) == 1
    assert len(env.kinds(kind="release")) == 1
    assert len(env.kinds(kind="flag")) == 2
    assert env.io.read_pauses() == pauses_before
    item = env.item()
    if outcome is Outcome.INFRA_FAILURE:
        assert env.job_runs() == [_key(1), _key(2)]
        assert (item.runs, item.infra_failures) == (2, 0 + 1)
    else:
        assert env.job_runs() == [_key(1)]
    if outcome is Outcome.SUCCESS:
        assert item.extra["cost_usd"] == 2.0
    finished = [e for e in env.store.list_events(1) if e.type == "job.finished"]
    assert len(finished) == 1
    assert len(env.notifier.sent()) == len({n.dedup_key for n in env.notifier.sent()})


def test_replay_after_crash_between_release_and_claim_finishes_requeue(tmp_path: Path) -> None:
    env = _env(tmp_path)
    result = _result(Outcome.INFRA_FAILURE)
    real_claim = env.tracker.claim
    env.tracker.claim = _raise(TrackerUnavailable("store is busy"))  # type: ignore[method-assign]
    with pytest.raises(TrackerUnavailable):
        env.report(result)
    assert env.item().state is ItemState.RETRY

    env.tracker.claim = real_claim  # type: ignore[method-assign]
    out = env.report(result)
    assert out.next_job_key == _key(2)
    assert env.item().state is ItemState.CLAIMED
    assert env.job_runs() == [_key(1), _key(2)]
    assert len(env.kinds(kind="release")) == 1


def test_stale_result_of_an_old_run_changes_no_state(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.INFRA_FAILURE))  # r1 → r2 claimed and submitted
    out = env.report(_result(Outcome.TASK_FAILED, run=1, host="other"))  # replayed r1 key
    assert out.state is ItemState.CLAIMED
    assert env.item().runs == 2


def test_a_late_review_of_an_older_run_is_not_kept(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review")
    env.report(_result(Outcome.INFRA_FAILURE))  # r1 → r2 claimed and submitted
    env.report(_result(Outcome.SUCCESS, host="other", summary_md="VERDICT: BLOCK\nNo."))
    assert env.store.reports(1) == []
    assert not env.kinds(kind="flag")
    assert env.item().state is ItemState.CLAIMED


# ------------------------------------------------------------------------------- criterion 3


def test_quota_adds_runner_pause_and_notifies_once(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.QUOTA_EXHAUSTED, quota=QUOTA))

    pauses = env.io.read_pauses().pauses
    assert len(pauses) == 1
    pause = pauses[0]
    assert (str(pause.scope), pause.reason, pause.until) == (
        "account:anthropic/main",
        PauseReason.QUOTA,
        NOW + timedelta(hours=2),
    )
    assert pause.auto_resume

    # The same result again, and another run on the same runner hitting the limit.
    env.report(_result(Outcome.QUOTA_EXHAUSTED, quota=QUOTA))
    _start_run(env, 2)
    env.clock[0] = NOW + timedelta(minutes=1)
    env.report(_result(Outcome.QUOTA_EXHAUSTED, run=2, quota=QUOTA))

    assert len(env.io.read_pauses().pauses) == 1
    quota_notices = [n for n in env.notifier.sent() if n.kind == "quota_pause"]
    assert len(quota_notices) == 1
    assert "account:anthropic/main" in quota_notices[0].title
    item = env.item()
    assert (item.state, item.attempts) == (ItemState.READY, 0)


def test_quota_pause_is_written_before_the_ticket_is_ready(tmp_path: Path) -> None:
    """Else an intake pass in between claims a run the worker declines (chaos C4 found it)."""
    env = _env(tmp_path)
    seen: list[ItemState] = []
    update = env.io.update_pauses

    def spy(fn: Any) -> Any:
        seen.append(env.item().state)
        return update(fn)

    env.io.update_pauses = spy  # type: ignore[method-assign]
    env.report(_result(Outcome.QUOTA_EXHAUSTED, quota=QUOTA))

    assert seen, "the pause was never written"
    assert ItemState.READY not in seen, seen
    assert env.item().state is ItemState.READY


def test_quota_without_reset_time_uses_default_pause(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.QUOTA_EXHAUSTED))
    (pause,) = env.io.read_pauses().pauses
    assert pause.until == NOW + timedelta(seconds=env.deps.config.quota.default_pause)


def test_blocked_and_auth_notices(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.TASK_FAILED, detail="tests red"))
    assert [n.kind for n in env.notifier.sent()] == ["blocked"]

    env2 = _env(tmp_path / "second")
    env2.report(_result(Outcome.AUTH_EXPIRED))
    (notice,) = env2.notifier.sent()
    assert (notice.kind, notice.dedup_key) == ("auth_expired", "auth_expired:worker-1:claude")
    assert env2.io.read_pauses().pauses == []


def test_host_lost_requeues_now_and_notifies(tmp_path: Path) -> None:
    env = _env(tmp_path)
    out = env.report(_result(Outcome.INFRA_FAILURE, detail=f"{HOST_LOST_DETAIL} worker-1"))
    assert out.next_job_key == _key(2)
    run = env.io.run_by_key(_key(2))
    assert run is not None
    assert run.expected_start_time == NOW
    assert [n.kind for n in env.notifier.sent()] == ["host_offline"]


# ------------------------------------------------------------------------------- criterion 4


def test_infra_requeue_next_run_with_backoff(tmp_path: Path) -> None:
    env = _env(tmp_path)
    out = env.report(_result(Outcome.INFRA_FAILURE, detail="clone failed"))

    assert out.next_job_key == _key(2)
    assert out.next_job_key.endswith(":r2")
    run = env.io.run_by_key(_key(2))
    assert run is not None
    first_backoff = env.deps.config.retry.infra_backoff[0]
    assert run.expected_start_time >= NOW + timedelta(seconds=first_backoff)
    assert run.state.type is StateType.SCHEDULED
    spec: Any = run.parameters["spec"]
    assert spec["run"] == 2
    assert spec["branch"].endswith("/r2")
    item = env.item()
    assert (item.state, item.runs, item.infra_failures) == (ItemState.CLAIMED, 2, 1)
    # The ticket never passed through `ready` (T7).
    moves = [e.data.get("to") for e in env.store.ticket_events(1) if "to" in e.data]
    assert "ready" not in moves[1:]


def test_requeued_run_has_the_tag_of_its_tickets_queue(tmp_path: Path) -> None:
    env = _env(tmp_path)
    config = env.deps.config
    queue_store.ensure_route_queues(env.store, config)
    nightly = queue_store.add_queue(env.store, "nightly", actor="cli:octo").queue.id
    queue_store.assign_queue(env.store, "nightly", projects=["api"], actor="cli:octo")
    env.report(_result(Outcome.INFRA_FAILURE, detail="clone failed"))
    run = env.io.run_by_key(_key(2))
    assert run is not None
    assert [t for t in run.tags if t.startswith("torca-queue:")] == [f"torca-queue:{nightly}"]


def test_requeued_run_of_a_bound_queue_is_marked(tmp_path: Path) -> None:
    """QUEUES-MACHINES: the next run of a ticket of a bound queue gets the marker too, so a worker
    that cannot read the bindings leaves it alone; a queue on any machine gets none."""
    env = _env(tmp_path)
    config = env.deps.config
    queue_store.ensure_route_queues(env.store, config)
    queue_store.add_queue(env.store, "gpu", actor="cli:octo", machines=["host:worker-1"])
    queue_store.assign_queue(env.store, "gpu", projects=["api"], actor="cli:octo")
    # The workers still have the bindings from before: the queue on any machine.
    q, _ = queue_store.find_queue(env.store, "gpu")
    old = MachinesEnvelope(queues={q.id: None})
    env.io.write_variable(MACHINES_VARIABLE, old.model_dump(mode="json", by_alias=True))
    env.report(_result(Outcome.INFRA_FAILURE, detail="clone failed"))
    run = env.io.run_by_key(_key(2))
    assert run is not None
    assert "torca-machines" in run.tags
    published = MachinesEnvelope.model_validate(env.io.read_variable(MACHINES_VARIABLE))
    assert published.bound() == {q.id: ["host:worker-1"]}
    queue_store.set_queue(env.store, "gpu", machines=None, actor="cli:octo")
    env.report(_result(Outcome.INFRA_FAILURE, run=2))
    again = env.io.run_by_key(_key(3))
    assert again is not None
    assert "torca-machines" not in again.tags


def test_second_infra_failure_uses_second_backoff(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.INFRA_FAILURE))
    env.report(_result(Outcome.INFRA_FAILURE, run=2))
    run = env.io.run_by_key(_key(3))
    assert run is not None
    assert run.expected_start_time == NOW + timedelta(seconds=300)


def test_declined_stays_claimed_with_next_run(tmp_path: Path) -> None:
    env = _env(tmp_path)
    out = env.report(_result(Outcome.DECLINED, detail="guard memory_free"))
    item = env.item()
    assert (item.state, item.runs, item.attempts, item.infra_failures) == (
        ItemState.CLAIMED,
        2,
        0,
        0,
    )
    assert out.next_job_key == _key(2)
    run = env.io.run_by_key(_key(2))
    assert run is not None
    delay = env.deps.config.retry.decline_delay_s
    assert NOW + timedelta(seconds=delay * 0.7 - 1) <= run.expected_start_time
    assert run.expected_start_time <= NOW + timedelta(seconds=delay * 1.3 + 1)


def test_declines_become_infra_after_max(tmp_path: Path) -> None:
    cfg = _config(retry={"max_declines": 2})
    env = _env(tmp_path, cfg)
    env.report(_result(Outcome.DECLINED))
    env.report(_result(Outcome.DECLINED, run=2))
    item = env.item()
    # The second decline is the second in a row: treated as an infra failure.
    assert (item.state, item.runs, item.infra_failures) == (ItemState.CLAIMED, 3, 1)


# ------------------------------------------------------------------------- declines for a pause


def test_paused_declines_count_nothing_and_never_block(tmp_path: Path) -> None:
    env = _env(tmp_path, _config(retry={"max_declines": 2}))
    for run in range(1, 9):
        if run > 1:
            _start_run(env, run)
        out = env.report(_result(Outcome.DECLINED, run=run, decline_reason=DECLINE_PAUSED))
        item = env.item()
        assert out.next_job_key is None
        assert (item.state, item.attempts, item.infra_failures) == (ItemState.READY, 0, 0)

    assert env.job_runs() == [_key(run) for run in range(1, 9)]  # nothing requeued here
    assert env.intake_runs() == 0  # the next poll is soon enough
    assert env.notifier.sent() == []


def test_paused_decline_neither_adds_to_nor_ends_a_row_of_declines(tmp_path: Path) -> None:
    env = _env(tmp_path, _config(retry={"max_declines": 2}))
    env.report(_result(Outcome.DECLINED, detail="guard disk_free"))
    env.report(_result(Outcome.DECLINED, run=2, decline_reason=DECLINE_PAUSED))
    _start_run(env, 3)
    env.report(_result(Outcome.DECLINED, run=3, detail="guard disk_free"))

    assert env.item().infra_failures == 1


def _host_paused(run: int) -> JobResult:
    return _result(
        Outcome.DECLINED,
        run=run,
        detail="guard failed: pause: paused (host:worker-1): manual",
        decline_reason=DECLINE_PAUSED,
        decline_scope=DECLINE_SCOPE_HOST,
    )


def test_host_pause_declines_never_add_up_and_wait_decline_delay(tmp_path: Path) -> None:
    env = _env(tmp_path, _config(retry={"max_declines": 2}))
    delay = env.deps.config.retry.decline_delay_s
    for run in range(1, 9):
        out = env.report(_host_paused(run))
        item = env.item()
        assert out.next_job_key == _key(run + 1)  # submitted here: intake knows no host pause
        assert (item.state, item.attempts, item.infra_failures) == (ItemState.CLAIMED, 0, 0)
        nxt = env.io.run_by_key(_key(run + 1))
        assert nxt is not None
        # Not offered again before decline_delay_s: no fast loop, whatever the host does.
        assert nxt.expected_start_time >= NOW + timedelta(seconds=delay * 0.7 - 1)
    assert env.intake_runs() == 0
    assert env.notifier.sent() == []

    # The row of ordinary declines is neither added to nor ended by them.
    env.report(_result(Outcome.DECLINED, run=9, detail="guard disk_free"))
    env.report(_host_paused(10))
    assert env.item().infra_failures == 0
    env.report(_result(Outcome.DECLINED, run=11, detail="guard disk_free"))
    assert env.item().infra_failures == 1


def test_an_older_workers_host_pause_decline_counts_as_before(tmp_path: Path) -> None:
    env = _env(tmp_path, _config(retry={"max_declines": 2}))
    older = "guard failed: pause: paused (host:worker-1): manual"
    env.report(_result(Outcome.DECLINED, detail=older))
    env.report(_result(Outcome.DECLINED, run=2, detail=older))
    assert env.item().infra_failures == 1


# ------------------------------------------------------------------------------- criterion 5


def test_flag_lines_extracted(tmp_path: Path) -> None:
    summary = "\n".join(
        [
            "Did the work.",
            "DECIDE: rename the module?",
            "  DECIDE: indented, not a flag",
            "- GAP: in a list, not a flag",
            "Note: GAP: in the middle, not a flag",
            "decide: lower case, not a flag",
            "GAP: no load test",
            "DECIDE: rename the module?",  # the same line again
            *[f"GAP: gap {i}" for i in range(15)],
        ]
    )
    flags = extract_flags(summary)
    assert flags[:2] == ["DECIDE: rename the module?", "GAP: no load test"]
    assert len(flags) == MAX_FLAGS
    assert all(f.startswith(("DECIDE:", "GAP:")) for f in flags)

    env = _env(tmp_path)
    out = env.report(_result(Outcome.SUCCESS, pr_url=PR, summary_md=summary))
    rows = [e for e in env.store.ticket_events(1) if e.kind == "flag"]
    assert [r.body for r in rows] == flags
    assert out.flags == tuple(flags)
    assert [t.id for t in env.store.tickets_needing_attention()] == [1]
    flag_notices = [n for n in env.notifier.sent() if n.kind == "flag"]
    assert len(flag_notices) == 1


def test_no_flags_no_attention(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.SUCCESS, pr_url=PR, summary_md="All good.\nDecide later."))
    assert env.kinds(kind="flag") == []
    assert env.store.tickets_needing_attention() == []
    assert env.notifier.sent() == []


# ------------------------------------------------------------------------------- criterion 6


def _raise(exc: Exception) -> Callable[..., Any]:
    def fail(*args: Any, **kwargs: Any) -> Any:
        raise exc

    return fail


@pytest.mark.parametrize("method", ["get", "comment", "release", "set_state"])
def test_tracker_unavailable_raises_for_flow_retry(tmp_path: Path, method: str) -> None:
    env = _env(tmp_path)
    result = _result(Outcome.SUCCESS, pr_url=PR)
    original = getattr(env.tracker, method)
    setattr(env.tracker, method, _raise(TrackerUnavailable("tracker is down")))
    with pytest.raises(TrackerUnavailable):
        env.report(result)

    # The flow retry, once the tracker is back, finishes the job exactly once.
    setattr(env.tracker, method, original)
    out = env.report(result)
    assert out.state is ItemState.IN_REVIEW
    assert len(env.kinds(kind="comment")) == 1
    assert len(env.kinds(kind="release")) == 1


def test_prefect_unavailable_raises(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.io.unavailable = True
    with pytest.raises(env.io.PrefectUnavailable):
        env.report(_result(Outcome.INFRA_FAILURE))


# ------------------------------------------------------------------------------- criterion 7


def test_triggers_intake(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.SUCCESS, pr_url=PR))
    assert env.intake_runs() == 1
    (run,) = [r for r in env.io.runs.values() if r.deployment == INTAKE_DEPLOYMENT]
    assert run.idempotency_key is None
    assert run.expected_start_time == NOW


def test_missing_intake_deployment_is_not_fatal(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.io.deployments.discard(INTAKE_DEPLOYMENT)
    assert env.report(_result(Outcome.SUCCESS, pr_url=PR)).state is ItemState.IN_REVIEW


# ----------------------------------------------------------------------------------- helpers


def test_parse_job_key() -> None:
    key = parse_job_key("torca:ut01:tickets:12:r3")
    assert (key.installation, key.tracker, key.id, key.run) == ("ut01", "tickets", "12", 3)
    assert parse_job_key("torca:ut01:gh:org:42:r1").id == "org:42"
    for bad in ("torca:ut01:tickets:12", "x:ut01:tickets:12:r1", "torca:ut01:tickets:12:rx"):
        with pytest.raises(ValueError, match="not a job key"):
            parse_job_key(bad)


def test_intake_deployment_is_prefect_io_constant() -> None:
    """One home for the served deployment names (M1-E3-S2): the report triggers that one."""
    from torca import prefect_io
    from torca.core import report as report_mod

    assert report_mod.INTAKE_DEPLOYMENT is prefect_io.INTAKE_DEPLOYMENT
    assert report_mod.ReportDeps.__dataclass_fields__["intake_deployment"].default == (
        prefect_io.INTAKE_DEPLOYMENT
    )


# ---------------------------------------------------------------------------- quota windows


def _windows(**used: float) -> list[QuotaWindow]:
    return [
        QuotaWindow(window=name, utilization=u, resets_at=NOW + timedelta(hours=3))
        for name, u in used.items()
    ]


def test_report_stores_windows(tmp_path: Path) -> None:
    env = _env(tmp_path)
    first = _result(
        Outcome.QUOTA_EXHAUSTED,
        quota=QUOTA,
        ended_at=NOW,
        windows=_windows(five_hour=0.5, seven_day=0.2),
    )
    env.report(first)
    stored = {(w.account, w.window): w.utilization for w in env.store.list_quota_windows()}
    assert stored == {("anthropic/main", "five_hour"): 0.5, ("anthropic/main", "seven_day"): 0.2}

    # A later run: the latest value wins, and a window it did not report is kept.
    _start_run(env, 2)
    env.clock[0] = NOW + timedelta(minutes=5)
    later = NOW + timedelta(minutes=5)
    env.report(_result(Outcome.SUCCESS, run=2, ended_at=later, windows=_windows(five_hour=0.9)))
    rows = {w.window: w for w in env.store.list_quota_windows()}
    assert rows["five_hour"].utilization == 0.9
    assert rows["five_hour"].seen_at == later
    assert rows["five_hour"].resets_at == NOW + timedelta(hours=3)
    assert rows["seven_day"].utilization == 0.2

    # The first report replayed does not undo the newer numbers.
    env.report(first)
    assert {w.window: w.utilization for w in env.store.list_quota_windows()} == {
        "five_hour": 0.9,
        "seven_day": 0.2,
    }


def test_report_without_windows_stores_none(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.SUCCESS))
    assert env.store.list_quota_windows() == []


def test_workflow_push_refused_comment_gives_the_next_step(tmp_path: Path) -> None:
    env = _env(tmp_path)
    _start_run(env, 1)
    detail = "workflow_push_refused: .github/workflows/ci.yml"
    env.report(_result(Outcome.TASK_FAILED, detail=detail))

    assert env.item().state is ItemState.BLOCKED
    (comment,) = [e.body for e in env.store.ticket_events(1) if e.kind == "comment"]
    assert "a maintainer must publish it with a token that has the Workflows permission" in comment
    assert detail in comment


def test_missing_base_comment_says_how_to_go_on(tmp_path: Path) -> None:
    from torca.contracts.cause import Cause

    env = _env(tmp_path)
    _start_run(env, 1)
    result = _result(Outcome.TASK_FAILED, cause=Cause.BASE_MISSING, cause_paths=["release/9"])
    env.report(result)

    assert env.item().state is ItemState.BLOCKED
    (comment,) = [e.body for e in env.store.ticket_events(1) if e.kind == "comment"]
    assert "the base branch `release/9` does not exist on the remote" in comment
    assert "Create the branch, then `torca ticket requeue 1`" in comment
    # A plain requeue keeps the base of the first claim, so a changed queue needs --reset.
    assert "change the queue's base, then `torca ticket requeue --reset 1`" in comment


# ----------------------------------------------------------------------- EVENT-TYPES


def _set_finished_data(env: Env, ticket_id: int, data: dict[str, Any]) -> None:
    """Replace the stored ``job.finished`` payload of ``ticket_id``, as another version wrote it."""
    import json

    with env.store.transaction() as db:
        db.execute(
            "UPDATE events SET data_json = ? WHERE type = 'job.finished' AND ticket_id = ?",
            (json.dumps(data), ticket_id),
        )


def test_finished_row_of_the_present_version_replays_the_same_decision(tmp_path: Path) -> None:
    env = _env(tmp_path)
    result = _result(Outcome.INFRA_FAILURE, detail="clone failed")
    first = env.report(result)
    (row,) = [e for e in env.store.list_events(1) if e.type == FINISHED_EVENT]
    # The row holds the keys the report always wrote, times as isoformat().
    assert row.data["decided_at"] == NOW.isoformat()
    assert {"decided", "counted", "notify", "comment", "release_to", "verify_signature"} <= set(
        row.data
    )
    second = env.report(result)
    assert second.replayed
    assert (second.state, second.error) == (first.state, None)
    assert env.job_runs() == [_key(1), _key(2)]


def test_finished_row_of_an_older_version_replays(tmp_path: Path) -> None:
    env = _env(tmp_path)
    result = _result(Outcome.TASK_FAILED)
    first = env.report(result)
    # Older versions stored neither account, cause nor verify_signature.
    (row,) = [e for e in env.store.list_events(1) if e.type == FINISHED_EVENT]
    old = {
        k: v
        for k, v in row.data.items()
        if k not in {"account", "cause", "cause_paths", "verify_signature", "changed_files"}
    }
    _set_finished_data(env, 1, old)
    again = env.report(result)
    assert (again.replayed, again.state, again.error) == (True, first.state, None)


@pytest.mark.parametrize(
    "change",
    [
        {"notify": ["a_newer_notice"]},
        {"comment": "a_newer_comment"},
        {"release_to": "elsewhere"},
        {"decided": "a_newer_outcome"},
        {"decided_at": None},
    ],
    ids=["notify", "comment", "release_to", "decided", "decided_at"],
)
def test_a_stored_plan_that_does_not_fit_stops_that_ticket_only(
    tmp_path: Path, change: dict[str, Any]
) -> None:
    env = _env(tmp_path)
    result = _result(Outcome.TASK_FAILED, summary_md="done")
    env.report(result)
    (row,) = [e for e in env.store.list_events(1) if e.type == FINISHED_EVENT]
    _set_finished_data(env, 1, {**row.data, **change})
    comments = len(env.kinds(kind="comment"))

    out = env.report(result)  # not raised: the flow does not retry it

    assert out.error is not None
    assert f"event {row.id} (job.finished)" in out.error
    assert next(iter(change)) in out.error
    assert out.as_dict()["error"] == out.error
    assert len(env.kinds(kind="comment")) == comments  # nothing more done for it
    flags = [e.body for e in env.store.ticket_events(1) if e.kind == "flag"]
    assert any(f.startswith("GAP: report ") for f in flags)

    # Another ticket is reported as usual.
    ticket, _ = env.store.add_ticket(project="api", title="Other", created_by="cli:tester")
    ref = ItemRef(tracker="tickets", id=str(ticket.id))
    item = env.tracker.get(ref)
    assert item is not None
    assert env.tracker.claim(item, "intake-x", 1).ok
    item = env.tracker.get(ref)
    assert item is not None
    env.io.submit_job(resolve_job(item, "api", env.deps.config, 1, INST))
    other = report_pass(
        JobResult(job_key=_key(1, ticket.id), outcome=Outcome.TASK_FAILED, host="w"), env.deps
    )
    assert (other.error, other.state) == (None, ItemState.BLOCKED)


def test_a_broken_finished_row_is_left_out_of_the_declines(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.store.append_event(
        FINISHED_EVENT, ticket_id=1, job_key=_key(5), data={"outcome": "declined", "cost_usd": "x"}
    )
    assert changed_files(env.store, 1) == []
    out = env.report(_result(Outcome.DECLINED, detail="guard disk_free"))
    assert out.state is ItemState.CLAIMED


def test_an_outcome_of_a_newer_version_ends_the_row_of_declines(tmp_path: Path) -> None:
    env = _env(tmp_path, _config(retry={"max_declines": 2}))
    env.report(_result(Outcome.DECLINED))
    env.store.append_event(
        FINISHED_EVENT, ticket_id=1, job_key=_key(9), data={"outcome": "some_future_outcome"}
    )
    env.report(_result(Outcome.DECLINED, run=2))
    assert env.item().infra_failures == 0  # one decline in a row, not two


def test_changed_files_of_a_broken_latest_run_are_not_those_of_an_older_one(tmp_path: Path) -> None:
    env = _env(tmp_path)
    env.report(_result(Outcome.INFRA_FAILURE, changed_files=["old.py"]))
    env.store.append_event(
        FINISHED_EVENT, ticket_id=1, job_key=_key(9), data={"changed_files": "not a list"}
    )
    assert changed_files(env.store, 1) == []


# ---------------------------------------------------------------------- report and review tickets


def test_review_pass_stores_one_report_verdict_and_flag_once(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review", from_ref="main")
    text = "Two problems.\nVERDICT: BLOCK\n"
    result = _result(Outcome.NO_CHANGES, summary_md=text, base_commit="abc123")

    first = env.report(result)
    env.clock[0] = NOW + timedelta(minutes=5)
    second = env.report(result)

    assert (first.replayed, second.replayed) == (False, True)
    assert env.item().state is ItemState.DONE
    reports = env.store.reports(1)
    assert len(reports) == 1
    assert (reports[0].verdict, reports[0].commit, reports[0].from_ref) == (
        "block",
        "abc123",
        "main",
    )
    assert reports[0].text == text
    assert not reports[0].truncated
    assert _verdict(env) == "block"
    flags = env.kinds(kind="flag")
    assert len(flags) == 1
    assert [t.id for t in env.store.tickets_needing_attention()] == [1]
    comment = next(e for e in env.store.ticket_events(1) if e.kind == "comment").body
    assert comment.startswith("Run r1: the review says BLOCK.")


def test_report_ticket_is_done_without_verdict(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="report")
    out = env.report(_result(Outcome.SUCCESS, summary_md="All is well."))
    assert out.state is ItemState.DONE
    assert _verdict(env) is None
    assert len(env.store.reports(1)) == 1
    assert env.store.tickets_needing_attention() == []
    comments = [e.body for e in env.store.ticket_events(1) if e.kind == "comment"]
    assert comments[0].startswith("Run r1 reported.")
    assert "The agent made commits; nothing was pushed" in comments[0]


def test_review_pass_is_done_and_not_flagged(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review")
    env.report(_result(Outcome.NO_CHANGES, summary_md="Fine.\nVERDICT: PASS"))
    assert _verdict(env) == "pass"
    assert env.kinds(kind="flag") == []
    assert env.store.tickets_needing_attention() == []


def test_review_without_verdict_is_blocked(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review")
    out = env.report(_result(Outcome.NO_CHANGES, summary_md="Fine."))
    assert out.state is ItemState.BLOCKED
    reports = env.store.reports(1)
    assert [(r.verdict, r.text) for r in reports] == [(None, "Fine.")]


def test_review_with_empty_answer_stores_nothing(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review")
    out = env.report(_result(Outcome.NO_CHANGES, summary_md="  \n"))
    assert out.state is ItemState.BLOCKED
    assert env.store.reports(1) == []


def test_failed_review_stores_nothing(tmp_path: Path) -> None:
    env = _env(tmp_path, delivers="review")
    env.report(_result(Outcome.INFRA_FAILURE, summary_md="Half an answer."))
    assert env.store.reports(1) == []


def test_change_ticket_no_changes_stays_blocked(tmp_path: Path) -> None:
    env = _env(tmp_path)
    out = env.report(_result(Outcome.NO_CHANGES, summary_md="Nothing to change."))
    assert out.state is ItemState.BLOCKED


def _verdict(env: Env) -> str | None:
    ticket = env.store.get_ticket(1)
    assert ticket is not None
    return ticket.verdict


def test_a_missing_token_is_told_apart_from_a_refused_one(tmp_path: Path) -> None:
    missing = no_token_hint("worker-1", "api")
    assert missing.startswith("no token")
    texts = {}
    for label, detail in (
        ("missing", f"{PUBLISHER_AUTH_DETAIL} {missing}"),
        ("refused", f"{PUBLISHER_AUTH_DETAIL} GitHub answered 401 for GET /user"),
    ):
        env = _env(tmp_path / label)
        env.report(_result(Outcome.AUTH_EXPIRED, cause=Cause.PUBLISHER_AUTH, detail=detail))
        (pause,) = env.io.read_pauses().pauses
        (notice,) = env.notifier.sent()
        comments = [e.body for e in env.store.ticket_events(1) if e.kind == "comment"]
        texts[label] = (pause.note, notice.body_md, comments[0])
    note, body, comment = texts["missing"]
    assert "has no token" in note
    assert "rejected" not in note
    assert body == "The worker had no token for the publisher."
    assert "had no token" in comment
    assert "rejected" not in comment
    note, body, comment = texts["refused"]
    assert "rejected its token" in note
    assert "rejected" in body
    assert "rejected" in comment
    assert "no token" not in note + body + comment
