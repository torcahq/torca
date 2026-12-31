"""Outcome policy (SPEC §9.1, §4.6 T3-T8, §4.8, R31): one decision per table row."""

import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path
from typing import Any, Literal

import pytest

from torca.config.schema import QuotaConfig, RetryConfig
from torca.contracts.cause import Cause
from torca.contracts.jobresult import DECLINE_PAUSED, DECLINE_SCOPE_HOST, JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef, QuotaKind, QuotaSignal
from torca.model import (
    ITEM_TRANSITIONS,
    Counted,
    Delivers,
    ItemState,
    Outcome,
    PauseReason,
    WorkItem,
)
from torca.policy import (
    BUDGET_ENFORCED,
    BUDGET_STOP_DETAIL,
    DECLINE_JITTER,
    HOST_LOST_DETAIL,
    PUBLISHER_AUTH_DETAIL,
    WORKFLOW_PUSH_DETAIL,
    Decision,
    decide,
    decline_backoff,
)

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
ROOT = Path(__file__).resolve().parents[2]
SPEC = JobSpec.model_validate(
    json.loads((ROOT / "tests" / "contracts" / "v1" / "jobspec.json").read_text(encoding="utf-8"))
)  # project "web", runner "claude", verify on_fail "draft_pr"
S = ItemState
O = Outcome  # noqa: E741 - short alias, as in the SPEC tables


def _result(outcome: Outcome, **kw: Any) -> JobResult:
    return JobResult(job_key=SPEC.job_key, outcome=outcome, host="worker-1", **kw)


def _item(state: ItemState = S.RUNNING, *, attempts: int = 0, infra: int = 0) -> WorkItem:
    return WorkItem(
        ref=ItemRef(tracker="tickets", id="42"),
        project="web",
        title="Fix login",
        created_at=NOW,
        updated_at=NOW,
        runs=2,
        attempts=attempts,
        infra_failures=infra,
        state=state,
    )


def _decide(
    result: JobResult,
    item: WorkItem | None = None,
    *,
    retry: RetryConfig | None = None,
    quota: QuotaConfig | None = None,
    spec: JobSpec = SPEC,
    on_no_changes: Literal["blocked", "done"] = "blocked",
    declines: int = 0,
) -> Decision:
    return decide(
        result,
        item or _item(),
        spec,
        retry or RetryConfig(),
        quota or QuotaConfig(),
        NOW,
        on_no_changes=on_no_changes,
        declines=declines,
    )


@dataclass(frozen=True)
class Row:
    """One §9.1 row (or one branch of it) and what the policy must answer."""

    outcome: Outcome
    target: ItemState | None
    counted: Counted
    release_to: str | None = None
    requeue: bool = False
    backoff_s: int | None = 0  # None: checked separately (jitter)
    pause: str | None = None
    notify: tuple[str, ...] = ()
    comment: str | None = None
    result: dict[str, Any] = field(default_factory=dict)
    attempts: int = 0
    infra: int = 0
    retry: dict[str, Any] = field(default_factory=dict)
    on_no_changes: Literal["blocked", "done"] = "blocked"
    declines: int = 0
    outcome_as: Outcome | None = None


PR = {"pr_url": "https://example.org/example-org/web/pull/7"}
FAILED_VERIFY = {"verify": {"ran": True, "passed": False, "tail": "1 failed"}}
QUOTA = {"quota": QuotaSignal(kind=QuotaKind.USAGE_WINDOW, resets_at=NOW + timedelta(hours=2))}

TABLE: dict[str, Row] = {
    # success
    "success_with_pr": Row(O.SUCCESS, S.IN_REVIEW, Counted.ATTEMPT, comment="summary", result=PR),
    "success_without_pr": Row(O.SUCCESS, S.DONE, Counted.ATTEMPT, comment="summary"),
    # no_changes
    "no_changes_blocked": Row(
        O.NO_CHANGES, S.BLOCKED, Counted.ATTEMPT, notify=("blocked",), comment="no_changes"
    ),
    "no_changes_done": Row(
        O.NO_CHANGES, S.DONE, Counted.ATTEMPT, comment="no_changes", on_no_changes="done"
    ),
    # task_failed: default task_attempts = 1 = no retry
    "task_failed_default_blocks": Row(
        O.TASK_FAILED, S.BLOCKED, Counted.ATTEMPT, notify=("blocked",), comment="blocked"
    ),
    "task_failed_retry": Row(
        O.TASK_FAILED,
        S.RETRY,
        Counted.ATTEMPT,
        release_to="retry",
        requeue=True,
        comment="retry",
        retry={"task_attempts": 2},
    ),
    "task_failed_exhausted": Row(
        O.TASK_FAILED,
        S.BLOCKED,
        Counted.ATTEMPT,
        notify=("blocked",),
        comment="blocked",
        attempts=1,
        retry={"task_attempts": 2},
    ),
    # timeout: same as task_failed
    "timeout_default_blocks": Row(
        O.TIMEOUT, S.BLOCKED, Counted.ATTEMPT, notify=("blocked",), comment="blocked"
    ),
    "timeout_retry": Row(
        O.TIMEOUT,
        S.RETRY,
        Counted.ATTEMPT,
        release_to="retry",
        requeue=True,
        comment="retry",
        retry={"task_attempts": 3},
        attempts=1,
    ),
    # verify failed
    "verify_failed_draft_pr": Row(
        O.SUCCESS,
        S.IN_REVIEW,
        Counted.ATTEMPT,
        comment="verify_failed",
        result={**PR, **FAILED_VERIFY},
    ),
    "verify_failed_fail": Row(
        O.TASK_FAILED,
        S.BLOCKED,
        Counted.ATTEMPT,
        notify=("blocked",),
        comment="blocked",
        result={"detail": "verify failed", **FAILED_VERIFY},
    ),
    # infra_failure: 60 s, 5 min, 15 min, then blocked
    "infra_first": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=60,
        comment="retry",
    ),
    "infra_second": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=300,
        comment="retry",
        infra=1,
    ),
    "infra_third": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=900,
        comment="retry",
        infra=2,
    ),
    "infra_exhausted": Row(
        O.INFRA_FAILURE,
        S.BLOCKED,
        Counted.INFRA,
        notify=("blocked",),
        comment="blocked",
        infra=3,
    ),
    # host lost / worker crashed: as infra_failure, immediate first time
    "host_lost_first": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=0,
        notify=("host_offline",),
        comment="retry",
        result={"detail": f"{HOST_LOST_DETAIL} lease expired"},
    ),
    "host_lost_again": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=300,
        notify=("host_offline",),
        comment="retry",
        result={"detail": f"{HOST_LOST_DETAIL} lease expired"},
        infra=1,
    ),
    # disk full during a job: as infra_failure
    "disk_full": Row(
        O.INFRA_FAILURE,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=60,
        comment="retry",
        result={"detail": "ENOSPC"},
    ),
    # quota_exhausted: released, runner pause, never counted
    "quota": Row(
        O.QUOTA_EXHAUSTED,
        S.READY,
        Counted.NONE,
        release_to="ready",
        pause="runner:claude",
        notify=("quota_pause",),
        comment="quota_pause",
        result=QUOTA,
        attempts=5,
        infra=5,
    ),
    # auth_expired (agent): released, no pause
    "auth_agent": Row(
        O.AUTH_EXPIRED,
        S.READY,
        Counted.NONE,
        release_to="ready",
        notify=("auth_expired",),
        comment="auth_expired",
        result={"detail": "authentication_failed"},
    ),
    # auth_expired (forge token): released, project pause
    "auth_publisher": Row(
        O.AUTH_EXPIRED,
        S.READY,
        Counted.NONE,
        release_to="ready",
        pause="repo:web",
        notify=("auth_expired",),
        comment="publisher_auth",
        result={"detail": f"{PUBLISHER_AUTH_DETAIL} push returned 403"},
    ),
    # declined: retried with a jittered delay, then infra_failure
    "declined": Row(
        O.DECLINED,
        S.RETRY,
        Counted.NONE,
        release_to="retry",
        requeue=True,
        backoff_s=None,
        declines=3,
    ),
    # A pause of the host alone (HOST-PAUSE-SAFE): uncounted, next run after decline_delay_s.
    "declined_host_paused": Row(
        O.DECLINED,
        S.RETRY,
        Counted.NONE,
        release_to="retry",
        requeue=True,
        backoff_s=None,
        declines=99,
        result={"decline_reason": DECLINE_PAUSED, "decline_scope": DECLINE_SCOPE_HOST},
    ),
    "declined_max_is_infra": Row(
        O.DECLINED,
        S.RETRY,
        Counted.INFRA,
        release_to="retry",
        requeue=True,
        backoff_s=60,
        comment="retry",
        declines=4,
        outcome_as=O.INFRA_FAILURE,
    ),
    "declined_max_infra_exhausted": Row(
        O.DECLINED,
        S.BLOCKED,
        Counted.INFRA,
        notify=("blocked",),
        comment="blocked",
        declines=4,
        infra=3,
        outcome_as=O.INFRA_FAILURE,
    ),
    # cancelled by the operator
    "cancelled": Row(O.CANCELLED, S.CANCELLED, Counted.NONE),
}


@pytest.mark.parametrize("name", list(TABLE))
def test_policy_table(name: str) -> None:
    row = TABLE[name]
    d = _decide(
        _result(row.outcome, **row.result),
        _item(attempts=row.attempts, infra=row.infra),
        retry=RetryConfig(**row.retry),
        on_no_changes=row.on_no_changes,
        declines=row.declines,
    )
    assert d.outcome is (row.outcome_as or row.outcome)
    assert d.target is row.target
    assert d.counted is row.counted
    assert d.release_to == row.release_to
    assert d.requeue is row.requeue
    if row.backoff_s is not None:
        assert d.backoff_s == row.backoff_s
    assert (None if d.pause is None else str(d.pause.scope)) == row.pause
    assert d.notify_kinds == row.notify
    assert d.comment_kind == row.comment
    # From `running` (after T2) every edge is in the state machine.
    assert d.allowed, d.transition
    assert d.transition is not None
    assert d.transition in ITEM_TRANSITIONS
    # The "counts as attempt" column follows SPEC §4.5.
    assert (d.counted is Counted.ATTEMPT) == (
        (row.outcome_as or row.outcome) in {O.SUCCESS, O.NO_CHANGES, O.TASK_FAILED, O.TIMEOUT}
    )


def test_policy_table_covers_every_outcome() -> None:
    assert {row.outcome for row in TABLE.values()} == set(Outcome)


def test_transition_numbers() -> None:
    expected = {
        "success_with_pr": "T4",
        "success_without_pr": "T5",
        "no_changes_done": "T5",
        "quota": "T6",
        "auth_agent": "T6",
        "infra_first": "T7",
        "declined": "T7",
        "infra_exhausted": "T8",
        "no_changes_blocked": "T8",
        "cancelled": "T13",
    }
    for name, spec_id in expected.items():
        transition = _decide_row(name).transition
        assert transition is not None, name
        assert transition.id == spec_id, name


def _decide_row(name: str) -> Decision:
    row = TABLE[name]
    return _decide(
        _result(row.outcome, **row.result),
        _item(attempts=row.attempts, infra=row.infra),
        retry=RetryConfig(**row.retry),
        on_no_changes=row.on_no_changes,
        declines=row.declines,
    )


def test_a_missing_base_blocks_at_once_without_a_retry() -> None:
    result = _result(O.TASK_FAILED, cause=Cause.BASE_MISSING, cause_paths=["release/9"])
    decision = _decide(result, _item(attempts=0))
    assert decision.target is S.BLOCKED
    assert not decision.requeue
    assert decision.comment_kind == "blocked"
    # An older worker's text says the same.
    legacy = _result(O.TASK_FAILED, detail="base_missing: base branch 'release/9' does not exist")
    assert _decide(legacy, _item(attempts=0)).target is S.BLOCKED
    # On another outcome it says nothing.
    other = _decide(_result(O.INFRA_FAILURE, cause=Cause.BASE_MISSING))
    assert other.target is not S.BLOCKED


def test_only_task_outcomes_block() -> None:
    """SPEC §9.1 rule: only task_failed, timeout and no_changes block on their own.

    infra_failure (and declined after max_declines, which becomes infra_failure) blocks only once
    its retries are used up (the table's "exhausted: blocked"); quota, auth and decline never do.
    """
    results = [
        _result(o, **extra)
        for o in Outcome
        for extra in (
            {},
            PR,
            QUOTA,
            {"detail": f"{PUBLISHER_AUTH_DETAIL} 401"},
            {"detail": f"{HOST_LOST_DETAIL} crashed"},
        )
    ]
    modes: tuple[Literal["blocked", "done"], ...] = ("blocked", "done")
    for result, attempts, infra, declines, done in product(
        results, (0, 1, 9), (0, 9), (0, 9), modes
    ):
        d = _decide(
            result,
            _item(attempts=attempts, infra=infra),
            on_no_changes=done,
            declines=declines,
        )
        if d.target is not S.BLOCKED:
            continue
        if result.outcome in {O.TASK_FAILED, O.TIMEOUT, O.NO_CHANGES}:
            continue
        # Any other blocked: an infra failure whose retries are used up.
        assert result.outcome in {O.INFRA_FAILURE, O.DECLINED}
        assert d.outcome is O.INFRA_FAILURE
        assert infra >= len(RetryConfig().infra_backoff)
        if result.outcome is O.DECLINED:
            assert declines + 1 >= RetryConfig().max_declines
    # On their own (fresh counters, first occurrence): only the three task outcomes block.
    blocking = {
        r.outcome
        for r in results
        if _decide(r, _item(), on_no_changes="blocked").target is S.BLOCKED
    }
    assert blocking == {O.TASK_FAILED, O.TIMEOUT, O.NO_CHANGES}
    for o in (O.QUOTA_EXHAUSTED, O.AUTH_EXPIRED, O.CANCELLED):
        for r in (r for r in results if r.outcome is o):
            assert _decide(r, _item(attempts=99, infra=99), declines=99).target is not S.BLOCKED


def test_quota_never_counts_attempt() -> None:
    for attempts, infra in product((0, 1, 5), (0, 3)):
        item = _item(attempts=attempts, infra=infra)
        for retry in (RetryConfig(), RetryConfig(task_attempts=1, infra_backoff=[])):
            d = _decide(_result(O.QUOTA_EXHAUSTED, **QUOTA), item, retry=retry)
            assert d.counted is Counted.NONE
            assert d.target is S.READY
            assert d.release_to == "ready"
            assert d.requeue is False
    # Also without a QuotaSignal.
    assert _decide(_result(O.QUOTA_EXHAUSTED)).counted is Counted.NONE


def test_quota_pause_until_resets_at_or_default() -> None:
    resets = NOW + timedelta(hours=3)
    d = _decide(
        _result(O.QUOTA_EXHAUSTED, quota=QuotaSignal(kind=QuotaKind.USAGE_WINDOW, resets_at=resets))
    )
    assert d.pause is not None
    assert str(d.pause.scope) == "runner:claude"
    assert d.pause.reason is PauseReason.QUOTA
    assert d.pause.since == NOW
    assert d.pause.until == resets
    assert d.pause.auto_resume is True
    assert d.pause.set_by == "report"

    quota_cfg = QuotaConfig(default_pause=900)
    for signal in (
        None,
        QuotaSignal(kind=QuotaKind.RATE_LIMIT),
        QuotaSignal(kind=QuotaKind.RATE_LIMIT, resets_at=NOW),  # not in the future
    ):
        d = _decide(_result(O.QUOTA_EXHAUSTED, quota=signal), quota=quota_cfg)
        assert d.pause is not None
        assert d.pause.until == NOW + timedelta(seconds=900)
        assert d.pause.auto_resume is True

    # A billing limit needs a person: no end, no auto-resume (SPEC §4.8).
    for resets_at in (None, NOW + timedelta(hours=1)):
        d = _decide(
            _result(
                O.QUOTA_EXHAUSTED, quota=QuotaSignal(kind=QuotaKind.BILLING, resets_at=resets_at)
            ),
            quota=quota_cfg,
        )
        assert d.pause is not None
        assert d.pause.reason is PauseReason.BILLING
        assert d.pause.until is None
        assert d.pause.auto_resume is False

    # The pause names the job's runner by its config name.
    other = SPEC.model_copy(update={"runner": SPEC.runner.model_copy(update={"name": "spare"})})
    d = _decide(_result(O.QUOTA_EXHAUSTED, **QUOTA), spec=other)
    assert d.pause is not None
    assert str(d.pause.scope) == "runner:spare"


def test_agent_auth_expired_creates_no_pause() -> None:
    for detail in ("", "authentication_failed", "api 401"):
        for item in (_item(), _item(S.CLAIMED), _item(attempts=3, infra=3)):
            d = _decide(_result(O.AUTH_EXPIRED, detail=detail), item)
            assert d.pause is None
            assert d.release_to == "ready"
            assert d.target is S.READY
            assert d.counted is Counted.NONE
            assert d.requeue is False
            assert d.notify_kinds == ("auth_expired",)
    # The publisher's 401/403 is the one auth outcome that pauses (its project, manual resume).
    d = _decide(_result(O.AUTH_EXPIRED, detail=f"{PUBLISHER_AUTH_DETAIL} clone returned 401"))
    assert d.pause is not None
    assert str(d.pause.scope) == "repo:web"
    assert d.pause.reason is PauseReason.AUTH
    assert d.pause.until is None
    assert d.pause.auto_resume is False


def _v12e_answer() -> bool:
    notes = (ROOT / "docs" / "agent-sdk-notes.md").read_text(encoding="utf-8")
    match = re.search(r"\*\*V12 \(e\) answer:\*\*\s*(yes|no)\b", notes)
    assert match, "docs/agent-sdk-notes.md records no V12 (e) answer"
    return match.group(1) == "yes"


def test_budget_stop_branch() -> None:
    """F18: the budget branch exists exactly when V12 (e) found the budget enforced."""
    assert _v12e_answer() is BUDGET_ENFORCED
    assert BUDGET_ENFORCED, "V12 (e) says yes: a run can be stopped by its budget"

    stop = _result(O.TASK_FAILED, detail=f"{BUDGET_STOP_DETAIL} (error_max_budget_usd)")
    d = _decide(stop)
    assert d.outcome is O.TASK_FAILED
    assert d.target is S.BLOCKED
    assert d.counted is Counted.ATTEMPT
    assert d.pause is None
    assert d.comment_kind == "budget_stop"
    assert d.notify_kinds == ("blocked",)
    # With retries left it is retried like any task failure.
    d = _decide(stop, retry=RetryConfig(task_attempts=2))
    assert (d.target, d.requeue, d.comment_kind) == (S.RETRY, True, "budget_stop")
    # A budget stop is never a quota pause, even if it arrives labelled as quota.
    d = _decide(_result(O.QUOTA_EXHAUSTED, detail=BUDGET_STOP_DETAIL, **QUOTA))
    assert d.outcome is O.TASK_FAILED
    assert d.pause is None
    assert d.counted is Counted.ATTEMPT
    assert d.target is S.BLOCKED


def test_paused_decline_never_counts_or_blocks() -> None:
    paused = _result(O.DECLINED, decline_reason=DECLINE_PAUSED)
    for declines in range(20):
        decision = _decide(paused, _item(attempts=99, infra=99), declines=declines)
        assert (decision.outcome, decision.target) == (O.DECLINED, S.READY)
        assert (decision.counted, decision.requeue) == (Counted.NONE, False)
        assert decision.notify_kinds == ()
    disk = _result(O.DECLINED, detail="guard failed: disk_free: 2 GB free")
    assert _decide(disk, declines=4).outcome is O.INFRA_FAILURE


def test_host_pause_declines_never_add_up_and_never_loop_fast() -> None:
    retry = RetryConfig()
    host_paused = _result(
        O.DECLINED, decline_reason=DECLINE_PAUSED, decline_scope=DECLINE_SCOPE_HOST
    )
    for declines in range(50):  # however many came before, it is never an infra failure
        d = _decide(host_paused, _item(attempts=99, infra=99), retry=retry, declines=declines)
        assert (d.outcome, d.target, d.counted) == (O.DECLINED, S.RETRY, Counted.NONE)
        assert d.requeue is True
        assert d.notify_kinds == ()
        # The next run waits decline_delay_s (± jitter): never offered again at once.
        assert d.backoff_s is not None
        assert d.backoff_s >= retry.decline_delay_s * (1 - DECLINE_JITTER)
    # Other declines still add up; an older worker's host-pause decline has no reason and counts.
    disk = _result(O.DECLINED, detail="guard failed: disk_free: 2 GB free")
    older = _result(O.DECLINED, detail="guard failed: pause: paused (host:worker-1): manual")
    for counted in (disk, older):
        assert _decide(counted, declines=retry.max_declines - 1).outcome is O.INFRA_FAILURE


def test_decline_backoff_is_jittered_and_stable() -> None:
    delay = RetryConfig().decline_delay_s
    low, high = delay * (1 - DECLINE_JITTER), delay * (1 + DECLINE_JITTER)
    values = {decline_backoff(f"torca:a1b2:tickets:{i}:r1", delay) for i in range(50)}
    assert all(low - 1 <= v <= high + 1 for v in values)
    assert len(values) > 5
    d1 = _decide(_result(O.DECLINED))
    d2 = _decide(_result(O.DECLINED))
    assert d1.backoff_s == d2.backoff_s
    assert low - 1 <= d1.backoff_s <= high + 1
    assert d1.notify_kinds == ()
    # max_declines = 0: the first decline is already an infra failure.
    d = _decide(_result(O.DECLINED), retry=RetryConfig(max_declines=0))
    assert d.outcome is O.INFRA_FAILURE


def test_item_still_claimed() -> None:
    """An outcome for an item still `claimed` (no T2): releases use T3; other edges are not in
    ITEM_TRANSITIONS yet (open point for M1-E7-S6)."""
    claimed = _item(S.CLAIMED)
    quota = _decide(_result(O.QUOTA_EXHAUSTED, **QUOTA), claimed)
    assert quota.transition is not None
    assert quota.transition.id == "T3"
    assert quota.allowed
    cancelled = _decide(_result(O.CANCELLED), claimed)
    assert cancelled.allowed
    assert cancelled.target is S.CANCELLED
    missing = {
        name: d.transition
        for name in ("declined", "infra_first", "task_failed_default_blocks", "success_with_pr")
        if not (d := _decide(_result(TABLE[name].outcome, **TABLE[name].result), claimed)).allowed
    }
    assert {(t.src, t.dst) for t in missing.values() if t} == {
        (S.CLAIMED, S.RETRY),
        (S.CLAIMED, S.BLOCKED),
        (S.CLAIMED, S.IN_REVIEW),
    }


def test_cancelled_item_is_left_alone() -> None:
    item = _item(S.CANCELLED)
    for outcome in Outcome:
        d = _decide(_result(outcome, **QUOTA), item)
        assert d.transition is None
        assert d.release_to is None
        assert d.requeue is False
    d = _decide(_result(O.QUOTA_EXHAUSTED, **QUOTA), item)
    assert d.pause is not None
    assert str(d.pause.scope) == "runner:claude"
    d = _decide(_result(O.AUTH_EXPIRED, detail=f"{PUBLISHER_AUTH_DETAIL} 403"), item)
    assert d.pause is not None
    assert str(d.pause.scope) == "repo:web"


def test_result_for_a_blocked_item_never_takes_the_landing_edge() -> None:
    """``blocked → done`` (T17) is in ITEM_TRANSITIONS for the landing proof only: a late result
    for a blocked item gets an unlisted edge, so it is not allowed."""
    blocked = _item(S.BLOCKED)
    for result in (_result(O.SUCCESS), _result(O.NO_CHANGES)):
        d = _decide(result, blocked, on_no_changes="done")
        assert d.transition is not None
        assert (d.transition.src, d.transition.dst, d.transition.id) == (S.BLOCKED, S.DONE, "T5")
        assert not d.allowed


def _repos_spec(**publish: Any) -> JobSpec:
    return SPEC.model_copy(
        update={"publish": SPEC.publish.model_copy(update={"type": "repos", **publish})}
    )


def test_repos_result_waits_in_review() -> None:
    """A torca repos result has a branch but no pull request until it is promoted (M1-E6-S10d)."""
    branch = {"branch": "torca/42-fix-login/r2", "commit": "a" * 40}
    decision = _decide(_result(O.SUCCESS, **branch), spec=_repos_spec())
    assert decision.transition is not None
    assert decision.transition.dst is S.IN_REVIEW
    assert decision.transition.id == "T4"
    # Without a branch, or pushed onto an existing branch, it is still T5 "done".
    assert _decide(_result(O.SUCCESS), spec=_repos_spec()).transition.dst is S.DONE  # type: ignore[union-attr]
    pushed = _decide(_result(O.SUCCESS, **branch), spec=_repos_spec(push_to="feature/x"))
    assert pushed.transition is not None
    assert pushed.transition.dst is S.DONE
    # A github result without a pull request is unchanged.
    assert _decide(_result(O.SUCCESS, **branch)).transition.dst is S.DONE  # type: ignore[union-attr]


def test_workflow_push_refused_blocks_at_once() -> None:
    detail = f"{WORKFLOW_PUSH_DETAIL} .github/workflows/ci.yml"
    decision = _decide(_result(O.TASK_FAILED, detail=detail), _item(attempts=0))
    assert decision.target is S.BLOCKED
    assert not decision.requeue
    assert decision.counted is Counted.ATTEMPT  # never an infra failure
    assert decision.notify_kinds == ("blocked",)


# --------------------------------------------------------------------- report and review tickets


def _delivering(delivers: str, **kw: Any) -> WorkItem:
    return _item(**kw).model_copy(update={"delivers": Delivers(delivers)})


@pytest.mark.parametrize("delivers", ["report", "review"])
@pytest.mark.parametrize("outcome", [O.SUCCESS, O.NO_CHANGES])
def test_report_with_an_answer_is_done(delivers: str, outcome: Outcome) -> None:
    text = "Found it.\nVERDICT: BLOCK\n" if delivers == "review" else "Found it."
    d = _decide(_result(outcome, summary_md=text), _delivering(delivers))
    assert d.target is S.DONE
    assert d.counted is Counted.ATTEMPT
    assert d.comment_kind == ("reviewed" if delivers == "review" else "reported")
    assert d.verdict == ("block" if delivers == "review" else None)


@pytest.mark.parametrize("delivers", ["report", "review"])
@pytest.mark.parametrize("outcome", [O.SUCCESS, O.NO_CHANGES])
def test_report_without_an_answer_is_blocked_not_retried(delivers: str, outcome: Outcome) -> None:
    d = _decide(_result(outcome, summary_md="  \n"), _delivering(delivers), on_no_changes="done")
    assert d.target is S.BLOCKED
    assert d.counted is Counted.ATTEMPT
    assert not d.requeue
    assert d.comment_kind == "no_answer"


@pytest.mark.parametrize("outcome", [O.SUCCESS, O.NO_CHANGES])
def test_review_without_a_verdict_is_blocked_not_retried(outcome: Outcome) -> None:
    d = _decide(_result(outcome, summary_md="Looks fine."), _delivering("review"))
    assert d.target is S.BLOCKED
    assert d.counted is Counted.ATTEMPT
    assert not d.requeue
    assert d.comment_kind == "no_verdict"


@pytest.mark.parametrize("delivers", ["report", "review"])
def test_report_task_failed_is_retried_as_today(delivers: str) -> None:
    retry = RetryConfig(task_attempts=3)
    result = _result(O.TASK_FAILED, summary_md="VERDICT: PASS")
    d = _decide(result, _delivering(delivers), retry=retry)
    assert d == _decide(result, _delivering("change"), retry=retry)
    assert d.target is S.RETRY
    assert d.requeue


def test_change_ticket_no_changes_still_follows_on_no_changes() -> None:
    d = _decide(_result(O.NO_CHANGES, summary_md="text"), _delivering("change"))
    assert d.target is S.BLOCKED
    assert d.comment_kind == "no_changes"
