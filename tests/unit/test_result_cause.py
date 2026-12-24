"""RESULT-CAUSE: a job result says why in ``cause``; the old text decides only without it.

For each cause: a new result (``cause`` set, the sentence reworded) and an older worker's result
(only the text) get the same decision.
"""

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from torca.config.schema import QuotaConfig, RetryConfig
from torca.contracts.cause import (
    BUDGET_STOP_DETAIL,
    CONFLICT_PREFIX,
    HOST_LOST_DETAIL,
    PUBLISHER_AUTH_DETAIL,
    WORKFLOW_PUSH_DETAIL,
    Cause,
    legacy_cause,
)
from torca.contracts.jobresult import DECLINE_PAUSED, DECLINE_SCOPE_HOST, JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef, QuotaKind, QuotaSignal
from torca.core.steps.landing_act import _paths
from torca.events import JobFinished
from torca.model import ItemState, Outcome, WorkItem
from torca.policy import (
    Decision,
    cause_for,
    cause_speaks_for,
    decide,
    is_paused,
    is_workflow_push_refused,
)

NOW = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
FIXTURES = Path(__file__).resolve().parents[1] / "contracts" / "v1"
SPEC = JobSpec.model_validate(json.loads((FIXTURES / "jobspec.json").read_text(encoding="utf-8")))
QUOTA = {"quota": QuotaSignal(kind=QuotaKind.USAGE_WINDOW, scope="five_hour")}
REWORDED = "something new to say, in other words"


def _result(outcome: Outcome, **kw: Any) -> JobResult:
    return JobResult(job_key=SPEC.job_key, outcome=outcome, host="worker-1", **kw)


def _item(state: ItemState = ItemState.RUNNING, *, attempts: int = 0, infra: int = 0) -> WorkItem:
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


RETRY = RetryConfig(task_attempts=3)
"""Retries left, so that a cause that blocks at once decides otherwise than a plain failure."""


def _decide(result: JobResult, item: WorkItem | None = None) -> Decision:
    return decide(result, item or _item(), SPEC, RETRY, QuotaConfig(), NOW)


# (name, outcome, old text, extra fields of both results, cause, item)
CASES: list[tuple[str, Outcome, str, dict[str, Any], Cause, WorkItem]] = [
    (
        "publisher_auth",
        Outcome.AUTH_EXPIRED,
        f"{PUBLISHER_AUTH_DETAIL} push returned 403",
        {},
        Cause.PUBLISHER_AUTH,
        _item(),
    ),
    (
        "publisher_auth_cancelled_item",
        Outcome.AUTH_EXPIRED,
        f"{PUBLISHER_AUTH_DETAIL} 401",
        {},
        Cause.PUBLISHER_AUTH,
        _item(ItemState.CANCELLED),
    ),
    (
        "workflow_push_refused",
        Outcome.TASK_FAILED,
        f"{WORKFLOW_PUSH_DETAIL} .github/workflows/ci.yml",
        {},
        Cause.WORKFLOW_PUSH_REFUSED,
        _item(),
    ),
    (
        "budget_stop",
        Outcome.TASK_FAILED,
        f"{BUDGET_STOP_DETAIL} (error_max_budget_usd)",
        {},
        Cause.BUDGET_STOP,
        _item(),
    ),
    (
        "budget_stop_last_attempt",
        Outcome.TASK_FAILED,
        BUDGET_STOP_DETAIL,
        {},
        Cause.BUDGET_STOP,
        _item(attempts=2),
    ),
    (
        "budget_stop_as_quota",
        Outcome.QUOTA_EXHAUSTED,
        BUDGET_STOP_DETAIL,
        QUOTA,
        Cause.BUDGET_STOP,
        _item(),
    ),
    (
        "host_lost",
        Outcome.INFRA_FAILURE,
        f"{HOST_LOST_DETAIL} host-a not seen since never",
        {},
        Cause.HOST_LOST,
        _item(),
    ),
    (
        "host_lost_exhausted",
        Outcome.INFRA_FAILURE,
        f"{HOST_LOST_DETAIL} crashed",
        {},
        Cause.HOST_LOST,
        _item(infra=10),
    ),
    (
        "paused",
        Outcome.DECLINED,
        "guard failed: pause: project web is paused",
        {"decline_reason": DECLINE_PAUSED},
        Cause.PAUSED,
        _item(),
    ),
    (
        "paused_host",
        Outcome.DECLINED,
        "guard failed: pause: host worker-1 is paused",
        {"decline_reason": DECLINE_PAUSED, "decline_scope": DECLINE_SCOPE_HOST},
        Cause.PAUSED,
        _item(),
    ),
]


@pytest.mark.parametrize(
    ("outcome", "text", "extra", "cause", "item"),
    [c[1:] for c in CASES],
    ids=[c[0] for c in CASES],
)
def test_new_and_old_result_decide_the_same(
    outcome: Outcome, text: str, extra: dict[str, Any], cause: Cause, item: WorkItem
) -> None:
    old = _result(outcome, detail=text, **extra)
    new = _result(outcome, detail=text, cause=cause, **extra)
    reworded = _result(outcome, detail=REWORDED, cause=cause, **extra)
    plain = _result(outcome, detail=REWORDED, **{k: v for k, v in extra.items() if k == "quota"})

    assert old.cause is None
    assert cause_for(old) is cause_for(new) is cause_for(reworded) is cause
    assert _decide(old, item) == _decide(new, item) == _decide(reworded, item)
    # And the cause matters: without it (and without the old text) the decision differs. A
    # decline for a host pause decides like any decline; the report counts it apart (is_paused).
    assert cause_for(plain) is None
    if extra.get("decline_scope") != DECLINE_SCOPE_HOST:
        assert _decide(plain, item) != _decide(reworded, item)


def test_the_cause_decides_not_the_sentence() -> None:
    # A text that once meant one thing does not override the cause the worker set.
    result = _result(
        Outcome.INFRA_FAILURE, detail=f"{BUDGET_STOP_DETAIL}, oddly", cause=Cause.HOST_LOST
    )
    assert cause_for(result) is Cause.HOST_LOST
    assert "host_offline" in _decide(result).notify_kinds


def test_a_cause_on_another_outcome_is_ignored() -> None:
    result = _result(Outcome.TASK_FAILED, detail="tests failed", cause=Cause.HOST_LOST)
    assert cause_for(result) is None
    assert _decide(result) == _decide(_result(Outcome.TASK_FAILED, detail="tests failed"))


def test_report_reads_the_cause() -> None:
    wf = _result(Outcome.TASK_FAILED, detail=REWORDED, cause=Cause.WORKFLOW_PUSH_REFUSED)
    assert is_workflow_push_refused(wf)
    assert is_workflow_push_refused(
        _result(Outcome.TASK_FAILED, detail=f"{WORKFLOW_PUSH_DETAIL} x")
    )
    assert is_paused(_result(Outcome.DECLINED, detail=REWORDED, cause=Cause.PAUSED))
    assert is_paused(_result(Outcome.DECLINED, decline_reason=DECLINE_PAUSED))
    assert not is_paused(_result(Outcome.DECLINED, detail="no free slot"))


def test_every_cause_has_a_row() -> None:
    for cause in Cause:
        for outcome in Outcome:
            assert isinstance(cause_speaks_for(cause, outcome), bool)


# ------------------------------------------------------------------------------- merge conflict


def test_merge_conflict_paths_from_new_and_old_events() -> None:
    def _paths_of(data: Mapping[str, object]) -> list[str]:
        return _paths(JobFinished.model_validate(data))

    old = {"outcome": "task_failed", "detail": f"{CONFLICT_PREFIX}x.py, y.py"}
    new = {
        "outcome": "task_failed",
        "detail": f"{CONFLICT_PREFIX}x.py, y.py",
        "cause": "merge_conflict",
        "cause_paths": ["x.py", "y.py"],
    }
    reworded = {**new, "detail": "the merge stopped on two files"}
    assert _paths_of(old) == _paths_of(new) == _paths_of(reworded) == ["x.py", "y.py"]
    # A path with a comma survives only as a typed fact.
    assert _paths_of({**new, "cause_paths": ["a,b.py"]}) == ["a,b.py"]
    assert _paths_of({"outcome": "task_failed", "detail": "git merge failed: boom"}) == []
    other = {**new, "cause": "host_lost"}
    assert _paths_of(other) == []


def test_merge_conflict_from_a_job_result() -> None:
    result = _result(
        Outcome.TASK_FAILED, detail=REWORDED, cause=Cause.MERGE_CONFLICT, cause_paths=["a.py"]
    )
    assert result.why() == (Cause.MERGE_CONFLICT, ["a.py"])
    old = _result(Outcome.TASK_FAILED, detail=f"{CONFLICT_PREFIX}a.py")
    assert old.why() == (Cause.MERGE_CONFLICT, ["a.py"])


# ------------------------------------------------------------------------------------ the wire


def test_legacy_cause_reads_every_old_prefix() -> None:
    assert legacy_cause(f"{PUBLISHER_AUTH_DETAIL} 401") == (Cause.PUBLISHER_AUTH, [])
    assert legacy_cause(f"{WORKFLOW_PUSH_DETAIL} a.yml, b.yml") == (
        Cause.WORKFLOW_PUSH_REFUSED,
        ["a.yml", "b.yml"],
    )
    assert legacy_cause(f"{CONFLICT_PREFIX}x.py") == (Cause.MERGE_CONFLICT, ["x.py"])
    assert legacy_cause(f"{BUDGET_STOP_DETAIL} (x)") == (Cause.BUDGET_STOP, [])
    assert legacy_cause(f"{HOST_LOST_DETAIL} gone") == (Cause.HOST_LOST, [])
    assert legacy_cause("anything", DECLINE_PAUSED) == (Cause.PAUSED, [])
    assert legacy_cause("tests failed") == (None, [])


def _fixture() -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / "jobresult.json").read_text(encoding="utf-8"))
    return data


def test_major_1_fixture_loads_without_a_cause() -> None:
    result = JobResult.model_validate(_fixture())
    assert result.cause is None
    assert result.cause_paths == []
    assert result.why() == (None, [])


def test_cause_round_trips() -> None:
    data = {**_fixture(), "cause": "merge_conflict", "cause_paths": ["a.py"]}
    result = JobResult.model_validate(data)
    assert result.cause is Cause.MERGE_CONFLICT
    again = JobResult.model_validate_json(result.model_dump_json(by_alias=True))
    assert again == result
    assert json.loads(result.model_dump_json(by_alias=True))["cause"] == "merge_conflict"


def test_an_unknown_cause_loads_as_none() -> None:
    data = {**_fixture(), "cause": "solar_flare_in_v1_9", "cause_paths": ["x"]}
    result = JobResult.model_validate(data)
    assert result.cause is None
    assert result.cause_paths == []
    assert result.outcome is Outcome.QUOTA_EXHAUSTED  # the rest of the result is untouched
    assert cause_for(result) is None
    assert Cause.read("solar_flare_in_v1_9") is None
    assert Cause.read(17) is None


def test_long_cause_paths_are_cut() -> None:
    result = _result(
        Outcome.TASK_FAILED, cause=Cause.MERGE_CONFLICT, cause_paths=[f"f{i}" for i in range(500)]
    )
    assert len(result.cause_paths) == 100
    assert result.cause_paths[-1] == "…"
