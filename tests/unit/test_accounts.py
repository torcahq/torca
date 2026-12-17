"""Quota accounts keyed by provider (``account:<provider>/<label>``) and the per-account cap."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from torca.config.resolve import account_key, runner_provider
from torca.config.schema import QuotaConfig, TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef, QuotaKind, QuotaSignal
from torca.model import Outcome, Pause, PauseReason, PauseScope, WorkItem
from torca.pauses import covers
from torca.plan import Candidate, Plan, PlanInputs, plan
from torca.policy import quota_pause
from torca.store import QuotaWindowRow

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
UNTIL = NOW + timedelta(hours=2)

# Two Claude runner names on one subscription, and a Codex runner.
ACCOUNTS = {
    "claude-opus": "anthropic/main",
    "claude-sonnet": "anthropic/main",
    "codex": "openai/main",
}


def spec(id_: str = "1", runner: str = "claude-opus", *, provider: str | None = None) -> JobSpec:
    runner_part: dict[str, Any] = {"name": runner, "type": "fake", "limits": {"timeout_s": 60}}
    if provider is not None or runner in ACCOUNTS:
        prov, _, label = ACCOUNTS.get(runner, f"{provider}/main").partition("/")
        runner_part |= {"provider": provider or prov, "account": label}
    return JobSpec.model_validate(
        {
            "installation": "inst",
            "job_key": f"torca:inst:tickets:{id_}:r1",
            "item": {"tracker": "tickets", "id": id_, "title": "t"},
            "run": 1,
            "project": "web",
            "route": "default",
            "repo": {"url": "https://example.invalid/r.git", "base_branch": "main"},
            "branch": f"torca/{id_}",
            "prompt": "p",
            "runner": runner_part,
            "publish": {"publisher": "github"},
        }
    )


def cand(id_: str, runner: str) -> Candidate:
    item = WorkItem(
        ref=ItemRef(tracker="tickets", id=id_),
        project="web",
        title=f"t {id_}",
        priority=50,
        created_at=NOW - timedelta(hours=1, minutes=-int(id_)),
        updated_at=NOW,
    )
    return Candidate(item, spec(id_, runner))


def run(candidates: list[Candidate], **kw: Any) -> Plan:
    report = HostReport(
        host="h1",
        ts=NOW,
        accepting=True,
        routes=["default"],
        slots=SlotInfo(limit=10, used=0),
        runners={
            n: RunnerStatus(type="fake", available=True, authenticated=True) for n in ACCOUNTS
        },
    )
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=[],
            pauses=kw.pop("pauses", []),
            unstarted_by_route={},
            host_reports=[report],
            now=NOW,
            lookahead=0,
            max_claims_per_pass=100,
            report_interval_s=30.0,
            accounts=ACCOUNTS,
            **kw,
        )
    )


def ref(id_: str) -> ItemRef:
    return ItemRef(tracker="tickets", id=id_)


def quota_result(s: JobSpec) -> JobResult:
    signal = QuotaSignal(kind=QuotaKind.USAGE_WINDOW, resets_at=UNTIL)
    return JobResult(job_key=s.job_key, outcome=Outcome.QUOTA_EXHAUSTED, quota=signal)


def test_quota_pause_uses_account_scope() -> None:
    s = spec(runner="claude-opus")
    pause = quota_pause(quota_result(s), s, QuotaConfig(), NOW)
    assert str(pause.scope) == "account:anthropic/main"
    assert (pause.reason, pause.until, pause.auto_resume) == (PauseReason.QUOTA, UNTIL, True)

    # The provider comes from the runner class; a class without one uses its type.
    assert runner_provider("claude_agent") == "anthropic"
    assert runner_provider("shell") == "shell"
    assert runner_provider("fake") == "fake"
    cfg = TorcaConfig.model_validate(
        {"runners": {"claude": {"type": "claude_agent"}, "team": {"type": "fake", "account": "b"}}}
    )
    assert account_key(cfg, "claude") == "anthropic/main"
    assert account_key(cfg, "team") == "fake/b"

    # A spec written before account keys (no provider) keeps the runner pause.
    old = spec(runner="legacy")
    assert str(quota_pause(quota_result(old), old, QuotaConfig(), NOW).scope) == "runner:legacy"


def test_two_runners_share_account_pause() -> None:
    opus = spec("1", "claude-opus")
    pause = quota_pause(quota_result(opus), opus, QuotaConfig(), NOW)
    assert covers(pause, spec("2", "claude-sonnet"), "h1")

    out = run([cand("1", "claude-opus"), cand("2", "claude-sonnet")], pauses=[pause])
    assert out.selected == []
    expected = f"paused: account:anthropic/main until {UNTIL.isoformat()}"
    assert out.waiting == {ref("1"): expected, ref("2"): expected}


def test_other_provider_not_paused() -> None:
    opus = spec("1", "claude-opus")
    pause = quota_pause(quota_result(opus), opus, QuotaConfig(), NOW)
    assert not covers(pause, spec("2", "codex"), "h1")

    out = run([cand("1", "claude-opus"), cand("2", "codex")], pauses=[pause])
    assert [c.item.ref for c in out.selected] == [ref("2")]
    assert ref("1") in out.waiting


def test_reserve_by_account_key() -> None:
    def window(account: str) -> QuotaWindowRow:
        return QuotaWindowRow(account, "five_hour", 0.9, UNTIL, NOW)

    candidates = [cand("1", "claude-opus"), cand("2", "claude-sonnet"), cand("3", "codex")]
    out = run(candidates, quota_reserve=0.8, quota_windows=[window("anthropic/main")])
    assert [c.item.ref for c in out.selected] == [ref("3")]
    expected = f"quota reserve: anthropic/main five_hour 90% >= 80% until {UNTIL.isoformat()}"
    assert out.waiting == {ref("1"): expected, ref("2"): expected}

    # An old row keyed by a runner name no longer holds anything back.
    out = run(candidates, quota_reserve=0.8, quota_windows=[window("claude-opus")])
    assert len(out.selected) == 3


def test_max_concurrent_cap_reason() -> None:
    candidates = [cand("1", "claude-sonnet"), cand("2", "claude-opus"), cand("3", "codex")]
    out = run(
        candidates,
        running_by_runner={"claude-opus": 1, "codex": 5},
        max_concurrent={"anthropic/main": 2},
    )
    # One run of claude-opus is unfinished: one more on the account, of either runner name.
    assert [c.item.ref for c in out.selected] == [ref("1"), ref("3")]
    assert out.waiting == {ref("2"): "account anthropic/main at max_concurrent 2"}

    # Without a cap the account takes all.
    assert len(run(candidates, running_by_runner={"claude-opus": 1}).selected) == 3


def test_old_runner_scope_still_parses() -> None:
    scope = PauseScope.parse("runner:claude-opus")
    assert (scope.kind, scope.value) == ("runner", "claude-opus")
    old = Pause(scope=str(scope), reason=PauseReason.QUOTA, since=NOW, set_by="cli:u@h")
    assert covers(old, spec("1", "claude-opus"), "h1")
    assert not covers(old, spec("2", "claude-sonnet"), "h1")
    out = run([cand("1", "claude-opus"), cand("2", "claude-sonnet")], pauses=[old])
    assert [c.item.ref for c in out.selected] == [ref("2")]

    account = PauseScope.parse("account:anthropic/main")
    assert (account.kind, account.value, str(account)) == (
        "account",
        "anthropic/main",
        "account:anthropic/main",
    )
    for bad in ("account:anthropic", "account:a/b/c", "account:/main"):
        with pytest.raises(ValueError, match="pause scope"):
            PauseScope.parse(bad)
