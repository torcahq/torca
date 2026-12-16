import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import pytest

from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost
from torca.plugins import (
    Outcome,
    RunContext,
    Runner,
    RunnerRequest,
    RunnerResult,
    load,
)
from torca.redact import REDACTED, Redactor
from torca.testing.fake_agent import DEFAULT_TOKEN
from torca.testing.fake_runner import FakeRunner, Script, parse_script

from .conftest import git

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups")

TOKEN = "ghp_" + "FAKE" + "9" * 32


def make(
    workspace: Path,
    prompt: str = "do it",
    *,
    timeout_s: int = 60,
    options: dict | None = None,
    redactor: Redactor | None = None,
    cancelled: bool = False,
    job_key: str = "job-1",
) -> tuple[RunnerRequest, RunContext]:
    log_dir = workspace.parent / "logs"
    req = RunnerRequest(
        job_key=job_key,
        workspace=workspace,
        prompt=prompt,
        limits=Limits(timeout_s=timeout_s),
        options=options or {},
        log_dir=log_dir,
    )
    ctx = RunContext(
        process=ProcessHost(redactor=redactor or Redactor(), term_grace_s=1.0),
        emit=lambda _t, _d: None,
        cancel_requested=lambda: cancelled,
        log_dir=log_dir,
    )
    return req, ctx


def commits(workspace: Path) -> int:
    return int(git(workspace, "rev-list", "--count", "HEAD"))


def test_is_a_runner() -> None:
    assert isinstance(FakeRunner(), Runner)
    assert load("runner", "fake") is FakeRunner
    probe = FakeRunner().probe()
    assert probe.available
    assert probe.authenticated


@pytest.mark.parametrize(
    ("script", "outcome", "error_kind"),
    [
        ("success", Outcome.SUCCESS, None),
        ("no_changes", Outcome.NO_CHANGES, None),
        ("task_failed", Outcome.TASK_FAILED, "error_max_turns"),
        ("quota(resets_in=30)", Outcome.QUOTA_EXHAUSTED, "rate_limit"),
        ("auth_expired", Outcome.AUTH_EXPIRED, "authentication_failed"),
        ("hang(30)", Outcome.TIMEOUT, "timeout"),
        ("crash(exit=137)", Outcome.INFRA_FAILURE, "crash"),
        ("emit_secret", Outcome.SUCCESS, None),
    ],
)
def test_fake_runner_scripts(
    workspace: Path, script: str, outcome: Outcome, error_kind: str | None
) -> None:
    before = commits(workspace)
    # `hang` needs a short timeout; the other scripts finish by themselves.
    req, ctx = make(workspace, f"Fix it.\ntorca-fake: {script}\n", timeout_s=1)
    started = time.monotonic()
    result = FakeRunner().run(req, ctx)

    assert isinstance(result, RunnerResult)
    assert result.outcome is outcome
    assert result.error_kind == error_kind
    assert result.detail
    assert result.session_ref == "fake-job-1"
    wrote = outcome is Outcome.SUCCESS
    assert commits(workspace) == before + (1 if wrote else 0)
    assert (workspace / "fake-job-1.txt").exists() is wrote
    assert git(workspace, "status", "--porcelain") == ""
    if outcome is Outcome.QUOTA_EXHAUSTED:
        assert result.quota is not None
        assert result.quota.kind is QuotaKind.USAGE_WINDOW
        assert result.quota.resets_at is not None
        assert 0 < (result.quota.resets_at - datetime.now(UTC)).total_seconds() <= 30
    else:
        assert result.quota is None
    if script.startswith(("hang", "crash", "emit")):
        assert (req.log_dir / "agent.log").exists()
    else:
        assert not (req.log_dir / "agent.log").exists()  # ran in this process
    assert time.monotonic() - started < 30


def test_label_picks_script_and_default_is_success(workspace: Path) -> None:
    req, ctx = make(workspace, "no marker here", options={"labels": ["x", "fake:no_changes"]})
    assert FakeRunner().run(req, ctx).outcome is Outcome.NO_CHANGES
    req, ctx = make(workspace, "no marker here")
    assert FakeRunner().run(req, ctx).outcome is Outcome.SUCCESS


def test_prompt_line_wins_over_label(workspace: Path) -> None:
    req, ctx = make(workspace, "torca-fake: task_failed", options={"labels": ["fake:success"]})
    assert FakeRunner().run(req, ctx).outcome is Outcome.TASK_FAILED


def test_success_with_decide_line(workspace: Path) -> None:
    req, ctx = make(workspace, "torca-fake: success(decide=pick A, or B?)")
    result = FakeRunner().run(req, ctx)
    assert result.outcome is Outcome.SUCCESS
    assert "\nDECIDE: pick A, or B?" in result.summary_md


def test_bad_script_and_cancel(workspace: Path) -> None:
    req, ctx = make(workspace, "torca-fake: explode")
    assert FakeRunner().run(req, ctx).outcome is Outcome.INFRA_FAILURE
    req, ctx = make(workspace, "torca-fake: hang(", timeout_s=1)
    assert FakeRunner().run(req, ctx).error_kind == "bad_script"
    req, ctx = make(workspace, cancelled=True)
    assert FakeRunner().run(req, ctx).outcome is Outcome.CANCELLED
    assert not (workspace / "fake-job-1.txt").exists()


def test_success_outside_a_git_repo_is_an_infra_failure(tmp_path: Path) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    req, ctx = make(plain)
    result = FakeRunner().run(req, ctx)
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.error_kind == "fake_error"


def test_parse_script() -> None:
    assert parse_script("success") == Script("success")
    assert parse_script("quota(resets_in=5)") == Script("quota", {"resets_in": "5"})
    assert parse_script("hang(7)") == Script("hang", {"seconds": "7"})
    assert parse_script("crash(exit=2)") == Script("crash", {"exit": "2"})
    assert parse_script("success(decide=a, b)") == Script("success", {"decide": "a, b"})
    with pytest.raises(ValueError, match="not a fake script"):
        parse_script("Hang!")
    with pytest.raises(ValueError, match="bad argument"):
        parse_script("task_failed(1)")


def test_emit_secret_redacted_in_log(workspace: Path) -> None:
    redactor = Redactor()
    assert redactor.register(TOKEN)
    req, ctx = make(
        workspace, "torca-fake: emit_secret", options={"token": TOKEN}, redactor=redactor
    )
    result = FakeRunner().run(req, ctx)

    assert result.outcome is Outcome.SUCCESS
    files = [p for p in req.log_dir.rglob("*") if p.is_file()]
    assert files
    for path in files:
        assert TOKEN not in path.read_text(errors="replace"), path
    assert REDACTED in (req.log_dir / "agent.log").read_text()
    assert TOKEN not in result.model_dump_json()
    assert (workspace / "fake-job-1.txt").exists()


def test_emit_secret_default_token_has_the_fake_marker() -> None:
    assert "FAKE" in DEFAULT_TOKEN


def test_hang_killed_by_timeout(workspace: Path) -> None:
    req, ctx = make(workspace, "torca-fake: hang(300)", timeout_s=1)
    started = time.monotonic()
    result = FakeRunner().run(req, ctx)

    assert result.outcome is Outcome.TIMEOUT
    assert time.monotonic() - started < 20
    assert "timeout after" in (req.log_dir / "agent.log").read_text()


@pytest.mark.parametrize(("key", "outcome"), [
    ("torca:i:tickets:7:r1", Outcome.INFRA_FAILURE),
    ("torca:i:tickets:7:r2", Outcome.SUCCESS),
])  # fmt: skip
def test_crash_with_runs_crashes_only_in_early_runs(
    workspace: Path, key: str, outcome: Outcome
) -> None:
    req, ctx = make(workspace, "torca-fake: crash(exit=3, runs=1)", job_key=key)
    assert FakeRunner().run(req, ctx).outcome is outcome
