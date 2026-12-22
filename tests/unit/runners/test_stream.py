"""The generic ``StreamRunner`` (M2-E5-S1a): progress, cancel, time limit, no-result rule, versions.

The child is ``tests/fixtures/runner_output/stream/stub_agent.py``, a Python script that replays a
fixture of steps into the files a stream runner reads. No agent and no network.
"""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, ClassVar

import pytest

from torca.contracts.parts import Limits
from torca.host.process import ProcessHost
from torca.model import Outcome
from torca.plugins import CredentialPlan, HomeBind, RunContext, RunnerRequest, RunnerResult
from torca.runners.claude_agent.runner import ClaudeAgentRunner
from torca.runners.stream import StreamEnd, StreamEvidence, StreamRunner, no_result

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(60),
]

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "stream"
STUB = FIXTURES / "stub_agent.py"


class StubEvidence(StreamEvidence):
    ok: bool = False


class StubRunner(StreamRunner[StubEvidence]):
    """A stream runner over the stub agent; its mapping table has two rows."""

    provider: ClassVar[str] = "example"
    evidence_model = StubEvidence
    TESTED_VERSIONS: ClassVar[str] = ">=1.2,<2"

    def __init__(self, fixture: str) -> None:
        self.fixture = FIXTURES / f"{fixture}.jsonl"
        self.progress_interval_s = 0.0

    def argv(self, req: RunnerRequest) -> list[str]:
        return [sys.executable, "-I", str(STUB), str(self.fixture), str(req.log_dir)]

    def env(self, req: RunnerRequest) -> dict[str, str]:
        return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8"}

    def map_events(self, events: StubEvidence | None, end: StreamEnd) -> RunnerResult:
        if events is None:
            return no_result(end, runner_version="stub 1.2")
        if events.ok:
            return RunnerResult(outcome=Outcome.SUCCESS, detail="agent finished")
        return RunnerResult(outcome=Outcome.TASK_FAILED, detail="agent failed")


class Run:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.log_dir = tmp / "job" / "logs"
        (tmp / "job" / "repo").mkdir(parents=True)

    def __call__(
        self,
        fixture: str,
        *,
        timeout_s: int = 30,
        cancel: Callable[[], bool] | None = None,
    ) -> RunnerResult:
        req = RunnerRequest(
            job_key="inst:tickets:7:r1",
            workspace=self.tmp / "job" / "repo",
            prompt="Fix the bug.",
            model="stub",
            limits=Limits(timeout_s=timeout_s, max_turns=10),
            options={},
            log_dir=self.log_dir,
        )
        ctx = RunContext(
            process=ProcessHost(term_grace_s=2),
            emit=lambda kind, data: self.events.append((kind, dict(data))),
            cancel_requested=cancel or (lambda: False),
            log_dir=self.log_dir,
        )
        self.runner = StubRunner(fixture)
        return self.runner.run(req, ctx)

    def kinds(self, kind: str) -> list[dict[str, Any]]:
        return [d for k, d in self.events if k == kind]

    def grandchild(self) -> int:
        return int((self.log_dir / "grandchild.pid").read_text())


@pytest.fixture
def run(tmp_path: Path) -> Run:
    return Run(tmp_path)


def _gone(pid: int, wait_s: float = 5.0) -> bool:
    """True once ``pid`` no longer runs (gone or a zombie)."""
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        stat = Path(f"/proc/{pid}/stat")
        if stat.exists() and stat.read_text().rsplit(")", 1)[-1].split()[0] == "Z":
            return True
        time.sleep(0.05)
    return False


def test_progress_forwarded(run: Run) -> None:
    res = run("progress")
    assert res.outcome is Outcome.SUCCESS
    started = run.kinds("agent_started")
    assert len(started) == 1
    assert started[0]["pgid"] == run.runner.last_pgid
    turns = [d["turn"] for d in run.kinds("progress")]
    assert turns[-1] == 3  # the last line is forwarded after the child ends
    assert turns == sorted(set(turns))
    assert set(turns) <= {1, 2, 3}
    assert run.kinds("quota.warning") == [{"window": "five_hour", "utilization": 0.9}]


def test_cancel_signals_group(run: Run) -> None:
    def cancel() -> bool:
        return (run.log_dir / "grandchild.pid").exists()

    started = time.monotonic()
    res = run("hang", cancel=cancel)
    assert res.outcome is Outcome.CANCELLED
    assert time.monotonic() - started < 15
    grandchild = run.grandchild()
    # SIGTERM reached both the child and the grandchild: the whole group was signalled.
    assert (run.log_dir / f"term.{grandchild}").exists()
    assert len(list(run.log_dir.glob("term.*"))) == 2
    assert _gone(grandchild)


def test_timeout_kills_group(run: Run) -> None:
    res = run("hang", timeout_s=2)
    assert res.outcome is Outcome.TIMEOUT
    assert "2 s" in res.detail
    assert _gone(run.grandchild())


def test_no_result_event_infra_failure(run: Run) -> None:
    res = run("no_result")
    assert res.outcome is Outcome.INFRA_FAILURE
    assert res.error_kind == "no_result"
    assert "code 3" in res.detail
    assert "lost the connection" in res.detail
    assert res.runner_version == "stub 1.2"
    assert [d["turn"] for d in run.kinds("progress")] == [1]


def test_stale_result_is_not_read(run: Run) -> None:
    run.log_dir.mkdir(parents=True)
    (run.log_dir / "result.json").write_text('{"ok": true}')
    assert run("no_result").outcome is Outcome.INFRA_FAILURE


def test_version_outside_tested_range_soft_warning() -> None:
    runner = StubRunner("progress")
    assert runner.version_warning("1.2.0") is None
    assert runner.version_warning("1.9") is None
    assert runner.version_warning(None) is None
    warning = runner.version_warning("2.0.1")
    assert warning is not None
    assert "outside the tested range >=1.2,<2" in warning
    assert runner.version_warning("not-a-version") is not None
    StubRunner.TESTED_VERSIONS = ""
    try:
        assert runner.version_warning("9.9") is None
    finally:
        StubRunner.TESTED_VERSIONS = ">=1.2,<2"


def test_claude_agent_is_a_stream_runner() -> None:
    runner = ClaudeAgentRunner()
    assert isinstance(runner, StreamRunner)
    assert runner.provider == "anthropic"
    assert runner.version_warning("0.2.195") is None
    assert runner.version_warning("0.3.0") is not None


def test_credential_plan_binds() -> None:
    assert CredentialPlan().binds == []
    bind = HomeBind(path="~/.codex")
    assert bind.writable is False
    plan = CredentialPlan(binds=[bind, HomeBind(path="~/.gemini", writable=True)])
    assert [b.writable for b in plan.binds] == [False, True]
