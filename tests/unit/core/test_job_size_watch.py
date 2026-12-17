"""``[guards] max_workspace_gb``: a job whose workspace grows past it ends ``infra_failure``."""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core import test_job as tj
from tests.unit.core.test_job import Ports, host, make_spec, run
from torca.contracts.jobspec import JobSpec
from torca.core import job as job_mod
from torca.host import size_watch as sw_mod
from torca.model import Outcome
from torca.plugins import CredentialPlan, RunContext, RunnerProbe, RunnerRequest, RunnerResult

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

BIG = 4 * 1024 * 1024
LIMIT_GB = 0.002  # about 2 MiB: more than the tiny clone, less than BIG


class Writer:
    """Writes a real (not sparse) file, then waits for a cancel and claims success."""

    def __init__(self) -> None:
        self.saw_cancel = False

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        (req.workspace / "data.bin").write_bytes(b"\x01" * BIG)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if ctx.cancel_requested():
                self.saw_cancel = True
                break
            time.sleep(0.01)
        return RunnerResult(outcome=Outcome.SUCCESS, detail="done")


class Publisher:
    def __init__(self) -> None:
        self.calls = 0

    def git_auth(self, _repo: Any) -> None:
        return None

    def publish(self, *_a: Any, **_kw: Any) -> Any:
        self.calls += 1
        raise AssertionError("must not publish")


# The bare repository, scratch, state and environment fixtures of the job tests.
remote = tj.remote
env = tj.env
state = tj.state
scratch = tj.scratch


@pytest.fixture(autouse=True)
def fast_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(job_mod, "SIZE_WATCH_S", 0.02)


def test_workspace_size_watch_kills_job(
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started: list[sw_mod.SizeWatch] = []
    real_start = sw_mod.SizeWatch.start

    def start(self: sw_mod.SizeWatch) -> sw_mod.SizeWatch:
        started.append(self)
        return real_start(self)

    monkeypatch.setattr(sw_mod.SizeWatch, "start", start)
    runner, publisher = Writer(), Publisher()
    ports = Ports()
    spec: JobSpec = make_spec(remote)
    result = run(
        spec,
        ports,
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(guards={"max_workspace_gb": LIMIT_GB}),
        runner_factory=lambda _setup: runner,
        publisher_factory=lambda _spec: publisher,
    )

    assert runner.saw_cancel
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail == f"workspace over {LIMIT_GB:g} GB"
    assert [r.outcome for r in ports.reports] == [Outcome.INFRA_FAILURE]
    assert publisher.calls == 0
    assert result.branch is None
    assert result.pr_url is None
    assert len(started) == 1
    assert not started[0].alive  # stopped in the finally


def test_no_limit_no_thread(
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def boom(*_a: Any, **_kw: Any) -> None:
        raise AssertionError("no SizeWatch without max_workspace_gb")

    monkeypatch.setattr(job_mod, "SizeWatch", boom)
    before = {t.name for t in threading.enumerate()}
    ports = Ports()
    result = run(make_spec(remote, "success"), ports, state=state, scratch=scratch, env=env)

    assert result.outcome is Outcome.SUCCESS
    assert "torca-size-watch" not in before | {t.name for t in threading.enumerate()}
