"""JOB-USAGE: the job core measures each job whose agent ran and records it per project."""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
import textwrap
import threading
from pathlib import Path
from typing import Any

import pytest

from torca.config.schema import HostConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.core import job as job_mod
from torca.core.job import run_job
from torca.host.guards import GuardResult
from torca.host.usage import UsageStore, repo_key
from torca.model import JobPhase, Outcome
from torca.plugins import CredentialPlan, RunContext, RunnerProbe, RunnerRequest, RunnerResult
from torca.testing.fake_publisher import FakePublisher

pytestmark = [
    pytest.mark.skipif(not Path("/proc/self/smaps_rollup").exists(), reason="Linux /proc only"),
    pytest.mark.timeout(120),
]

MB = 1024 * 1024
GIT = shutil.which("git") or "git"
SLUG = "example-org/web"

# Allocates and touches <mb> MB, creates <ready> (optional), waits for <others> (optional), then
# holds the memory for <hold> seconds.
HOLD = textwrap.dedent(
    """
    import os, sys, time
    mb, hold = int(sys.argv[1]), float(sys.argv[2])
    b = bytearray(mb * 1024 * 1024)
    for i in range(0, len(b), 4096):
        b[i] = 1
    if len(sys.argv) > 3:
        open(sys.argv[3], "w").close()
    deadline = time.monotonic() + 30
    for path in sys.argv[4:]:
        while not os.path.exists(path) and time.monotonic() < deadline:
            time.sleep(0.05)
    time.sleep(hold)
    """
)


class Ports:
    def __init__(self, guards: list[GuardResult] | None = None) -> None:
        self.guard_results = guards or []
        self.reports: list[JobResult] = []
        self.declines: list[str] = []
        self.cancel = threading.Event()

    def guards(self) -> list[GuardResult]:
        return self.guard_results

    def decline(self, reason: str) -> None:
        self.declines.append(reason)

    def report(self, result: JobResult) -> None:
        self.reports.append(result)

    def set_phase(self, phase: JobPhase) -> None:
        pass

    def fence(self) -> bool:
        return True

    def cancel_requested(self) -> bool:
        return self.cancel.is_set()


class AllocRunner:
    """Runs ``HOLD`` through the job's ProcessHost, writes a file and ends with ``outcome``."""

    def __init__(self, script: Path, mb: int, outcome: Outcome = Outcome.SUCCESS) -> None:
        self.argv = [sys.executable, str(script), str(mb), "0.8"]
        self.outcome = outcome

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True, authenticated=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        done = ctx.process.run(
            self.argv,
            timeout_s=60,
            log_path=req.log_dir / "agent.log",
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
            cwd=req.workspace,
        )
        assert done.exit_code == 0
        (req.workspace / "out.txt").write_text("done\n")
        return RunnerResult(outcome=self.outcome, detail="", summary_md="Done.")


def _git(cwd: Path, *args: str) -> None:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(cwd),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.org",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.org",
    }
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr


@pytest.fixture(autouse=True)
def fast_meter(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(job_mod, "USAGE_INTERVAL_S", 0.1)


@pytest.fixture
def hold(tmp_path: Path) -> Path:
    path = tmp_path / "hold.py"
    path.write_text(HOLD)
    return path


@pytest.fixture
def publisher(tmp_path: Path) -> FakePublisher:
    pub = FakePublisher(tmp_path / "forge")
    pub.create_repo(SLUG)
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "push", "-q", pub.remote_url(SLUG), "main")
    return pub


def spec_data(url: str, **over: Any) -> dict[str, Any]:
    item = str(over.pop("item_id", "42"))
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": f"torca:a1b2:tickets:{item}:r1",
        "item": {"tracker": "tickets", "id": item, "title": "Fix login"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": url, "base_branch": "main", "slug": SLUG},
        "branch": f"torca/{item}-fix-login/r1",
        "prompt": "Fix the login.\n",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
        "publish": {"publisher": "fake"},
    }
    data.update(over)
    return data


def run(
    spec: JobSpec | dict[str, Any],
    tmp_path: Path,
    *,
    runner: object | None = None,
    publisher: object | None = None,
    ports: Ports | None = None,
) -> JobResult:
    kw: dict[str, Any] = {}
    if runner is not None:
        kw["runner_factory"] = lambda _s: runner
    if publisher is not None:
        kw["publisher_factory"] = lambda _s: publisher
    return run_job(
        spec,
        ports or Ports(),
        HostConfig.model_validate({"name": "test-host", "limit": 2}),
        state_dir=tmp_path / "state",
        scratch=tmp_path / "scratch",
        environ={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path)},
        sleep=lambda _s: None,
        **kw,
    )


def records(tmp_path: Path, project: str = "web") -> list[Any]:
    return UsageStore(tmp_path / "state").records(project)


def verify_cmd(hold: Path, mb: int, code: int = 0) -> str:
    cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(hold))} {mb} 0.8"
    return f"{cmd} && exit {code}"


# ----------------------------------------------------------------------------------------- tests


def test_agent_and_verify_are_measured(
    publisher: FakePublisher, hold: Path, tmp_path: Path
) -> None:
    spec = spec_data(publisher.remote_url(SLUG), verify={"commands": [verify_cmd(hold, 120)]})
    result = run(spec, tmp_path, runner=AllocRunner(hold, 40), publisher=publisher)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.verify.ran
    assert result.verify.passed
    [rec] = records(tmp_path)
    # The verify command holds 120 MB, the agent 40 MB, one after the other.
    assert 115 * MB < rec.peak_bytes < 250 * MB
    # SLOTS-TYPICAL: the average over the job is recorded too, never above the peak.
    assert rec.avg_bytes is not None
    assert 0 < rec.avg_bytes <= rec.peak_bytes
    assert rec.cpu_seconds > 0
    assert rec.duration_s >= 1.5
    # SLOTS-REPO-HISTORY: and the repository of the job.
    assert rec.repo == repo_key(publisher.remote_url(SLUG))


def test_failed_verify_is_recorded(publisher: FakePublisher, hold: Path, tmp_path: Path) -> None:
    verify = {"commands": [verify_cmd(hold, 80, code=3)], "on_fail": "fail"}
    spec = spec_data(publisher.remote_url(SLUG), verify=verify)
    result = run(spec, tmp_path, runner=AllocRunner(hold, 20), publisher=publisher)

    assert result.outcome is Outcome.TASK_FAILED
    [rec] = records(tmp_path)
    assert 75 * MB < rec.peak_bytes < 200 * MB


def test_cancelled_agent_is_recorded(publisher: FakePublisher, hold: Path, tmp_path: Path) -> None:
    runner = AllocRunner(hold, 60, outcome=Outcome.CANCELLED)
    result = run(spec_data(publisher.remote_url(SLUG)), tmp_path, runner=runner)

    assert result.outcome is Outcome.CANCELLED
    [rec] = records(tmp_path)
    assert 55 * MB < rec.peak_bytes < 200 * MB


def test_declined_job_is_not_recorded(publisher: FakePublisher, hold: Path, tmp_path: Path) -> None:
    ports = Ports(guards=[GuardResult(name="disk", ok=False, detail="full")])
    result = run(
        spec_data(publisher.remote_url(SLUG)), tmp_path, runner=AllocRunner(hold, 10), ports=ports
    )

    assert result.outcome is Outcome.DECLINED
    assert records(tmp_path) == []


def test_failed_clone_is_not_recorded(hold: Path, tmp_path: Path) -> None:
    missing = tmp_path / "missing.git"
    result = run(spec_data(str(missing)), tmp_path, runner=AllocRunner(hold, 10))

    assert result.outcome is Outcome.INFRA_FAILURE
    assert records(tmp_path) == []


def test_cancel_before_agent_is_not_recorded(
    publisher: FakePublisher, hold: Path, tmp_path: Path
) -> None:
    ports = Ports()
    ports.cancel.set()
    result = run(
        spec_data(publisher.remote_url(SLUG)), tmp_path, runner=AllocRunner(hold, 10), ports=ports
    )

    assert result.outcome is Outcome.CANCELLED
    assert records(tmp_path) == []


def test_failing_sampler_changes_nothing(
    publisher: FakePublisher, hold: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(*_a: object) -> Any:
        raise RuntimeError("sampler broke")

    monkeypatch.setattr("torca.host.usage.TreeSampler.__call__", boom)
    ports = Ports()
    result = run(
        spec_data(publisher.remote_url(SLUG)), tmp_path, runner=AllocRunner(hold, 10), ports=ports
    )

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert [r.outcome for r in ports.reports] == [Outcome.SUCCESS]
    assert records(tmp_path) == [], "no successful sample: no record that would pull the value down"


def test_failing_store_changes_nothing(
    publisher: FakePublisher,
    hold: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenStore:
        def __init__(self, _state_dir: Path) -> None:
            pass

        def record_job(self, *_a: object, **_kw: object) -> None:
            raise OSError("disk full")

    monkeypatch.setattr(job_mod, "UsageStore", BrokenStore)
    ports = Ports()
    result = run(
        spec_data(publisher.remote_url(SLUG)), tmp_path, runner=AllocRunner(hold, 10), ports=ports
    )

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert [r.outcome for r in ports.reports] == [Outcome.SUCCESS]
    assert any("could not record the usage" in r.getMessage() for r in caplog.records)


def test_meter_that_cannot_start_changes_nothing(
    publisher: FakePublisher, hold: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_a: object, **_kw: object) -> Any:
        raise RuntimeError("no threads left")

    monkeypatch.setattr(job_mod, "UsageMeter", broken)
    result = run(spec_data(publisher.remote_url(SLUG)), tmp_path, runner=AllocRunner(hold, 10))

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert records(tmp_path) == []


# --------------------------------------------------------------------------------- side by side

CHILD = textwrap.dedent(
    """
    import os, sys, threading
    from pathlib import Path
    from torca.config.schema import HostConfig
    from torca.core import job as job_mod
    from torca.model import Outcome
    from torca.plugins import CredentialPlan, RunnerProbe, RunnerResult

    remote, state, scratch, project, mb, ready, other, hold = sys.argv[1:9]
    job_mod.USAGE_INTERVAL_S = 0.1

    class Ports:
        def guards(self): return []
        def decline(self, reason): pass
        def report(self, result): pass
        def set_phase(self, phase): pass
        def fence(self): return True
        def cancel_requested(self): return False

    class Runner:
        def probe(self): return RunnerProbe(available=True, authenticated=True)
        def credentials(self): return CredentialPlan()
        def run(self, req, ctx):
            ctx.process.run(
                [sys.executable, hold, mb, "1.0", ready, other], timeout_s=60,
                log_path=req.log_dir / "agent.log", env={"PATH": os.environ["PATH"]},
                cwd=req.workspace,
            )
            return RunnerResult(outcome=Outcome.TASK_FAILED, detail="", summary_md="")

    spec = {
        "schema": "torca.jobspec/1", "installation": "a1b2",
        "job_key": f"torca:a1b2:tickets:{project}:r1",
        "item": {"tracker": "tickets", "id": project, "title": "t"}, "run": 1,
        "project": project, "route": "default",
        "repo": {"url": remote, "base_branch": "main", "slug": "example-org/web"},
        "branch": f"torca/{project}/r1", "prompt": "p",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
        "publish": {"publisher": "fake"},
    }
    res = job_mod.run_job(
        spec, Ports(), HostConfig.model_validate({"name": "h", "limit": 2}),
        state_dir=Path(state), scratch=Path(scratch) / project,
        environ={"PATH": os.environ["PATH"], "HOME": scratch},
        runner_factory=lambda _s: Runner(),
    )
    print(res.outcome.value)
    """
)


def test_jobs_side_by_side_do_not_count_each_other(
    publisher: FakePublisher, hold: Path, tmp_path: Path
) -> None:
    child = tmp_path / "child.py"
    child.write_text(CHILD)
    state, scratch = tmp_path / "state", tmp_path / "scratch"
    small_ready, big_ready = tmp_path / "small.ready", tmp_path / "big.ready"
    remote = publisher.remote_url(SLUG)
    procs = [
        subprocess.Popen(  # noqa: S603 - the test's own script
            [
                sys.executable,
                str(child),
                remote,
                str(state),
                str(scratch),
                name,
                str(mb),
                str(mine),
                str(other),
                str(hold),
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        for name, mb, mine, other in (
            ("small", 30, small_ready, big_ready),
            ("big", 150, big_ready, small_ready),
        )
    ]
    outs = [p.communicate(timeout=90)[0].strip() for p in procs]
    assert outs == ["task_failed", "task_failed"]

    [small] = UsageStore(state).records("small")
    [big] = UsageStore(state).records("big")
    # Both agents held their memory at the same time; each job counts only its own.
    assert 25 * MB < small.peak_bytes < 100 * MB
    assert 145 * MB < big.peak_bytes < 250 * MB
