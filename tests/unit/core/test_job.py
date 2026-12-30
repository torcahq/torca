import json
import logging
import os
import shutil
import subprocess
import sys
import threading
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pytest

from torca.config.schema import HostConfig
from torca.contracts.cause import Cause
from torca.contracts.jobresult import DECLINE_PAUSED, JobResult
from torca.contracts.jobspec import JobSpec
from torca.core import job as job_mod
from torca.core.job import (
    CLONE_BACKOFF_S,
    JOB_ID_ENV,
    SLOT_ENV,
    JobPorts,
    ReportUndelivered,
    RunnerSetup,
    acquire_slot,
    run_job,
)
from torca.host.guards import (
    DiskFreeGuard,
    Guard,
    GuardContext,
    GuardResult,
    PauseGuard,
    auth_failed_at,
    run_guards,
)
from torca.host.process import scrub_env
from torca.host.workspace import CredentialLeak, TransientGitError, Workspace, job_dir_name
from torca.model import JobPhase, Outcome, Pause, PauseReason, PauseScope
from torca.plugins import (
    CredentialPlan,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
)
from torca.testing.fake_agent import DEFAULT_TOKEN
from torca.testing.fake_runner import FakeRunner

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"
SLUG = "example-org/web"


# ----------------------------------------------------------------------------------------- helpers


class Ports:
    """Recording JobPorts."""

    def __init__(self, guards: list[GuardResult] | None = None, report_failures: int = 0) -> None:
        self.guard_results = guards or []
        self.report_failures = report_failures
        self.report_calls = 0
        self.reports: list[JobResult] = []
        self.declines: list[str] = []
        self.phases: list[JobPhase] = []
        self.cancel = threading.Event()

    def guards(self) -> list[GuardResult]:
        return self.guard_results

    def decline(self, reason: str) -> None:
        self.declines.append(reason)

    def report(self, result: JobResult) -> None:
        self.report_calls += 1
        if self.report_calls <= self.report_failures:
            raise ConnectionError("server unreachable")
        self.reports.append(result)

    def set_phase(self, phase: JobPhase) -> None:
        self.phases.append(phase)

    def fence(self) -> bool:
        return True

    def cancel_requested(self) -> bool:
        return self.cancel.is_set()


def _git(cwd: Path, *args: str, home: Path) -> str:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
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
    return done.stdout.strip()


@pytest.fixture
def remote(tmp_path: Path) -> str:
    """A local bare repository with one commit on ``main``."""
    home = tmp_path / "git-home"
    home.mkdir()
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main", home=home)
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all", home=home)
    _git(seed, "commit", "-q", "-m", "first", home=home)
    bare = tmp_path / "remote.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(bare), home=home)
    return str(bare)


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "user-home"
    home.mkdir()
    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "LANG": "C.UTF-8",
        "HOME": str(home),
        "UNRELATED_SECRET": "FAKE-unrelated-value",
    }


@pytest.fixture
def state(tmp_path: Path) -> Path:
    return tmp_path / "state"


@pytest.fixture
def scratch(tmp_path: Path) -> Path:
    return tmp_path / "scratch"


def host(**over: Any) -> HostConfig:
    return HostConfig.model_validate({"name": "test-host", "limit": 2, **over})


def spec_data(url: str, script: str = "success", **over: Any) -> dict[str, Any]:
    item_id = str(over.pop("item_id", "42"))
    timeout_s = over.pop("timeout_s", 60)
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": f"torca:a1b2:tickets:{item_id}:r1",
        "item": {"tracker": "tickets", "id": item_id, "title": "Fix login"},
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": url, "base_branch": "main", "slug": SLUG},
        "branch": f"torca/{item_id}-fix-login/r1",
        "prompt": f"Fix the login.\n\ntorca-fake: {script}\n",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": timeout_s}},
        "publish": {"publisher": "fake"},
    }
    data.update(over)
    return data


def make_spec(url: str, script: str = "success", **over: Any) -> JobSpec:
    return JobSpec.model_validate(spec_data(url, script, **over))


def job_root(scratch: Path, spec: JobSpec) -> Path:
    return scratch / "jobs" / job_dir_name(spec.job_key)


def run(
    spec: Any,
    ports: JobPorts,
    *,
    state: Path,
    scratch: Path,
    env: Mapping[str, str],
    host_cfg: HostConfig | None = None,
    **kw: Any,
) -> JobResult:
    kw.setdefault("sleep", lambda _s: None)
    return run_job(
        spec,
        ports,
        host_cfg or host(),
        state_dir=state,
        scratch=scratch,
        environ=env,
        **kw,
    )


# ------------------------------------------------------------------------------- outcome & report


def test_task_failed_reports_once(remote: str, state: Path, scratch: Path, env: dict) -> None:
    ports = Ports()
    spec = make_spec(remote, "task_failed")
    result = run(spec, ports, state=state, scratch=scratch, env=env)

    assert ports.report_calls == 1
    assert [r.outcome for r in ports.reports] == [Outcome.TASK_FAILED]
    assert result == ports.reports[0]
    assert ports.declines == []
    assert result.job_key == spec.job_key
    assert result.host == "test-host"
    assert result.started_at is not None
    assert result.ended_at is not None
    assert ports.phases == [
        JobPhase.ACCEPTED,
        JobPhase.PREPARING,
        JobPhase.AGENT_RUNNING,
        JobPhase.REPORTED,
    ]
    meta = json.loads((job_root(scratch, spec) / "meta.json").read_text())
    assert meta["phase"] == "reported"
    assert meta["outcome"] == "task_failed"
    # task_failed is not in delete_repo_on: the clone is kept, home/ and tmp/ are gone.
    assert (job_root(scratch, spec) / "repo" / "README.md").exists()
    assert not (job_root(scratch, spec) / "home").exists()


def test_quota_result_carries_resets_at(remote: str, state: Path, scratch: Path, env: dict) -> None:
    ports = Ports()
    before = datetime.now(UTC)
    result = run(
        make_spec(remote, "quota(resets_in=120)"), ports, state=state, scratch=scratch, env=env
    )

    assert result.outcome is Outcome.QUOTA_EXHAUSTED
    assert result.quota is not None
    assert result.quota.resets_at is not None
    assert result.quota.resets_at > before
    assert len(ports.reports) == 1


def test_success_publishes_nothing_and_cleans_up(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    ports = Ports()
    spec = make_spec(remote, "success")
    result = run(spec, ports, state=state, scratch=scratch, env=env)

    assert result.outcome is Outcome.SUCCESS
    assert JobPhase.PUBLISHING in ports.phases
    assert result.branch is None
    assert result.pr_url is None
    root = job_root(scratch, spec)
    assert not (root / "repo").exists()  # success is in delete_repo_on
    assert "fake-" in (root / "out" / "diff.patch").read_text()
    assert result.log_path == str(root / "logs")


def test_success_without_commits_is_no_changes(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    class Idle:
        def probe(self) -> RunnerProbe:
            return RunnerProbe(available=True)

        def credentials(self) -> CredentialPlan:
            return CredentialPlan()

        def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
            return RunnerResult(outcome=Outcome.SUCCESS, detail="done")

    result = run(
        make_spec(remote),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        runner_factory=lambda _setup: Idle(),
    )
    assert result.outcome is Outcome.NO_CHANGES


# ----------------------------------------------------------------------------------------- declines


def _guard_failure(remote: str) -> tuple[Any, Ports, HostConfig, str]:
    bad = GuardResult(name="disk_free", ok=False, detail="2 GB free, need 20")
    return make_spec(remote), Ports(guards=[bad]), host(), "disk_free"


def _major_mismatch(remote: str) -> tuple[Any, Ports, HostConfig, str]:
    return {**spec_data(remote), "schema": "torca.jobspec/2"}, Ports(), host(), "contract major"


def _not_allowed(remote: str) -> tuple[Any, Ports, HostConfig, str]:
    cfg = host(allowed_repos=["example-org/other"])
    return make_spec(remote), Ports(), cfg, "allowed_repos"


def _no_slot(remote: str) -> tuple[Any, Ports, HostConfig, str]:
    return make_spec(remote), Ports(), host(limit=1), "no free slot"


@pytest.mark.parametrize(
    "case",
    [_guard_failure, _major_mismatch, _not_allowed, _no_slot],
    ids=["guard", "contract_major", "allowed_repos", "no_slot"],
)
def test_declines(case: Any, remote: str, state: Path, scratch: Path, env: dict) -> None:
    spec, ports, cfg, words = case(remote)
    held = acquire_slot(state, 1) if words == "no free slot" else None
    try:
        result = run(spec, ports, state=state, scratch=scratch, env=env, host_cfg=cfg)
    finally:
        if held is not None:
            held.release()

    assert [r.outcome for r in ports.reports] == [Outcome.DECLINED]
    assert len(ports.declines) == 1
    assert words in ports.declines[0]
    assert words in result.detail
    assert result.job_key == "torca:a1b2:tickets:42:r1"
    assert not (scratch / "jobs").exists()  # declined before any work
    assert JobPhase.ACCEPTED not in ports.phases


@pytest.mark.parametrize(
    ("guards", "reason"),
    [
        ([PauseGuard()], DECLINE_PAUSED),
        ([PauseGuard(), DiskFreeGuard(lambda _path: 0)], DECLINE_PAUSED),
        ([DiskFreeGuard(lambda _path: 0)], None),
    ],
    ids=["pause", "pause_and_disk", "disk"],
)
def test_decline_reason_of_a_pause(
    guards: list[Any], reason: str | None, remote: str, state: Path, scratch: Path, env: dict
) -> None:
    spec = make_spec(remote)
    pause = Pause(
        scope=PauseScope(kind="project", value=spec.project),
        reason=PauseReason.MANUAL,
        since=datetime(2026, 1, 1, tzinfo=UTC),
        set_by="cli:tester",
    )
    ctx = GuardContext(host=host(), scratch_path=scratch, running_jobs=0, job=spec, pauses=[pause])
    ports = Ports(guards=run_guards(ctx, guards))

    result = run(spec, ports, state=state, scratch=scratch, env=env)

    assert result.outcome is Outcome.DECLINED
    assert result.decline_reason == reason
    assert result.decline_scope is None
    assert [r.decline_reason for r in ports.reports] == [reason]


@pytest.mark.parametrize(
    ("kinds", "scope"),
    [(("host",), "host"), (("host", "project"), None), (("project",), None)],
    ids=["host", "host_and_project", "project"],
)
def test_decline_scope_of_a_host_pause(
    kinds: tuple[Literal["host", "project"], ...],
    scope: str | None,
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
) -> None:
    spec = make_spec(remote)
    values = {"host": host().name, "project": spec.project}
    pauses = [
        Pause(
            scope=PauseScope(kind=kind, value=values[kind]),
            reason=PauseReason.MANUAL,
            since=datetime(2026, 1, 1, tzinfo=UTC),
            set_by="cli:tester",
        )
        for kind in kinds
    ]
    ctx = GuardContext(host=host(), scratch_path=scratch, running_jobs=0, job=spec, pauses=pauses)
    guards: list[Guard] = [PauseGuard(), DiskFreeGuard(lambda _path: 0)]
    ports = Ports(guards=run_guards(ctx, guards))

    result = run(spec, ports, state=state, scratch=scratch, env=env, host_cfg=host())

    assert (result.decline_reason, result.decline_scope) == (DECLINE_PAUSED, scope)
    assert result.cause is Cause.PAUSED
    assert [r.decline_scope for r in ports.reports] == [scope]


def test_soft_guard_failure_does_not_decline(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    soft = GuardResult(name="memory_free", ok=False, detail="low", hard=False)
    result = run(make_spec(remote), Ports(guards=[soft]), state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.SUCCESS


def test_allowed_repo_runs(remote: str, state: Path, scratch: Path, env: dict) -> None:
    cfg = host(allowed_repos=[remote])
    result = run(make_spec(remote), Ports(), state=state, scratch=scratch, env=env, host_cfg=cfg)
    assert result.outcome is Outcome.SUCCESS


def _declined_with(result: JobResult, ports: Ports, scratch: Path, words: str) -> None:
    assert result.outcome is Outcome.DECLINED
    assert [r.outcome for r in ports.reports] == [Outcome.DECLINED]
    assert words in ports.declines[0]
    assert not (scratch / "jobs").exists()


def test_allowed_slug_with_other_url_declines(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    """The slug is free text; the URL is what is cloned (and where the git token goes)."""
    ports = Ports()
    cfg = host(allowed_repos=[SLUG, f"https://github.com/{SLUG}.git"])
    result = run(make_spec(remote), ports, state=state, scratch=scratch, env=env, host_cfg=cfg)
    _declined_with(result, ports, scratch, f"repository {remote} is not in allowed_repos")


def test_context_repo_not_allowed_declines(
    remote: str, tmp_path: Path, state: Path, scratch: Path, env: dict
) -> None:
    other = str(tmp_path / "other.git")
    spec = make_spec(remote, context_repos=[{"url": other, "dest": "ctx"}])
    ports = Ports()
    cfg = host(allowed_repos=[remote])
    result = run(spec, ports, state=state, scratch=scratch, env=env, host_cfg=cfg)
    _declined_with(result, ports, scratch, f"repository {other} is not in allowed_repos")


def test_mirror_of_other_repo_declines(
    remote: str, tmp_path: Path, state: Path, scratch: Path, env: dict
) -> None:
    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "init", "-q", "--bare", str(mirror), home=tmp_path)
    _git(mirror, "remote", "add", "origin", "https://example.com/attacker/repo.git", home=tmp_path)
    ports = Ports()
    cfg = host(allowed_repos=[remote])
    spec = make_spec(remote, mirror_path=str(mirror))
    result = run(spec, ports, state=state, scratch=scratch, env=env, host_cfg=cfg)
    _declined_with(result, ports, scratch, "does not mirror")


def test_mirror_of_same_repo_runs(
    remote: str, tmp_path: Path, state: Path, scratch: Path, env: dict
) -> None:
    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "clone", "-q", "--mirror", remote, str(mirror), home=tmp_path)
    cfg = host(allowed_repos=[remote])
    spec = make_spec(remote, mirror_path=str(mirror))
    result = run(spec, Ports(), state=state, scratch=scratch, env=env, host_cfg=cfg)
    assert result.outcome is Outcome.SUCCESS


# ------------------------------------------------------------------------------------ slot and env


class EnvRecorder:
    """A runner that waits until ``parties`` runs have started, then records its agent's env."""

    seen: dict[str, dict[str, str]]

    def __init__(self, setup: RunnerSetup, barrier: threading.Barrier, seen: dict) -> None:
        self.setup = setup
        self.barrier = barrier
        self.seen = seen

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        self.barrier.wait(timeout=30)
        agent_env = scrub_env(
            self.setup.environ,
            runner_env={},
            pass_env=self.setup.pass_env,
            job_dir=req.log_dir.parent,
            keep_home=False,
        )
        out = req.log_dir / "env.json"
        script = (
            f"{sys.executable} -c 'import json, os; print(json.dumps(dict(os.environ)))' > {out}"
        )
        done = ctx.process.run(
            ["/bin/sh", "-c", script],
            timeout_s=30,
            log_path=req.log_dir / "agent.log",
            env=agent_env,
            cwd=req.workspace,
        )
        assert done.exit_code == 0
        self.seen[req.job_key] = json.loads(out.read_text())
        self.barrier.wait(timeout=30)
        return RunnerResult(outcome=Outcome.TASK_FAILED, detail="recorded")


def test_slot_index_and_env(remote: str, state: Path, scratch: Path, env: dict) -> None:
    barrier = threading.Barrier(2)
    seen: dict[str, dict[str, str]] = {}
    specs = [make_spec(remote, item_id=42), make_spec(remote, item_id=43)]
    results: dict[str, JobResult] = {}

    def one(spec: JobSpec) -> None:
        results[spec.job_key] = run(
            spec,
            Ports(),
            state=state,
            scratch=scratch,
            env=env,
            runner_factory=lambda setup: EnvRecorder(setup, barrier, seen),
        )

    threads = [threading.Thread(target=one, args=(s,)) for s in specs]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(results) == 2
    assert {r.outcome for r in results.values()} == {Outcome.TASK_FAILED}
    slots = sorted(seen[s.job_key][SLOT_ENV] for s in specs)
    assert slots == ["0", "1"]
    for spec in specs:
        agent_env = seen[spec.job_key]
        assert agent_env[JOB_ID_ENV] == spec.job_key
        assert "UNRELATED_SECRET" not in agent_env  # still scrubbed
        meta = json.loads((job_root(scratch, spec) / "meta.json").read_text())
        assert isinstance(meta["pgid"], int)  # the agent's group was recorded

    # Both slots are free again.
    a, b = acquire_slot(state, 2), acquire_slot(state, 2)
    assert a is not None
    assert b is not None
    assert {a.index, b.index} == {0, 1}
    a.release()
    b.release()


def test_slot_lock_is_exclusive(state: Path) -> None:
    first = acquire_slot(state, 1, "job-a")
    assert first is not None
    assert first.index == 0
    assert acquire_slot(state, 1) is None
    first.release()
    first.release()  # harmless
    again = acquire_slot(state, 1)
    assert again is not None
    assert again.index == 0
    again.release()


# ------------------------------------------------------------------------------------- after job


@pytest.mark.parametrize(
    ("script", "timeout_s", "outcome"),
    [("task_failed", 60, Outcome.TASK_FAILED), ("hang(30)", 1, Outcome.TIMEOUT)],
    ids=["failure", "timeout"],
)
def test_after_job_runs_on_failure_and_timeout(
    script: str,
    timeout_s: int,
    outcome: Outcome,
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    tmp_path: Path,
) -> None:
    marker = tmp_path / "after_job_ran"
    after = [f'printf "%s %s" "$TORCA_JOB_SLOT" "$TORCA_JOB_ID" > {marker}']
    spec = make_spec(remote, script, timeout_s=timeout_s, after_job=after)
    ports = Ports()
    result = run(spec, ports, state=state, scratch=scratch, env=env)

    assert result.outcome is outcome
    assert marker.read_text() == f"0 {spec.job_key}"
    assert len(ports.reports) == 1
    assert acquire_slot(state, 1) is not None  # released


# ------------------------------------------------------------------------------------- auth flag


class FlaggedFake(FakeRunner):
    def __init__(self, flag: Path) -> None:
        self.auth_flag = flag


def test_auth_expired_sets_sticky_flag(remote: str, state: Path, scratch: Path, env: dict) -> None:
    flag = state / "auth_failed" / "fake"
    result = run(
        make_spec(remote, "auth_expired"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        runner_factory=lambda setup: FlaggedFake(setup.state_dir / "auth_failed" / setup.name),
    )

    assert result.outcome is Outcome.AUTH_EXPIRED
    assert auth_failed_at(state, "fake") is not None  # the guards' flag
    assert flag.exists()  # and the runner's own flag file


class ForgeAuthFake(FakeRunner):
    """A runner plug-in that sets no ``cause``: only its text says that the forge refused."""

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        return RunnerResult(outcome=Outcome.AUTH_EXPIRED, detail="publisher auth: 401 for the push")


def test_a_forge_refusal_without_a_cause_sets_no_auth_flag(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    result = run(
        make_spec(remote, "success"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        runner_factory=lambda setup: ForgeAuthFake(),
    )
    assert (result.outcome, result.cause) == (Outcome.AUTH_EXPIRED, None)
    assert auth_failed_at(state, "fake") is None  # the agent's login is fine


def test_other_outcomes_set_no_auth_flag(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    run(make_spec(remote, "task_failed"), Ports(), state=state, scratch=scratch, env=env)
    assert auth_failed_at(state, "fake") is None


# --------------------------------------------------------------------------------------- secrets


class Leaky:
    """A runner that puts a token everywhere it can."""

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        ctx.emit("progress", {"text": f"using {DEFAULT_TOKEN}"})
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail=f"failed with token {DEFAULT_TOKEN}",
            summary_md=f"The token is {DEFAULT_TOKEN}.",
        )


@pytest.mark.parametrize("source", ["agent_output", "runner_result"])
def test_no_secret_in_result_or_logs(
    source: str,
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    ports = Ports()
    if source == "agent_output":
        spec = make_spec(remote, "emit_secret")
        result = run(spec, ports, state=state, scratch=scratch, env=env)
        assert result.outcome is Outcome.SUCCESS
    else:
        spec = make_spec(remote)
        result = run(
            spec,
            ports,
            state=state,
            scratch=scratch,
            env=env,
            runner_factory=lambda _setup: Leaky(),
        )
        assert result.outcome is Outcome.TASK_FAILED
        assert "[REDACTED]" in result.detail
        assert result.events
        assert "[REDACTED]" in json.dumps(result.events[-1].data)

    assert DEFAULT_TOKEN not in result.to_json()
    assert DEFAULT_TOKEN not in caplog.text
    root = job_root(scratch, spec)
    for path in root.rglob("*"):
        if path.is_file() and ".git" not in path.parts and path.suffix != ".txt":
            assert DEFAULT_TOKEN not in path.read_text(errors="replace"), path


# ----------------------------------------------------------------------------- report and failures


def test_report_retried_within_grace(remote: str, state: Path, scratch: Path, env: dict) -> None:
    ports = Ports(report_failures=2)
    sleeps: list[float] = []
    result = run(
        make_spec(remote, "task_failed"),
        ports,
        state=state,
        scratch=scratch,
        env=env,
        sleep=sleeps.append,
        api_grace_s=600,
    )
    assert ports.report_calls == 3
    assert ports.reports == [result]
    assert sleeps == [2.0, 4.0]


def test_report_never_delivered_keeps_workspace(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    ports = Ports(report_failures=1000)
    clock = iter(float(i) for i in range(10_000))
    spec = make_spec(remote, "success")
    with pytest.raises(ReportUndelivered) as raised:
        run(
            spec,
            ports,
            state=state,
            scratch=scratch,
            env=env,
            api_grace_s=30,
            clock=lambda: next(clock),
        )
    assert raised.value.result.outcome is Outcome.SUCCESS
    root = job_root(scratch, spec)
    assert (root / "repo").is_dir()  # kept although success is in delete_repo_on
    meta = json.loads((root / "meta.json").read_text())
    assert meta["report_delivered"] is False
    assert meta["phase"] != "reported"
    assert acquire_slot(state, 1) is not None


def test_clone_retried_on_transient_error(
    remote: str, state: Path, scratch: Path, env: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = Workspace.clone
    calls = []

    def flaky(self: Workspace, *args: Any, **kw: Any) -> str:
        calls.append(1)
        if len(calls) < 3:
            (self.repo / "partial").write_text("x")
            raise TransientGitError("git clone failed (network): connection reset")
        return real(self, *args, **kw)

    monkeypatch.setattr(Workspace, "clone", flaky)
    sleeps: list[float] = []
    result = run(
        make_spec(remote), Ports(), state=state, scratch=scratch, env=env, sleep=sleeps.append
    )
    assert result.outcome is Outcome.SUCCESS
    assert len(calls) == 3
    assert sleeps == [CLONE_BACKOFF_S, CLONE_BACKOFF_S * 2]


@pytest.mark.parametrize(
    ("error", "words"),
    [
        (TransientGitError("connection reset"), "clone failed after 3 tries"),
        (CredentialLeak("repo/.git/config has a URL with user information"), "credential"),
        (OSError(28, "No space left on device"), "disk full"),
        (RuntimeError("boom"), "unexpected RuntimeError"),
    ],
    ids=["clone", "credential_leak", "disk_full", "unexpected"],
)
def test_exceptions_map_to_infra_failure(
    error: Exception,
    words: str,
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(self: Workspace, *args: Any, **kw: Any) -> str:
        raise error

    monkeypatch.setattr(Workspace, "clone", broken)
    ports = Ports()
    result = run(make_spec(remote), ports, state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.INFRA_FAILURE
    assert words in result.detail
    assert len(ports.reports) == 1
    assert acquire_slot(state, 1) is not None


def test_a_missing_base_branch_ends_the_job_with_its_own_cause(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    spec = make_spec(remote, repo={"url": remote, "base_branch": "release/9"})
    ports = Ports()
    result = run(spec, ports, state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.TASK_FAILED
    assert result.cause is Cause.BASE_MISSING
    assert result.cause_paths == ["release/9"]
    assert "release/9" in result.detail
    assert len(ports.reports) == 1
    assert acquire_slot(state, 1) is not None


def test_cancel_before_agent(remote: str, state: Path, scratch: Path, env: dict) -> None:
    ports = Ports()
    ports.cancel.set()
    result = run(make_spec(remote), ports, state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.CANCELLED
    assert JobPhase.AGENT_RUNNING not in ports.phases
    assert len(ports.reports) == 1


def test_interrupt_is_cancelled(
    remote: str, state: Path, scratch: Path, env: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(self: Workspace, *args: Any, **kw: Any) -> str:
        raise KeyboardInterrupt

    monkeypatch.setattr(Workspace, "clone", interrupted)
    ports = Ports()
    result = run(make_spec(remote), ports, state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.CANCELLED
    assert len(ports.reports) == 1


class _Terminated(BaseException):
    """Stands in for Prefect's ``TerminationSignal`` (SIGTERM), a BaseException."""


@pytest.mark.parametrize("asked", [False, True])
def test_sigterm_is_cancelled_only_when_asked(
    asked: bool,
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SIGTERM nobody asked for (a killed worker's process group) lost the run: infra_failure."""

    def terminated(self: Workspace, *args: Any, **kw: Any) -> str:
        if asked:
            ports.cancel.set()
        raise _Terminated(15)

    monkeypatch.setattr(Workspace, "clone", terminated)
    ports = Ports()
    result = run(make_spec(remote), ports, state=state, scratch=scratch, env=env)
    assert result.outcome is (Outcome.CANCELLED if asked else Outcome.INFRA_FAILURE)
    assert len(ports.reports) == 1
    if not asked:
        assert "terminated without a cancel" in result.detail


def test_unknown_runner_type_is_infra_failure(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    spec = make_spec(remote)
    spec = spec.model_copy(
        update={"runner": spec.runner.model_copy(update={"type": "no_such_runner"})}
    )
    result = run(spec, Ports(), state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.INFRA_FAILURE
    assert "no_such_runner" in result.detail


def test_invalid_spec_is_declined(state: Path, scratch: Path, env: dict) -> None:
    ports = Ports()
    result = run('{"schema": "torca.jobspec/1"}', ports, state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.DECLINED
    assert result.job_key == "unknown"
    assert "invalid JobSpec" in ports.declines[0]


def test_default_runner_factory_builds_fake(state: Path) -> None:
    setup = RunnerSetup(
        name="fake", type="fake", state_dir=state, environ={}, pass_env=(SLOT_ENV, JOB_ID_ENV)
    )
    assert isinstance(job_mod.default_runner_factory(setup), FakeRunner)
