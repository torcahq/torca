"""The publish step of the job core (M1-E7-S5): verify, deny-globs, fencing, push and PR."""

import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_publisher import FakePublisher

from torca.config.schema import HostConfig
from torca.contracts.cause import Cause
from torca.contracts.jobresult import JobResult, VerifyResult
from torca.contracts.jobspec import JobSpec
from torca.core import job as job_mod
from torca.core.job import (
    JobFenced,
    RunnerSetup,
    default_runner_factory,
    pr_body,
    run_job,
)
from torca.core.verify_pause import signature
from torca.host.guards import GuardResult, auth_failed_at
from torca.host.verify_turns import Turn, VerifyTurns
from torca.host.workspace import job_dir_name
from torca.model import JobPhase, Outcome
from torca.plugins import (
    CredentialPlan,
    PublisherAuthError,
    PublishRequest,
    PublishResult,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    WorkflowPushRefused,
)
from torca.policy import PUBLISHER_AUTH_DETAIL

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"
SLUG = "example-org/web"
BRANCH = "torca/42-fix-login/r1"


# ----------------------------------------------------------------------------------------- helpers


class Ports:
    """Recording JobPorts with a scripted fencing check."""

    def __init__(self, fence: list[bool] | None = None) -> None:
        self.fence_answers = list(fence or [])
        self.fence_calls = 0
        self.reports: list[JobResult] = []
        self.declines: list[str] = []
        self.phases: list[JobPhase] = []
        self.cancel = threading.Event()

    def guards(self) -> list[GuardResult]:
        return []

    def decline(self, reason: str) -> None:
        self.declines.append(reason)

    def report(self, result: JobResult) -> None:
        self.reports.append(result)

    def set_phase(self, phase: JobPhase) -> None:
        self.phases.append(phase)

    def fence(self) -> bool:
        self.fence_calls += 1
        return self.fence_answers.pop(0) if self.fence_answers else True

    def cancel_requested(self) -> bool:
        return self.cancel.is_set()


def _git(cwd: Path, *args: str) -> str:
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
    return done.stdout.strip()


def remote_ref(publisher: FakePublisher, branch: str) -> str | None:
    """The commit of ``branch`` on the fake remote, or None."""
    out = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, "--git-dir", str(publisher.remote_path(SLUG)), "rev-parse", "--verify", "-q",
         f"refs/heads/{branch}"],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    return out.stdout.strip() or None


@pytest.fixture
def publisher(tmp_path: Path) -> FakePublisher:
    """A fake forge whose ``example-org/web`` has ``main`` and an existing ``feature/login``."""
    pub = FakePublisher(tmp_path / "forge")
    pub.create_repo(SLUG)
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "checkout", "-q", "-b", "feature/login")
    (seed / "login.txt").write_text("work in progress\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "wip")
    _git(seed, "push", "-q", pub.remote_url(SLUG), "main", "feature/login")
    return pub


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "user-home"
    home.mkdir()
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "HOME": str(home)}


def host() -> HostConfig:
    return HostConfig.model_validate({"name": "test-host", "limit": 2})


def make_spec(publisher: FakePublisher, script: str = "success", **over: Any) -> JobSpec:
    data: dict[str, Any] = {
        "schema": "torca.jobspec/1",
        "installation": "a1b2",
        "job_key": "torca:a1b2:tickets:42:r1",
        "item": {
            "tracker": "tickets",
            "id": "42",
            "title": "Fix login",
            "url": "https://tracker.example.org/42",
        },
        "run": 1,
        "project": "web",
        "route": "default",
        "repo": {"url": publisher.remote_url(SLUG), "base_branch": "main", "slug": SLUG},
        "branch": BRANCH,
        "prompt": f"Fix the login.\n\ntorca-fake: {script}\n",
        "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
        "publish": {"publisher": "fake", "pr_labels": ["agent"]},
    }
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(data.get(key), dict):
            data[key] = {**data[key], **value}
        else:
            data[key] = value
    return JobSpec.model_validate(data)


def run(
    spec: JobSpec,
    ports: Ports,
    publisher: object,
    tmp_path: Path,
    env: Mapping[str, str],
    **kw: Any,
) -> JobResult:
    kw.setdefault("sleep", lambda _s: None)
    return run_job(
        spec,
        ports,
        host(),
        state_dir=tmp_path / "state",
        scratch=tmp_path / "scratch",
        environ=env,
        publisher_factory=lambda _spec: publisher,  # type: ignore[arg-type,return-value]
        **kw,
    )


def job_root(tmp_path: Path, spec: JobSpec) -> Path:
    return tmp_path / "scratch" / "jobs" / job_dir_name(spec.job_key)


class FileRunner:
    """A runner that leaves ``files`` (uncommitted) in the clone and succeeds."""

    def __init__(self, files: Mapping[str, str]) -> None:
        self.files = dict(files)

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True, authenticated=True)

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        for name, text in self.files.items():
            path = req.workspace / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        return RunnerResult(outcome=Outcome.SUCCESS, detail="", summary_md="Wrote the files.")


# ------------------------------------------------------------------------------ acceptance criteria


def test_success_opens_pr_on_run_branch(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher)
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert [r.outcome for r in ports.reports] == [Outcome.SUCCESS]
    assert result.branch == BRANCH
    assert result.commit is not None
    assert remote_ref(publisher, BRANCH) == result.commit
    prs = publisher.pull_requests()
    assert len(prs) == 1
    pr = prs[0]
    assert result.pr_url == pr["url"]
    assert (pr["head"], pr["base"], pr["title"]) == (BRANCH, "main", "Fix login")
    assert pr["draft"] is False
    assert pr["labels"] == ["agent"]
    assert "https://tracker.example.org/42" in pr["body_md"]
    assert spec.job_key in pr["body_md"]
    # Fenced right before the push and again before the pull request call.
    assert ports.fence_calls == 2
    assert JobPhase.PUBLISHING in ports.phases


def test_push_to_fast_forward_no_new_pr(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    before = remote_ref(publisher, "feature/login")
    ports = Ports()
    spec = make_spec(
        publisher,
        repo={"start_ref": "feature/login"},
        publish={"push_to": "feature/login"},
    )
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.branch == "feature/login"
    after = remote_ref(publisher, "feature/login")
    assert after == result.commit
    assert after != before
    # Fast-forward: the old tip is an ancestor of the new one.
    _git(publisher.remote_path(SLUG), "merge-base", "--is-ancestor", str(before), str(after))
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
    assert result.pr_url is None
    assert ports.fence_calls == 1


def test_no_changes_no_push(publisher: FakePublisher, tmp_path: Path, env: dict[str, str]) -> None:
    ports = Ports()
    spec = make_spec(publisher, "no_changes", verify={"commands": ["exit 1"]})
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is Outcome.NO_CHANGES
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
    assert ports.fence_calls == 0
    assert result.verify.ran is False
    assert (result.branch, result.commit, result.pr_url) == (None, None, None)


@pytest.mark.parametrize(
    ("on_fail", "outcome", "pushed", "draft"),
    [
        ("draft_pr", Outcome.SUCCESS, True, True),
        ("fail", Outcome.TASK_FAILED, False, None),
        ("ignore", Outcome.SUCCESS, True, False),
    ],
)
def test_verify_fail_modes(
    publisher: FakePublisher,
    tmp_path: Path,
    env: dict[str, str],
    on_fail: str,
    outcome: Outcome,
    pushed: bool,
    draft: bool | None,
) -> None:
    ports = Ports()
    verify = {
        "commands": ["echo checking", "echo 'assert 1 == 2: boom' >&2; exit 3"],
        "on_fail": on_fail,
    }
    spec = make_spec(publisher, verify=verify)
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is outcome, result.detail
    assert result.verify.ran is True
    assert result.verify.passed is False
    assert "boom" in result.verify.tail
    assert "exit 3" in result.verify.tail
    prs = publisher.pull_requests()
    if not pushed:
        assert remote_ref(publisher, BRANCH) is None
        assert prs == []
        assert result.pr_url is None
        assert result.detail == "verify failed"
        return
    assert remote_ref(publisher, BRANCH) == result.commit
    assert len(prs) == 1
    assert prs[0]["draft"] is draft
    assert result.pr_url == prs[0]["url"]
    assert "boom" in prs[0]["body_md"]
    assert "Verify (failed)" in prs[0]["body_md"]
    assert "boom" in (job_root(tmp_path, spec) / "logs" / "verify.log").read_text()


def test_fenced_job_does_not_push(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    ports = Ports(fence=[False])
    spec = make_spec(publisher)
    with caplog.at_level("WARNING"), pytest.raises(JobFenced) as info:
        run(spec, ports, publisher, tmp_path, env)

    assert info.value.where == "push"
    assert ports.reports == []
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
    root = job_root(tmp_path, spec)
    assert (root / "repo" / ".git").is_dir(), "the workspace is kept"
    assert any("fenced" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------------------- more


def test_deny_glob_task_failed(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher)
    runner = FileRunner({"src/app.py": "print('hi')\n", "config/.env.local": "TOKEN=FAKE\n"})
    result = run(spec, ports, publisher, tmp_path, env, runner_factory=lambda _s: runner)

    assert result.outcome is Outcome.TASK_FAILED
    assert "config/.env.local" in result.detail
    assert "deny-globs" in result.detail
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
    assert ports.fence_calls == 0


BOT = {"name": "example-bot", "email": "bot@example.org"}


def test_agent_gets_identity_and_publishes_with_it(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    seen: list[RunnerSetup] = []

    def factory(setup: RunnerSetup) -> object:
        seen.append(setup)
        return default_runner_factory(setup)

    spec = make_spec(publisher, git=BOT)
    result = run(spec, Ports(), publisher, tmp_path, env, runner_factory=factory)

    assert result.outcome is Outcome.SUCCESS, result.detail
    identity = {
        "GIT_AUTHOR_NAME": "example-bot",
        "GIT_AUTHOR_EMAIL": "bot@example.org",
        "GIT_COMMITTER_NAME": "example-bot",
        "GIT_COMMITTER_EMAIL": "bot@example.org",
    }
    (setup,) = seen
    assert {k: setup.environ[k] for k in identity} == identity
    assert set(identity) <= set(setup.pass_env)
    pushed = _git(
        publisher.remote_path(SLUG), "log", "-1", "--format=%an <%ae> / %cn <%ce>", BRANCH
    )
    assert pushed == "example-bot <bot@example.org> / example-bot <bot@example.org>"


def test_foreign_author_is_task_failed_and_not_pushed(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher, "success(author=Someone <someone@example.com>)", git=BOT)
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is Outcome.TASK_FAILED
    assert result.detail == "identity_refused: 1 commit(s)"
    assert "someone" not in result.model_dump_json()
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
    assert ports.fence_calls == 0
    assert result.verify.ran is False
    assert (job_root(tmp_path, spec) / "repo" / ".git").is_dir()  # the workspace is kept


def test_allowed_glob_publishes_foreign_author(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    spec = make_spec(
        publisher,
        "success(author=Someone <1+someone@users.noreply.github.com>)",
        git={**BOT, "allowed_emails": ["*@users.noreply.github.com"]},
    )
    result = run(spec, Ports(), publisher, tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert remote_ref(publisher, BRANCH) == result.commit


def test_fenced_before_pr_pushes_but_reports_nothing(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports(fence=[True, False])
    spec = make_spec(publisher)
    with pytest.raises(JobFenced) as info:
        run(spec, ports, publisher, tmp_path, env)
    assert info.value.where == "pull request"
    assert ports.reports == []
    assert remote_ref(publisher, BRANCH) is not None
    assert publisher.pull_requests() == []
    assert (job_root(tmp_path, spec) / "repo" / ".git").is_dir()


def test_verify_passed_opens_ready_pr(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher, verify={"commands": ["test -f README.md && echo verified-ok"]})
    result = run(spec, ports, publisher, tmp_path, env)

    assert result.outcome is Outcome.SUCCESS
    assert (result.verify.ran, result.verify.passed) == (True, True)
    assert "verified-ok" in result.verify.tail
    pr = publisher.pull_requests()[0]
    assert pr["draft"] is False
    assert "Verify (passed)" in pr["body_md"]


def test_verify_timeout_fails(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    verify = {"commands": ["sleep 30"], "timeout_s": 1, "on_fail": "fail"}
    spec = make_spec(publisher, verify=verify)
    result = run(spec, ports, publisher, tmp_path, env)
    assert result.outcome is Outcome.TASK_FAILED
    assert "timed out" in result.verify.tail
    assert (result.verify.failed_command, result.verify.failed_status) == ("sleep 30", "timed out")
    assert signature(result.verify) is None


def test_long_verify_output_keeps_failing_command(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    cmd = "python3 -c 'print(\"x\" * 20000)'; exit 3"
    spec = make_spec(publisher, verify={"commands": [cmd], "on_fail": "fail"})
    result = run(spec, ports, publisher, tmp_path, env)
    assert result.outcome is Outcome.TASK_FAILED
    assert f"$ {cmd}" in result.verify.tail
    assert result.verify.tail.rstrip().endswith("[torca] exit 3")
    assert signature(result.verify) == f"$ {cmd}\n[torca] exit 3"
    assert (result.verify.failed_command, result.verify.failed_status) == (cmd, "exit 3")
    # A result without the fields (an older worker's) gives the same signature from its tail.
    old = result.verify.model_copy(update={"failed_command": None, "failed_status": None})
    assert signature(old) == signature(result.verify)


def test_multi_line_verify_command_gives_one_signature(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    spec = make_spec(publisher, verify={"commands": ["echo one\nexit 3"], "on_fail": "fail"})
    result = run(spec, Ports(), publisher, tmp_path, env)
    assert result.verify.failed_command == "echo one\nexit 3"
    old = result.verify.model_copy(update={"failed_command": None, "failed_status": None})
    assert signature(result.verify) == signature(old) == "$ echo one\n[torca] exit 3"


class AuthFailingPublisher(FakePublisher):
    def publish(self, req: PublishRequest, *, workspace: Path | None = None) -> PublishResult:
        raise PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} GitHub answered 401 for POST /pulls")


def test_publisher_auth_error_is_auth_expired(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    failing = AuthFailingPublisher(publisher.root)
    spec = make_spec(publisher)
    result = run(spec, ports, failing, tmp_path, env)

    assert result.outcome is Outcome.AUTH_EXPIRED
    assert result.detail.startswith(PUBLISHER_AUTH_DETAIL)
    assert result.cause is Cause.PUBLISHER_AUTH
    # A rejected forge token is not the runner's login: no sticky runner flag.
    assert auth_failed_at(tmp_path / "state", "fake") is None


def test_unavailable_forge_is_infra_failure(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher)
    # Clone works (the remote is a local path); the forge goes away before the push.
    calls = {"n": 0}

    class Flaky(FakePublisher):
        def git_auth(self, repo: Any) -> None:
            return None

        def publish(self, req: PublishRequest, *, workspace: Path | None = None) -> PublishResult:
            calls["n"] += 1
            self.set_unavailable(True)
            return super().publish(req, workspace=workspace)

    result = run(spec, ports, Flaky(publisher.root), tmp_path, env)
    publisher.set_unavailable(False)
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail.startswith("publish failed:")
    assert calls["n"] == 1


def test_after_push_fault_point(
    publisher: FakePublisher,
    tmp_path: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TORCA_FAULTS", '{"job.after_push": "raise"}')
    ports = Ports()
    spec = make_spec(publisher)
    result = run(spec, ports, publisher, tmp_path, env)
    assert remote_ref(publisher, BRANCH) is not None
    assert publisher.pull_requests() == []
    assert result.outcome is Outcome.INFRA_FAILURE
    assert "job.after_push" in result.detail


def test_no_publisher_keeps_commits_in_workspace(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(publisher)
    result = run_job(
        spec,
        ports,
        host(),
        state_dir=tmp_path / "state",
        scratch=tmp_path / "scratch",
        environ=env,
        sleep=lambda _s: None,
    )
    assert result.outcome is Outcome.SUCCESS
    assert remote_ref(publisher, BRANCH) is None
    assert result.pr_url is None
    assert ports.fence_calls == 0


def test_changed_files_listed_after_commit(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    runner = FileRunner({"src/b.py": "b\n", "a.txt": "a\n", "README.md": "changed\n"})
    result = run(
        make_spec(publisher), ports, publisher, tmp_path, env, runner_factory=lambda _s: runner
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.changed_files == ["README.md", "a.txt", "src/b.py"]
    assert ports.reports[0].changed_files == result.changed_files


def test_changed_files_empty_without_commit(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    runner = FileRunner({})
    result = run(
        make_spec(publisher), Ports(), publisher, tmp_path, env, runner_factory=lambda _s: runner
    )
    assert result.outcome is Outcome.NO_CHANGES, result.detail
    assert result.commit is None
    assert result.changed_files == []


@pytest.mark.parametrize("count", [500, 501])
def test_changed_files_capped(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str], count: int
) -> None:
    names = [f"f{i:03}.txt" for i in range(count)]
    runner = FileRunner(dict.fromkeys(names, "x\n"))
    result = run(
        make_spec(publisher), Ports(), publisher, tmp_path, env, runner_factory=lambda _s: runner
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.changed_files == (names if count == 500 else [*names[:499], "…"])


def test_pr_body_redacts_and_fences_the_tail(publisher: FakePublisher) -> None:
    from torca.redact import get_redactor

    secret = "FAKE-secret-value-0123456789"  # noqa: S105 - a test value
    get_redactor().register(secret)
    spec = make_spec(publisher)
    verify = VerifyResult(ran=True, passed=False, tail=f"```\nleaked {secret}\n")
    body = pr_body(spec, f"Done. Token was {secret}.", verify)
    assert secret not in body
    assert "````text" in body
    assert "Ticket: https://tracker.example.org/42" in body


def test_host_tag_has_one_home() -> None:
    """The flow tags its run with the tag the host's orphan sweep searches (M1-E4-S4)."""
    from torca import prefect_io
    from torca.flows import job as job_flow

    assert job_flow.host_tag is prefect_io.host_tag
    assert prefect_io.host_tag("worker-1") == f"{prefect_io.HOST_TAG_PREFIX}worker-1"


def test_key_and_report_tags_have_one_home() -> None:
    """Job and report runs are found by the tags `prefect_io` gives them (reconcile, report)."""
    from torca import prefect_io
    from torca.core import reconcile, report

    assert vars(reconcile)["key_tag"] is prefect_io.key_tag
    assert vars(reconcile)["report_tag"] is prefect_io.report_tag
    assert vars(report)["key_tag"] is prefect_io.key_tag
    assert not hasattr(reconcile, "KEY_TAG_PREFIX") or (
        reconcile.KEY_TAG_PREFIX is prefect_io.KEY_TAG_PREFIX
    )
    assert prefect_io.key_tag("k") == f"{prefect_io.KEY_TAG_PREFIX}k"
    assert prefect_io.report_tag("k") == f"{prefect_io.REPORT_TAG_PREFIX}k"


def test_workflow_push_refused_is_task_failed_and_keeps_the_branch(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    class Refusing(FakePublisher):
        def publish(self, req: PublishRequest, *, workspace: Path | None = None) -> PublishResult:
            raise WorkflowPushRefused([".github/workflows/ci.yml"])

    ports = Ports()
    spec = make_spec(publisher)
    result = run(spec, ports, Refusing(publisher.root), tmp_path, env)

    assert result.outcome is Outcome.TASK_FAILED
    assert result.detail == "workflow_push_refused: .github/workflows/ci.yml"
    assert result.cause is Cause.WORKFLOW_PUSH_REFUSED
    assert result.cause_paths == [".github/workflows/ci.yml"]
    assert (job_root(tmp_path, spec) / "repo" / ".git").is_dir()


# ---------------------------------------------------------------------------------- VERIFY-TURNS


def _hold_turn_on_busy_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Turn:
    """Make the host look busy to the job and hold the verify turn, as another job would."""
    monkeypatch.setattr(job_mod, "HostBusy", lambda *_a, **_k: lambda: "CPU 97 %")
    turn = VerifyTurns(tmp_path / "state", busy=lambda: "").wait()
    assert turn.held
    return turn


def test_verify_waits_for_its_turn_beyond_the_timeout(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    holder = _hold_turn_on_busy_host(tmp_path, monkeypatch)
    threading.Timer(3.0, holder.release).start()
    ports = Ports()
    spec = make_spec(publisher, verify={"commands": ["true"], "timeout_s": 1, "on_fail": "fail"})
    result = run(spec, ports, publisher, tmp_path, env, sleep=time.sleep)
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.verify.passed
    assert "for a verify turn (host busy: CPU 97 %)" in result.verify.tail
    log_text = (job_root(tmp_path, spec) / "logs" / "verify.log").read_text()
    assert "[torca] waiting for a verify turn: the host is busy (CPU 97 %)" in log_text


def test_cancel_while_waiting_for_a_verify_turn(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    holder = _hold_turn_on_busy_host(tmp_path, monkeypatch)
    ports = Ports()
    threading.Timer(1.0, ports.cancel.set).start()
    spec = make_spec(publisher, verify={"commands": ["true"], "on_fail": "fail"})
    started = time.monotonic()
    result = run(spec, ports, publisher, tmp_path, env, sleep=time.sleep)
    assert result.outcome is Outcome.CANCELLED
    assert time.monotonic() - started < 15
    assert remote_ref(publisher, BRANCH) is None
    holder.release()


class CommitRunner(FileRunner):
    """A runner that commits in the clone."""

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        result = super().run(req, ctx)
        _git(req.workspace, "add", "--all")
        _git(req.workspace, "commit", "-q", "-m", "agent commit")
        return result


def test_a_report_job_whose_agent_commits_pushes_nothing(
    publisher: FakePublisher, tmp_path: Path, env: dict[str, str]
) -> None:
    ports = Ports()
    spec = make_spec(
        publisher,
        publish={"publisher": "fake", "type": "none", "clone_type": None, "open_pr": False},
        git={"allowed_emails": ["test@example.org"]},
    )
    result = run(
        spec,
        ports,
        publisher,
        tmp_path,
        env,
        runner_factory=lambda _spec: CommitRunner({"notes.txt": "x\n"}),
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert remote_ref(publisher, BRANCH) is None
    assert publisher.pull_requests() == []
