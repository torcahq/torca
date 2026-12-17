"""A ``repos`` job end to end (M1-E6-S8e): clone from torca repos, push the result branch back."""

import json
import os
import shutil
import stat
import subprocess
import sys
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from torca.config.schema import HostConfig
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import JobSpec
from torca.core.job import RunnerSetup, default_runner_factory, run_job
from torca.flows.job import publisher_factory
from torca.host.guards import GuardResult
from torca.model import JobPhase, Outcome
from torca.plugins import Runner
from torca.publishers.github import GithubPublisher
from torca.publishers.repos import ENTRY_MARKER, ReposPublisher
from torca.testing.fake_publisher import FakePublisher

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"
INSTALLATION = "a1b2"
SSH_URL = "torca@repos.example.org:app.git"
BRANCH = "torca/42-fix-login/r1"


class Ports:
    """Recording JobPorts that never fence or cancel."""

    def __init__(self) -> None:
        self.reports: list[JobResult] = []
        self.declines: list[str] = []
        self.cancel = threading.Event()

    def guards(self) -> list[GuardResult]:
        return []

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


def _ref(entry: Path, branch: str) -> str | None:
    out = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, "--git-dir", str(entry), "rev-parse", "--verify", "-q", f"refs/heads/{branch}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return out.stdout.strip() or None


@pytest.fixture
def entry(tmp_path: Path) -> Path:
    """A torca repos entry ``store/app.git`` with ``main``, owned by installation ``a1b2``."""
    store = tmp_path / "store"
    store.mkdir()
    bare = store / "app.git"
    _git(store, "init", "-q", "--bare", "-b", "main", str(bare))
    (bare / ENTRY_MARKER).write_text(json.dumps({"installation": INSTALLATION}))
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "push", "-q", str(bare), "main")
    return bare


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    home = tmp_path / "user-home"
    home.mkdir()
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "HOME": str(home)}


def host(**over: Any) -> HostConfig:
    return HostConfig.model_validate({"name": "test-host", "limit": 2, **over})


def make_spec(local_path: str | None, *, publish: dict[str, Any] | None = None) -> JobSpec:
    repo: dict[str, Any] = {"url": SSH_URL, "base_branch": "main", "slug": "example-org/app"}
    if local_path is not None:
        repo["local_path"] = local_path
    return JobSpec.model_validate(
        {
            "schema": "torca.jobspec/1",
            "installation": INSTALLATION,
            "job_key": f"torca:{INSTALLATION}:tickets:42:r1",
            "item": {"tracker": "tickets", "id": "42", "title": "Fix login"},
            "run": 1,
            "project": "app",
            "route": "default",
            "repo": repo,
            "branch": BRANCH,
            "prompt": "Fix the login.\n\ntorca-fake: success\n",
            "runner": {"name": "fake", "type": "fake", "limits": {"timeout_s": 60}},
            "publish": publish or {"publisher": "repos", "type": "repos"},
        }
    )


def run(
    spec: JobSpec,
    tmp_path: Path,
    env: Mapping[str, str],
    host_cfg: HostConfig | None = None,
    **kw: Any,
) -> JobResult:
    cfg = host_cfg or host()
    state = tmp_path / "state"
    ports = Ports()
    result = run_job(
        spec,
        ports,
        cfg,
        state_dir=state,
        scratch=tmp_path / "scratch",
        environ=env,
        publisher_factory=publisher_factory(cfg, state),
        sleep=lambda _s: None,
        **kw,
    )
    assert ports.declines == []
    return result


def stub_ssh(tmp_path: Path, store: Path) -> tuple[Path, Path]:
    """A fake ``ssh`` that runs the remote git command in ``store`` and logs its arguments."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "ssh-calls.log"
    script = bin_dir / "ssh"
    script.write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "$*" >> "{calls}"\n'
        "for last; do :; done\n"
        f'cd "{store}" || exit 1\n'
        'exec sh -c "$last"\n'
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    return bin_dir, calls


# ------------------------------------------------------------------------------------------ tests


def test_repos_job_pushes_result_branch_to_store(
    entry: Path, tmp_path: Path, env: dict[str, str]
) -> None:
    result = run(make_spec(str(entry)), tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.branch == BRANCH
    assert result.commit is not None
    assert _ref(entry, BRANCH) == result.commit
    assert result.pr_url is None


def test_local_path_used_on_bridge_machine(
    entry: Path, tmp_path: Path, env: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="torca.core.job")
    result = run(make_spec(str(entry)), tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert f"cloning from file://{entry}" in caplog.text


def test_ssh_url_used_elsewhere(entry: Path, tmp_path: Path, env: dict[str, str]) -> None:
    (entry / ENTRY_MARKER).unlink()  # not this machine's entry: go through SSH
    bin_dir, calls = stub_ssh(tmp_path, entry.parent)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"

    result = run(make_spec(str(entry)), tmp_path, env)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert _ref(entry, BRANCH) == result.commit
    log = calls.read_text()
    assert "git-upload-pack" in log  # the clone
    assert "git-receive-pack" in log  # the push
    assert "BatchMode=yes" in log  # GIT_SSH_COMMAND reached git


def test_git_ssh_command_not_in_runner_env(
    entry: Path, tmp_path: Path, env: dict[str, str]
) -> None:
    seen: list[dict[str, str]] = []

    def factory(setup: RunnerSetup) -> Runner:
        seen.append(dict(setup.environ))
        return default_runner_factory(setup)

    cfg = host(repos={"ssh_command": "ssh -o BatchMode=yes -i /nonexistent/key"})
    result = run(make_spec(str(entry)), tmp_path, env, cfg, runner_factory=factory)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert seen, "the runner was never built"
    assert all("GIT_SSH_COMMAND" not in e for e in seen)


def test_publish_type_none_keeps_github_rule(tmp_path: Path) -> None:
    cfg = host(secrets={"gh": "env:EXAMPLE_GH_TOKEN", "github_token": "env:EXAMPLE_TOKEN"})
    build = publisher_factory(cfg, tmp_path / "state")

    def publisher_for(publish: dict[str, Any]) -> object:
        return build(make_spec(None, publish=publish))

    assert isinstance(publisher_for({"publisher": "fake"}), FakePublisher)
    assert isinstance(publisher_for({"publisher": "gh"}), GithubPublisher)
    assert isinstance(publisher_for({"publisher": "fake", "type": "github"}), GithubPublisher)
    assert isinstance(publisher_for({"publisher": "repos", "type": "repos"}), ReposPublisher)


def test_no_token_resolved_for_repos(entry: Path, tmp_path: Path, env: dict[str, str]) -> None:
    cfg = host()
    assert not cfg.secrets
    publisher = publisher_factory(cfg, tmp_path / "state")(make_spec(str(entry)))
    assert isinstance(publisher, ReposPublisher)

    result = run(make_spec(str(entry)), tmp_path, env, cfg)

    assert result.outcome is Outcome.SUCCESS, result.detail
    assert _ref(entry, BRANCH) == result.commit
