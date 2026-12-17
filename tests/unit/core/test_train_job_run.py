"""The batch train's test job on a real worker path: ``run_job`` → ``publish`` with the ``repos``
publisher (``docs/gate.md``), for a green and a red candidate."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from torca.codestore import _HOOK_TEMPLATE
from torca.config.schema import HostConfig, TorcaConfig
from torca.contracts.jobresult import JobResult
from torca.core import train
from torca.core.job import run_job
from torca.core.train import Build, Candidate, Result, record_report
from torca.core.train_jobs import candidate_job
from torca.flows.job import publisher_factory
from torca.host.guards import GuardResult
from torca.model import JobPhase, Outcome
from torca.publishers.repos import ENTRY_MARKER
from torca.store import DB_NAME, Store

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell and git hooks"),
    pytest.mark.timeout(120),
]

GIT = shutil.which("git") or "git"
INSTALLATION = "a1b2"
CANDIDATE = "torca/batch/train-abc123"


class Ports:
    """JobPorts that never fence or cancel."""

    def __init__(self) -> None:
        self.cancel = threading.Event()

    def guards(self) -> list[GuardResult]:
        return []

    def decline(self, reason: str) -> None:
        raise AssertionError(f"declined: {reason}")

    def report(self, result: JobResult) -> None:
        pass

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
        "GIT_AUTHOR_NAME": "torca",
        "GIT_AUTHOR_EMAIL": "torca@localhost",
        "GIT_COMMITTER_NAME": "torca",
        "GIT_COMMITTER_EMAIL": "torca@localhost",
    }
    done = subprocess.run(  # noqa: S603 - fixed program, test input only
        [GIT, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def _entry(tmp_path: Path, *, passes: bool) -> tuple[Path, str]:
    """A torca repos entry with its push hook, ``main`` and the candidate branch; the candidate
    passes the test when it adds ``ok.txt``."""
    bare = tmp_path / "store" / "app.git"
    bare.parent.mkdir()
    _git(bare.parent, "init", "-q", "--bare", "-b", "main", str(bare))
    _git(bare, "config", "receive.denyNonFastForwards", "true")
    (bare / ENTRY_MARKER).write_text(json.dumps({"installation": INSTALLATION}))
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    (seed / "README.md").write_text("hello\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "first")
    _git(seed, "push", "-q", str(bare), "main")
    hook = bare / "hooks" / "pre-receive"  # the Bridge fetches main; pushes go through the hook
    hook.write_text(_HOOK_TEMPLATE.format(prefix="torca"))
    hook.chmod(0o755)
    (seed / ("ok.txt" if passes else "other.txt")).write_text("x\n")
    _git(seed, "add", "--all")
    _git(seed, "commit", "-q", "-m", "torca: ticket 1")
    _git(seed, "push", "-q", str(bare), f"HEAD:refs/heads/{CANDIDATE}")
    return bare, _git(seed, "rev-parse", "HEAD")


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "runners": {"merger": {"type": "merge"}},
            "publishers": {"repos": {"type": "repos"}, "gh": {"type": "github"}},
            "projects": {
                "app": {
                    "repo": "https://github.com/example-org/app.git",
                    "publisher": "repos",
                    "promote_via": "gh",
                    "gate": {"enabled": True, "mode": "batch", "test": ["test -f ok.txt"]},
                    "git": {"allowed_emails": ["torca@localhost"]},
                },
            },
        }
    )


@pytest.mark.parametrize("passes", [True, False])
def test_candidate_job_runs_and_publishes_with_repos(tmp_path: Path, passes: bool) -> None:
    entry, commit = _entry(tmp_path, passes=passes)
    cand = Candidate("abc123", "b0", (Result(1, "torca/1-a/r1", "h1"),))
    build = Build(ok=True, branch=CANDIDATE, commit=commit)
    spec = candidate_job(_config(), "app", cand, build, 1, INSTALLATION)
    spec = spec.model_copy(
        update={"repo": spec.repo.model_copy(update={"url": "", "local_path": str(entry)})}
    )
    home = tmp_path / "home"
    home.mkdir()
    environ = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(home)}
    host = HostConfig.model_validate({"name": "test-host", "limit": 1})
    state = tmp_path / "state"

    result = run_job(
        spec,
        Ports(),
        host,
        state_dir=state,
        scratch=tmp_path / "scratch",
        environ=environ,
        publisher_factory=publisher_factory(host, state),
        sleep=lambda _s: None,
    )

    store = Store(tmp_path / DB_NAME)
    record_report(store, "app.abc123", 1, result)
    if passes:
        assert result.outcome is Outcome.SUCCESS, result.detail
        assert train.tested(store, "app", "abc123") is True
        assert result.branch == f"{CANDIDATE}-r1"
        pushed = _git(entry, "rev-parse", f"refs/heads/{CANDIDATE}-r1")
        assert _git(entry, "rev-parse", f"{pushed}^") == commit
    else:
        assert result.outcome is Outcome.TASK_FAILED, result.detail
        assert train.tested(store, "app", "abc123") is False
    # The candidate branch the train lands from is never moved by the job.
    assert _git(entry, "rev-parse", f"refs/heads/{CANDIDATE}") == commit
