"""Jobs under ``[sandbox] mode = "bwrap"`` with the real bwrap (M2 acceptance 8).

Skipped where bwrap cannot run (not installed, or unprivileged user namespaces disabled).
"""

from __future__ import annotations

import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.unit.core import test_job as tj
from tests.unit.core.test_job import Ports, host, make_spec, run
from tests.unit.core.test_job_sandbox import ScriptRunner
from torca.host.sandbox import bwrap_works
from torca.model import Outcome
from torca.plugins import HomeBind

_OK, _WHY = bwrap_works() if sys.platform == "linux" else (False, "Linux only")
pytestmark = [
    pytest.mark.skipif(not _OK, reason=f"bwrap unavailable: {_WHY}"),
    pytest.mark.timeout(120),
]

# The bare repository, scratch, state and environment fixtures of the job tests.
remote = tj.remote
env = tj.env
state = tj.state
scratch = tj.scratch

BWRAP = host(sandbox={"mode": "bwrap"})


@pytest.fixture
def host_dir() -> Iterator[Path]:
    """A writable host directory outside ``/tmp``, so the sandbox sees it on its read-only root.

    ``tmp_path`` will not do: under ``/tmp`` the sandbox's private tmpfs covers it, and a write
    there succeeds without reaching the host.
    """
    tmpfs = Path("/tmp").resolve()  # noqa: S108
    for base in (Path.cwd(), Path.home()):
        if not base.resolve().is_relative_to(tmpfs):
            with tempfile.TemporaryDirectory(prefix=".sandbox-test-", dir=base) as name:
                yield Path(name)
            return
    pytest.skip("both the current and the home directory are under /tmp")


def test_bwrap_write_outside_workspace_fails(
    remote: str, state: Path, scratch: Path, env: dict[str, str], host_dir: Path
) -> None:
    outside = host_dir / "outside.txt"
    result = run(
        make_spec(remote, "success"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=BWRAP,
        runner_factory=lambda _setup: ScriptRunner([], script=f"echo no > '{outside}'"),
    )
    assert result.outcome is Outcome.TASK_FAILED
    assert "Read-only file system" in result.detail
    assert not outside.exists()


def test_bwrap_writable_home_bind(
    remote: str, state: Path, scratch: Path, env: dict[str, str], host_dir: Path
) -> None:
    writable, read_only = host_dir / "agent", host_dir / "agent-ro"
    writable.mkdir()
    read_only.mkdir()
    env = {**env, "HOME": str(host_dir)}  # `~` in the binds expands to this
    binds = [HomeBind(path="~/agent", writable=True), HomeBind(path="~/agent-ro")]
    script = f"echo yes > '{writable}/token' && echo yes > agent.txt"
    result = run(
        make_spec(remote, "success"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=BWRAP,
        runner_factory=lambda _setup: ScriptRunner(binds, script=script),
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert (writable / "token").read_text() == "yes\n"

    script = f"echo no > '{read_only}/token'"
    result = run(
        make_spec(remote, "success", item_id="43"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=BWRAP,
        runner_factory=lambda _setup: ScriptRunner(binds, script=script),
    )
    assert result.outcome is Outcome.TASK_FAILED
    assert not (read_only / "token").exists()


def test_verify_runs_wrapped(
    remote: str, state: Path, scratch: Path, env: dict[str, str], host_dir: Path
) -> None:
    outside = host_dir / "verify.txt"
    spec = make_spec(
        remote, "success", verify={"commands": [f"echo no > '{outside}'"], "on_fail": "fail"}
    )
    result = run(
        spec,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=BWRAP,
        runner_factory=lambda _setup: ScriptRunner([]),
    )
    assert result.outcome is Outcome.TASK_FAILED
    assert result.verify.ran
    assert not result.verify.passed
    assert "Read-only file system" in result.verify.tail
    assert not outside.exists()
