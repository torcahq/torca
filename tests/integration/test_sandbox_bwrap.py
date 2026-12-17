"""Run a command inside the real ``bwrap`` sandbox; skipped where bwrap cannot run."""

import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from torca.host.sandbox import SandboxPlan, bwrap_works, wrap

_OK, _WHY = bwrap_works() if sys.platform == "linux" else (False, "Linux only")
pytestmark = pytest.mark.skipif(not _OK, reason=f"bwrap unavailable: {_WHY}")


def _plan(root: Path) -> SandboxPlan:
    (root / "repo").mkdir()
    (root / "tmp").mkdir()
    return SandboxPlan(workspace=root / "repo", job_tmp=root / "tmp")


def _run(plan: SandboxPlan, script: str) -> subprocess.CompletedProcess[str]:
    argv = wrap("bwrap", plan, ["sh", "-c", script])
    return subprocess.run(argv, capture_output=True, text=True, timeout=30, check=False)  # noqa: S603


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


def test_write_outside_workspace_fails(tmp_path: Path, host_dir: Path) -> None:
    plan = _plan(tmp_path)
    outside = host_dir / "outside.txt"
    done = _run(plan, f"echo no > '{outside}'")
    assert done.returncode != 0
    assert "Read-only file system" in done.stderr
    assert not outside.exists()


def test_write_in_workspace_ok(tmp_path: Path) -> None:
    plan = _plan(tmp_path)
    inside, scratch = plan.workspace / "inside.txt", plan.job_tmp / "scratch.txt"
    done = _run(plan, f"echo yes > '{inside}' && echo yes > '{scratch}' && echo t > /tmp/x")
    assert done.returncode == 0, done.stderr
    assert inside.read_text() == "yes\n"
    assert scratch.read_text() == "yes\n"
