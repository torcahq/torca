"""VERSION-COMPAT: a worker of the newest release works with the Bridge of this checkout.

The promise is in docs/upgrade.md ("Version compatibility"): the Bridge is upgraded first, while
jobs run, and works with workers of the previous minor release and every patch release since. This
test holds the checkout to it with a real older worker, not a simulated one.

The older torca is the highest ``v*`` release tag reachable from ``HEAD`` (never a version typed in
here), exported with ``git archive`` and installed with ``uv sync --frozen`` from that release's
own ``uv.lock`` into a virtual environment of its own. Then, as in an upgrade
(docs/operations.md, "Upgrade"):

1. The old release runs the Bridge and the worker. A ticket starts; its agent sleeps 40 s
   (``TORCA_FAULTS``) so the job is still running when ...
2. ... the old Bridge is stopped, ``torca bridge upgrade`` of the checkout migrates its data and
   the Bridge of the checkout starts. The job finishes and is recorded once, by the new Bridge.
3. The new Bridge reads the old worker's host report: ``torca status`` shows it accepting.
4. A new ticket runs on the old worker to ``in_review`` with one pull request.

CI needs the tags (``fetch-depth: 0`` in the job ``load``): without a release tag or ``uv`` the
test fails in CI and is skipped on a workstation. It runs in the CI job ``load``
(``OWN_JOB`` in scripts/ci_shard.py), not on every feature pull request.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tarfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NoReturn

import pytest
from packaging.version import InvalidVersion, Version

from tests.integration.torca_e2e_stack import SLUG, WORKERS, Stack, git, running_stack, torca_exe
from torca import prefect_io
from torca.contracts.jobspec import JobSpec
from torca.model import job_key
from torca.prefect_io import RunInfo, StateType
from torca.testing.faults import ENV_VAR as FAULTS_VAR
from torca.testing.prefect_harness import PrefectServer, wait_until

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.platform == "win32", reason="process worker, POSIX only"),
    pytest.mark.timeout(900),
]

CHECKOUT = Path(__file__).resolve().parents[2]
OLD_WORKER = WORKERS[0]
AGENT_SLEEP_S = 40
"""How long the agent of the job that spans the Bridge upgrade sleeps before it commits."""


def _missing(reason: str) -> NoReturn:
    """In CI a missing prerequisite is a failure (the test would never run); elsewhere a skip."""
    if os.environ.get("CI"):
        pytest.fail(f"{reason} (CI must provide it: see this module's docstring)")
    pytest.skip(reason)


def newest_release(checkout: Path = CHECKOUT) -> tuple[str, Version] | None:
    """The highest final-release ``v*`` tag reachable from ``HEAD``, or ``None``. A tag on ``HEAD``
    itself does not count: that release is the code under test, not an older one."""
    git_exe = shutil.which("git")
    if git_exe is None:
        return None
    done = subprocess.run(  # noqa: S603 - fixed program
        [
            *(git_exe, "-C", str(checkout), "tag"),
            *("--merged", "HEAD", "--no-contains", "HEAD", "--list", "v*"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        return None
    found: list[tuple[Version, str]] = []
    for tag in done.stdout.split():
        try:
            version = Version(tag.removeprefix("v"))
        except InvalidVersion:
            continue
        if not version.is_prerelease and not version.is_devrelease:
            found.append((version, tag))
    if not found:
        return None
    version, tag = max(found)
    return tag, version


@pytest.fixture(scope="module")
def old_torca(tmp_path_factory: pytest.TempPathFactory) -> tuple[str, Version]:
    """The ``torca`` command of the newest release, in a virtual environment of its own."""
    release = newest_release()
    if release is None:
        _missing("no release tag v* is reachable from HEAD (a shallow clone has none)")
    uv = shutil.which("uv")
    if uv is None:
        _missing("uv is not installed, so the released torca cannot be installed")
    tag, version = release
    root = tmp_path_factory.mktemp("old-torca")
    source, venv = root / "src", root / "venv"
    archive = root / "src.tar"
    git_exe = shutil.which("git") or "git"
    subprocess.run(  # noqa: S603 - fixed program
        [git_exe, "-C", str(CHECKOUT), "archive", "--format=tar", f"--output={archive}", tag],
        check=True,
    )
    source.mkdir()
    with tarfile.open(archive) as tar:
        tar.extractall(source, filter="data")
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in {"VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT"} and not k.startswith("PREFECT_")
    }
    env["UV_PROJECT_ENVIRONMENT"] = str(venv)
    # An archive has no git metadata: tell hatch-vcs the version the tag names.
    env["SETUPTOOLS_SCM_PRETEND_VERSION"] = str(version)
    done = subprocess.run(  # noqa: S603 - uv, from PATH
        [
            uv,
            "sync",
            "--frozen",
            "--no-dev",
            "--no-editable",
            # The configuration of the end-to-end stack names a runner of a plug-in package.
            "--all-packages",
            "--project",
            str(source),
            "--python",
            sys.executable,
        ],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    assert done.returncode == 0, f"installing torca {tag} failed:\n{done.stderr[-3000:]}"
    exe = venv / "bin" / "torca"
    shown = subprocess.run(  # noqa: S603 - the installed torca
        [str(exe), "--version"], capture_output=True, text=True, check=True
    )
    assert shown.stdout.split() == ["torca", str(version)], shown.stdout
    return str(exe), version


class UpgradeStack(Stack):
    """One worker of the old release; the Bridge and the command line start on the old release
    too and move to the checkout's with :meth:`upgrade_bridge`."""

    WORKER_NAMES = (OLD_WORKER,)

    def __init__(self, server: PrefectServer, root: Path, old_exe: str) -> None:
        super().__init__(server, root)
        self.old_exe = old_exe
        self.bridge_exe = old_exe

    def executable(self, name: str) -> str:
        return self.old_exe if name in WORKERS else self.bridge_exe

    def _spawn(self, name: str, args: list[str], home: Path, host: Path | None) -> None:
        if name not in WORKERS:
            super()._spawn(name, args, home, host)
            return
        # Every Python process of the worker (child, job flow run, agent) is the old release's.
        venv = Path(self.old_exe).parent.parent
        saved = {k: os.environ.get(k) for k in ("PATH", "VIRTUAL_ENV", FAULTS_VAR)}
        os.environ["PATH"] = os.pathsep.join([str(venv / "bin"), os.environ.get("PATH", "")])
        os.environ["VIRTUAL_ENV"] = str(venv)
        # Only `fake_agent` runs (the `emit_secret` script) sleep; `success` runs in-process.
        os.environ[FAULTS_VAR] = json.dumps({"fake_agent.start": f"sleep:{AGENT_SLEEP_S}"})
        try:
            super()._spawn(name, args, home, host)
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def upgrade_bridge(self) -> datetime:
        """Stop the old Bridge, run ``torca bridge upgrade`` of the checkout and start its Bridge;
        return when the new Bridge started (as the store's clock writes it)."""
        self.processes.pop("bridge").stop()
        self.bridge_exe = torca_exe()
        upgraded = self.cli("bridge", "upgrade")
        assert "backup" in upgraded.stdout + upgraded.stderr, upgraded.stdout
        started = datetime.now(UTC)
        self._spawn("bridge", ["bridge", "run"], self.root / "bridge", None)
        wait_until(lambda: self._bridge_ready() == "ready", 60, what="the new Bridge to serve")
        return started

    def events(self, event_type: str, ticket: int) -> list[dict[str, Any]]:
        db = self.root / "bridge" / "data" / "torca.db"
        with contextlib.closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM events WHERE type = ? AND ticket_id = ? ORDER BY id",
                (event_type, ticket),
            )
            return [dict(r) for r in rows]


@pytest.fixture(scope="module")
def stack(
    prefect_server: PrefectServer,
    tmp_path_factory: pytest.TempPathFactory,
    old_torca: tuple[str, Version],
) -> Iterator[UpgradeStack]:
    root = tmp_path_factory.mktemp("compat")

    def build(server: PrefectServer, path: Path) -> UpgradeStack:
        return UpgradeStack(server, path, old_torca[0])

    with running_stack(prefect_server, root, build) as running:  # type: ignore[arg-type]
        assert isinstance(running, UpgradeStack)
        yield running


def _job_run(ticket: int, run: int = 1) -> RunInfo | None:
    found = prefect_io.find_runs([prefect_io.key_tag(job_key("e2e", "tickets", str(ticket), run))])
    return found[0] if len(found) == 1 else None


def _assert_in_review_with_one_pr(stack: UpgradeStack, ticket: int) -> None:
    done = stack.show(ticket)
    assert done["state"] == "in_review", done
    assert done["runs"] == 1, done
    assert done["attempts"] == 1, done
    assert done["infra_failures"] == 0, done
    assert done["branch"] in stack.branches(), done
    remote = stack.forge.remote_path(SLUG)
    assert git(remote, "rev-list", "--count", f"main..{done['branch']}") == "1"
    prs = [p for p in stack.forge.pull_requests() if p["head"] == done["branch"]]
    assert len(prs) == 1, prs
    assert prs[0]["url"] == done["pr_url"]
    assert prs[0]["base"] == "main"
    assert stack.hosts_of(ticket) == [OLD_WORKER]
    finished = stack.events("job.finished", ticket)
    assert len(finished) == 1, finished
    assert json.loads(finished[0]["data_json"])["outcome"] == "success", finished


def test_old_worker_with_new_bridge(stack: UpgradeStack, old_torca: tuple[str, Version]) -> None:
    _, old_version = old_torca

    # 1. A job starts on the old release's Bridge and is still running when the Bridge goes.
    spanning = stack.add("runs across the Bridge upgrade", script="emit_secret")

    def running() -> RunInfo | None:
        found = _job_run(spanning)
        return found if found and found.state and found.state.type == StateType.RUNNING else None

    run = wait_until(running, 120, interval=1.0, what="the job to run on the old worker")
    assert run is not None

    # 2. The Bridge of the checkout replaces it; the job finishes and is recorded once, by it.
    started = stack.upgrade_bridge()
    still = _job_run(spanning)
    assert still is not None
    assert still.id == run.id, still
    assert still.state is not None
    assert not still.state.type.is_final, still.state
    assert not stack.events("job.finished", spanning)
    # The report flow takes the spec of the run from its parameters: the checkout's contract must
    # read what the old Bridge submitted (it would quietly resolve the spec again otherwise).
    JobSpec.model_validate(still.parameters["spec"])
    stack.wait_state([spanning], "in_review", timeout=300)
    _assert_in_review_with_one_pr(stack, spanning)
    finished_at = datetime.fromisoformat(stack.events("job.finished", spanning)[0]["ts"])
    finished_at = finished_at if finished_at.tzinfo else finished_at.replace(tzinfo=UTC)
    assert finished_at > started, (finished_at, started)

    # 3. The new Bridge reads the old worker's host report.
    def accepting() -> dict[str, Any] | None:
        shown = json.loads(stack.cli("--json", "status").stdout)
        hosts = {h["host"]: h for h in shown["hosts"]}
        host = hosts.get(OLD_WORKER)
        return host if host and host["accepting"] and not host["stale"] else None

    host = wait_until(accepting, 90, interval=2.0, what="the old worker to report as accepting")
    assert host is not None
    assert prefect_io.read_host_reports()[OLD_WORKER].version == str(old_version)
    assert host["state"] in {"free", "full"}, host
    text = stack.cli("status").stdout
    line = next(ln for ln in text.splitlines() if ln.split()[:1] == [OLD_WORKER])
    assert line.split()[1] == "yes", text

    # 4. A new ticket, on the new Bridge only, runs on the old worker to `in_review`.
    fresh = stack.add("added after the Bridge upgrade", script="success")
    stack.wait_state([fresh], "in_review")
    _assert_in_review_with_one_pr(stack, fresh)
    assert len(stack.forge.pull_requests()) == 2
