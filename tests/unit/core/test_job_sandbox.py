"""``[sandbox] mode``: the job wraps its agent and verify processes (M2-E6-S1b).

A fake ``bwrap`` and ``systemd-run`` on ``PATH`` record their arguments and run the wrapped
command, so the wiring is checked on any host; ``tests/integration/test_sandbox.py`` runs the real
bwrap.
"""

from __future__ import annotations

import os
import shlex
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core import test_job as tj
from tests.unit.core.test_job import Ports, host, job_root, make_spec, run
from torca.host.process import ProcessHost, scrub_env
from torca.host.sandbox import SandboxPlan, systemd_user_works, wrap
from torca.model import Outcome
from torca.plugins import (
    CredentialPlan,
    HomeBind,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
)

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell, flock and process groups"),
    pytest.mark.timeout(120),
]

# The bare repository, scratch, state and environment fixtures of the job tests.
remote = tj.remote
env = tj.env
state = tj.state
scratch = tj.scratch

_FAKE = """#!/bin/sh
printf '%s\\n' "$*" >> {calls}
while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do shift; done
shift
exec "$@"
"""


class ScriptRunner:
    """Runs one shell script as the agent, through the job's ProcessHost, with a credential plan
    that asks for ``binds``. Success when the script exits 0; the job commits what it left."""

    def __init__(
        self, binds: list[HomeBind], keep_home: bool = False, script: str = "echo hi > agent.txt"
    ) -> None:
        self._plan = CredentialPlan(keep_home=keep_home, binds=binds)
        self.script = script

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True)

    def credentials(self) -> CredentialPlan:
        return self._plan

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        agent_env = scrub_env(
            os.environ,
            runner_env={},
            pass_env=[],
            job_dir=req.log_dir.parent,
            keep_home=self._plan.keep_home,
        )
        done = ctx.process.run(
            ["/bin/sh", "-c", self.script],
            timeout_s=60,
            log_path=req.log_dir / "agent.log",
            env=agent_env,
            cwd=req.workspace,
        )
        if done.exit_code != 0:
            return RunnerResult(outcome=Outcome.TASK_FAILED, detail=done.stderr_tail.strip())
        return RunnerResult(outcome=Outcome.SUCCESS, detail="completed")


@pytest.fixture
def fake_bin(tmp_path: Path, env: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> Path:
    """A ``bin/`` with fake ``bwrap`` and ``systemd-run``, first on ``PATH``; returns calls file."""
    bin_dir = tmp_path / "fake-bin"
    bin_dir.mkdir()
    calls = tmp_path / "calls.txt"
    for name in ("bwrap", "systemd-run"):
        path = bin_dir / name
        path.write_text(_FAKE.format(calls=shlex.quote(str(calls))))
        path.chmod(0o755)
    path_var = f"{bin_dir}:{env['PATH']}"
    env["PATH"] = path_var
    monkeypatch.setenv("PATH", path_var)  # the fake runner scrubs os.environ
    return calls


def _calls(calls: Path) -> list[list[str]]:
    return [line.split() for line in calls.read_text().splitlines()]


def _pairs(argv: list[str], flag: str) -> list[str]:
    return [argv[i + 1] for i, a in enumerate(argv) if a == flag]


def test_agent_and_verify_run_wrapped(
    remote: str, state: Path, scratch: Path, env: dict[str, str], fake_bin: Path
) -> None:
    user_home = Path(env["HOME"])
    (user_home / ".agent").mkdir()
    (user_home / ".agent-ro").mkdir()
    binds = [
        HomeBind(path="~/.agent", writable=True),
        HomeBind(path="~/.agent-ro"),
        HomeBind(path="~/.missing"),
    ]
    spec = make_spec(remote, "success", verify={"commands": ["true"], "on_fail": "fail"})
    result = run(
        spec,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(sandbox={"mode": "bwrap"}),
        runner_factory=lambda _setup: ScriptRunner(binds),
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert result.verify.ran
    assert result.verify.passed

    agent, verify = _calls(fake_bin)
    root = job_root(scratch, spec)
    for argv in (agent, verify):
        assert argv[0] == "--ro-bind"
        writable = _pairs(argv, "--bind")
        assert writable == [
            str(root / "logs"),
            str(root / "home"),
            str(user_home / ".agent"),
            str(root / "repo"),
            str(root / "tmp"),
        ]
        assert str(user_home / ".agent-ro") in _pairs(argv, "--ro-bind")
        assert str(user_home / ".missing") not in argv
    assert " ".join(agent).endswith("-- /bin/sh -c echo hi > agent.txt")
    assert verify[-3:] == ["/bin/sh", "-c", "true"]


def test_mode_none_runs_unwrapped(
    remote: str, state: Path, scratch: Path, env: dict[str, str], fake_bin: Path
) -> None:
    spec = make_spec(remote, "success", verify={"commands": ["true"]})
    result = run(spec, Ports(), state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert not fake_bin.exists()


def test_keep_home_leaves_job_home_unbound(
    remote: str, state: Path, scratch: Path, env: dict[str, str], fake_bin: Path
) -> None:
    spec = make_spec(remote, "success")
    run(
        spec,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(sandbox={"mode": "bwrap"}),
        runner_factory=lambda _setup: ScriptRunner([], keep_home=True),
    )
    [agent] = _calls(fake_bin)
    assert str(job_root(scratch, spec) / "home") not in agent


def test_unsafe_bind_is_infra_failure(
    remote: str, state: Path, scratch: Path, env: dict[str, str], fake_bin: Path
) -> None:
    result = run(
        make_spec(remote, "success"),
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(sandbox={"mode": "bwrap"}),
        runner_factory=lambda _setup: ScriptRunner([HomeBind(path="/", writable=True)]),
    )
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail.startswith("sandbox: ")
    assert not fake_bin.exists()


def test_systemd_scope_limits_applied(
    remote: str, state: Path, scratch: Path, env: dict[str, str], fake_bin: Path
) -> None:
    spec = make_spec(remote, "success", verify={"commands": ["true"], "on_fail": "fail"})
    sandbox: dict[str, Any] = {
        "mode": "bwrap+systemd",
        "memory_max": "4G",
        "cpu_quota": "200%",
        "tasks_max": 512,
    }
    result = run(
        spec,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        host_cfg=host(sandbox=sandbox),
        runner_factory=lambda _setup: ScriptRunner([]),
    )
    assert result.outcome is Outcome.SUCCESS, result.detail
    # systemd-run first (outermost), then bwrap, for the agent and then for verify.
    systemd_agent, bwrap_agent, systemd_verify, _bwrap_verify = _calls(fake_bin)
    units = set()
    for argv in (systemd_agent, systemd_verify):
        cut = argv.index("--")
        unit = argv[cut - 1]
        assert argv[:cut] == [
            "--user", "--scope", "--quiet", "--collect",
            "-p", "MemoryMax=4G", "-p", "CPUQuota=200%", "-p", "TasksMax=512", unit,
        ]  # fmt: skip
        assert unit.startswith("--unit=torca-job-torca-a1b2-tickets-42-r1-")
        assert argv[cut + 1] == "bwrap"
        units.add(unit)
    assert len(units) == 2  # one scope per process
    assert bwrap_agent[0] == "--ro-bind"


@pytest.mark.skipif(not systemd_user_works()[0], reason="systemd-run --user does not work here")
def test_systemd_scope_limits_live(tmp_path: Path) -> None:
    (tmp_path / "repo").mkdir()
    (tmp_path / "tmp").mkdir()
    plan = SandboxPlan(workspace=tmp_path / "repo", job_tmp=tmp_path / "tmp", tasks_max=64)
    host_ = ProcessHost(
        wrap=lambda argv: wrap("systemd", plan, argv, unit_name=f"torca-test-{os.getpid()}")
    )
    script = 'cat "/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup | head -n1)/pids.max"'
    res = host_.run(
        ["/bin/sh", "-c", script],
        timeout_s=30,
        log_path=tmp_path / "run.log",
        env=dict(os.environ),
        cwd=tmp_path,
    )
    assert res.exit_code == 0, res.stderr_tail
    assert res.stdout_tail.strip() == "64"
