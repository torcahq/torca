"""RUNNER-KEY: a runner's `credentials` reaches the worker as a reference in the job spec."""

# ruff: noqa: F811  (the imported pytest fixtures are used as arguments)

import json
import logging
from pathlib import Path
from typing import Any

import pytest

from tests.unit.core.test_job import (  # noqa: F401  (fixtures)
    Leaky,
    Ports,
    env,
    make_spec,
    remote,
    run,
    scratch,
    state,
)
from torca.config.resolve import _runner_spec
from torca.config.schema import HostConfig, TorcaConfig
from torca.contracts.cause import Cause
from torca.contracts.jobspec import JobSpec, RunnerSpec
from torca.contracts.parts import Limits
from torca.core.job import RunnerCredentialsError, RunnerSetup, default_runner_factory
from torca.flows import job as job_flow
from torca.model import Outcome
from torca.plugins import RunContext, RunnerRequest, RunnerResult, auth_flag_name

KEY = "sk-ant-api03-" + "FAKE" + "k" * 30
OTHER = "FAKE-other-login-token"


def _setup(tmp_path: Path, credentials: str | None) -> RunnerSetup:
    extra: dict[str, Any] = {} if credentials is None else {"credentials": credentials}
    return RunnerSetup(
        name="claude",
        type="claude_agent",
        state_dir=tmp_path / "state",
        environ={
            "PATH": "/usr/bin",
            "HOME": str(tmp_path / "home"),
            "TORCA_KEY": KEY,
            "ANTHROPIC_API_KEY": OTHER,
            "ANTHROPIC_AUTH_TOKEN": OTHER,
        },
        pass_env=("ANTHROPIC_API_KEY",),
        **extra,
    )


def _agent_env(tmp_path: Path, credentials: str | None) -> dict[str, str]:
    runner = default_runner_factory(_setup(tmp_path, credentials))
    req = RunnerRequest(
        job_key="i:t:1:r1",
        workspace=tmp_path / "ws",
        prompt="x",
        model=None,
        limits=Limits(timeout_s=60),
        options={},
        log_dir=tmp_path / "job" / "logs",
    )
    return runner._child_env(req)  # type: ignore[attr-defined]


def test_a_reference_gives_the_agent_that_key_and_no_other_login(tmp_path: Path) -> None:
    env = _agent_env(tmp_path, "env:TORCA_KEY")
    assert env["ANTHROPIC_API_KEY"] == KEY
    assert "ANTHROPIC_AUTH_TOKEN" not in env
    assert OTHER not in env.values()
    assert "TORCA_KEY" not in env


def test_the_default_gives_the_agent_no_key(tmp_path: Path) -> None:
    for credentials in (None, "host_login"):
        env = _agent_env(tmp_path, credentials)
        assert "ANTHROPIC_API_KEY" not in env
        assert "ANTHROPIC_AUTH_TOKEN" not in env
        assert KEY not in env.values()


def test_the_spec_carries_the_reference_and_the_default() -> None:
    cfg = TorcaConfig.model_validate(
        {
            "runners": {
                "plain": {"type": "claude_agent"},
                "keyed": {"type": "claude_agent", "credentials": "env:TORCA_KEY"},
            }
        }
    )
    limits = Limits(timeout_s=60)
    chosen: Any = {"runner": ("keyed",), "model": (None,)}
    for k in ("timeout_s", "max_turns", "budget_usd"):
        chosen[k] = (getattr(limits, k),)
    spec = _runner_spec(_Proj(), cfg, chosen)  # type: ignore[arg-type]
    assert spec.credentials == "env:TORCA_KEY"
    chosen["runner"] = ("plain",)
    assert _runner_spec(_Proj(), cfg, chosen).credentials == "host_login"  # type: ignore[arg-type]
    # A spec from a Bridge that does not send the field means the machine's login.
    old = {"name": "c", "type": "claude_agent", "limits": {"timeout_s": 5}}
    assert RunnerSpec.model_validate(old).credentials == "host_login"


class _Proj:
    repo_settings = None


def test_an_unresolvable_reference_fails_the_job_naming_it(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    spec = make_spec(remote)
    data = spec.model_dump(by_alias=True)
    data["runner"]["credentials"] = "env:NO_SUCH_KEY"
    ports = Ports()
    called: list[RunnerSetup] = []
    result = run(
        data,
        ports,
        state=state,
        scratch=scratch,
        env=env,
        runner_factory=lambda s: called.append(s) or pytest.fail("runner built"),  # type: ignore[func-returns-value]
    )
    assert result.outcome is Outcome.TASK_FAILED
    assert result.cause is Cause.RUNNER_CREDENTIALS
    assert "env:NO_SUCH_KEY" in result.detail
    assert not called
    assert len(ports.reports) == 1


def test_a_malformed_reference_is_not_echoed(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    data = make_spec(remote).model_dump(by_alias=True)
    data["runner"]["credentials"] = KEY  # a pasted key, not a reference
    result = run(data, Ports(), state=state, scratch=scratch, env=env)
    assert result.outcome is Outcome.TASK_FAILED
    assert KEY not in result.to_json()


def test_a_blocked_ticket_is_not_retried() -> None:
    from torca.contracts.jobresult import JobResult
    from torca.policy import cause_for

    result = JobResult.model_validate(
        {
            "job_key": "i:t:1:r1",
            "outcome": "task_failed",
            "detail": "runner_credentials: the runner's credentials reference 'env:X' ...",
            "cause": "runner_credentials",
        }
    )
    assert cause_for(result) is Cause.RUNNER_CREDENTIALS


def test_the_key_is_redacted_in_output(
    remote: str,
    state: Path,
    scratch: Path,
    env: dict,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    env["TORCA_KEY"] = KEY
    data = make_spec(remote, "emit_secret").model_dump(by_alias=True)
    data["runner"]["credentials"] = "env:TORCA_KEY"
    assert KEY not in json.dumps(data)

    # An agent that echoes the key it was given: the worker's own redactor knows it.
    class Echo(Leaky):
        def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
            ctx.emit("progress", {"text": f"using {KEY}"})
            return RunnerResult(outcome=Outcome.TASK_FAILED, detail=f"failed with {KEY}")

    ports = Ports()
    result = run(
        data, ports, state=state, scratch=scratch, env=env, runner_factory=lambda _s: Echo()
    )
    assert KEY not in result.to_json()
    assert KEY not in caplog.text
    assert "[REDACTED]" in result.detail


def test_the_sign_in_guard_does_not_decline_for_an_unresolvable_reference(
    remote: str, tmp_path: Path
) -> None:
    """The job must fail once and name the reference: a declined job would be offered again."""
    data = make_spec(remote).model_dump(by_alias=True)
    for ref, probed, key in (
        ("env:NO_SUCH_KEY", False, None),
        ("env:GOOD_KEY", True, "claude|env:GOOD_KEY"),
        ("host_login", True, None),
    ):
        data["runner"]["credentials"] = ref
        data["runner"]["name"] = "claude"
        data["runner"]["type"] = "claude_agent"
        ports = job_flow.PrefectJobPorts(
            HostConfig.model_validate({"name": "test-host", "limit": 1}),
            spec=JobSpec.model_validate(data),
            state_dir=tmp_path / "state",
            scratch=tmp_path / "scratch",
            run_id="00000000-0000-0000-0000-000000000001",
            environ={"GOOD_KEY": KEY},
        )
        assert bool(ports._probes()) is probed, ref
        if key is not None:
            assert ports._probe_keys() == {"claude": key}
        if ref == "host_login":
            assert ports._probe_keys() == {}


def test_an_auth_failure_of_a_keyed_job_sets_the_flag_of_that_key_only(
    remote: str, state: Path, scratch: Path, env: dict
) -> None:
    from tests.unit.core.test_job import FlaggedFake
    from torca.host.guards import auth_failed_at
    from torca.plugins import auth_key

    env["TORCA_KEY"] = KEY
    data = make_spec(remote, "auth_expired").model_dump(by_alias=True)
    data["runner"]["credentials"] = "env:TORCA_KEY"
    name = data["runner"]["name"]
    result = run(
        data,
        Ports(),
        state=state,
        scratch=scratch,
        env=env,
        runner_factory=lambda s: FlaggedFake(
            s.state_dir / "auth_failed" / auth_flag_name(s.name, s.credentials)
        ),
    )
    assert result.outcome is Outcome.AUTH_EXPIRED
    assert auth_failed_at(state, auth_key(name, "env:TORCA_KEY")) is not None
    assert auth_failed_at(state, name) is None  # the machine's login is not blamed
    assert not (state / "auth_failed" / name).exists()


def test_a_runner_that_cannot_take_the_key_is_not_declined(remote: str, tmp_path: Path) -> None:
    """The guard must not raise: the job fails in ``_work`` with its cause instead."""
    data = make_spec(remote).model_dump(by_alias=True)
    data["runner"]["credentials"] = "env:GOOD_KEY"

    def refuses(setup: RunnerSetup) -> Any:
        raise RunnerCredentialsError(setup.credentials, "this runner type takes no key")

    ports = job_flow.PrefectJobPorts(
        HostConfig.model_validate({"name": "test-host", "limit": 1}),
        spec=JobSpec.model_validate(data),
        state_dir=tmp_path / "state",
        scratch=tmp_path / "scratch",
        run_id="00000000-0000-0000-0000-000000000001",
        environ={"GOOD_KEY": KEY},
        runner_factory=refuses,
    )
    assert ports._probes() == {}
