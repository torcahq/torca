"""The ``shell`` runner (M1-E5-S1): env and argv, result file, exit-status rules, progress."""

from __future__ import annotations

import json
import os
import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_runner_shell import runner as shell
from torca_runner_shell.runner import PROGRESS_MAX_CHARS, ShellRunner

from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost
from torca.model import Outcome
from torca.plugins import RunContext, Runner, RunnerRequest, RunnerResult

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(60),
]

ROOT = Path(__file__).resolve().parents[3]
ECHO_AGENT = ROOT / "examples" / "agents" / "echo_agent.py"
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)


class Harness:
    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.job = tmp / "job"
        self.workspace = self.job / "repo"
        self.workspace.mkdir(parents=True)
        self.log_dir = self.job / "logs"
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.environ = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp / "realhome"),
            "LANG": "C.UTF-8",
            "GH_TOKEN": "FAKE-forge-token",
        }

    def script(self, body: str) -> list[str]:
        path = self.tmp / "agent.py"
        path.write_text(textwrap.dedent(body))
        return [sys.executable, str(path)]

    def runner(self, **configured: Any) -> ShellRunner:
        return ShellRunner(
            "shell",
            {"type": "shell", "options": configured},
            environ=self.environ,
            clock=lambda: NOW,
        )

    def run(self, configured: list[str], *, timeout_s: int = 30, **options: Any) -> RunnerResult:
        return self.run_job(self.runner(command=configured), timeout_s=timeout_s, **options)

    def run_job(self, runner: ShellRunner, *, timeout_s: int = 30, **options: Any) -> RunnerResult:
        req = RunnerRequest(
            job_key="inst:tickets:7:r1",
            workspace=self.workspace,
            prompt="Fix the bug.",
            model="some-model",
            limits=Limits(timeout_s=timeout_s),
            options={"permission_mode": "bypassPermissions", **options},
            log_dir=self.log_dir,
        )
        ctx = RunContext(
            process=ProcessHost(term_grace_s=1),
            emit=lambda kind, data: self.events.append((kind, dict(data))),
            cancel_requested=lambda: False,
            log_dir=self.log_dir,
        )
        return runner.run(req, ctx)

    def result_script(self, result: object) -> list[str]:
        payload = result if isinstance(result, str) else json.dumps(result)
        return self.script(
            f"""
            import os
            open(os.environ["TORCA_RESULT_FILE"], "w").write({payload!r})
            """
        )


@pytest.fixture
def h(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


def test_is_a_runner() -> None:
    assert isinstance(ShellRunner(), Runner)
    assert ShellRunner.__dict__["PLUGIN_NAME"] == "shell"  # discovery reads it on the class only
    assert not hasattr(shell, "PLUGIN_NAME")
    assert ShellRunner.provider == "shell"


def test_env_and_argv(h: Harness) -> None:
    out = h.tmp / "seen.json"
    cmd = h.script(
        f"""
        import json, os, sys
        keys = ["TORCA_PROMPT_FILE", "TORCA_WORKSPACE", "TORCA_RESULT_FILE", "TORCA_MODEL",
                "TORCA_TIMEOUT_S", "GH_TOKEN", "HOME"]
        seen = {{k: os.environ.get(k) for k in keys}}
        seen["argv"] = sys.argv[1:]
        seen["cwd"] = os.getcwd()
        seen["prompt"] = open(os.environ["TORCA_PROMPT_FILE"]).read()
        json.dump(seen, open({str(out)!r}, "w"))
        """
    )
    result = h.run([*cmd, "--flag", "two words", "$HOME"], timeout_s=45)
    assert result.outcome is Outcome.SUCCESS, result.detail
    seen = json.loads(out.read_text())
    assert seen["argv"] == ["--flag", "two words", "$HOME"]  # argv as is, no shell
    assert seen["cwd"] == str(h.workspace)
    assert seen["prompt"] == "Fix the bug."
    assert seen["TORCA_WORKSPACE"] == str(h.workspace)
    assert seen["TORCA_RESULT_FILE"] == str(h.log_dir / "shellresult.json")
    assert seen["TORCA_MODEL"] == "some-model"
    assert seen["TORCA_TIMEOUT_S"] == "45"
    assert seen["GH_TOKEN"] is None  # scrubbed environment
    assert seen["HOME"] == str(h.job / "home")


def test_job_options_override_config(h: Harness) -> None:
    result = h.run(["false"], command=[sys.executable, "-c", "pass"])
    assert result.outcome is Outcome.SUCCESS


def test_result_file_quota_with_reset(h: Harness) -> None:
    result = h.run(
        h.result_script(
            {
                "schema": "torca.shellresult/1",
                "outcome": "quota_exhausted",
                "detail": "usage limit reached",
                "quota": {"resets_at": "2026-12-17T18:00:00Z", "utilization": 1.0},
            }
        )
    )
    assert result.outcome is Outcome.QUOTA_EXHAUSTED
    assert result.detail == "usage limit reached"
    assert result.quota is not None
    assert result.quota.kind is QuotaKind.RATE_LIMIT
    assert result.quota.resets_at == datetime(2026, 12, 17, 18, 0, tzinfo=UTC)
    assert [(w.window, w.utilization) for w in result.windows] == [("shell", 1.0)]


def test_result_file_quota_reset_from_detail(h: Harness) -> None:
    result = h.run(
        h.result_script({"outcome": "quota_exhausted", "detail": "try again in 30 minutes"})
    )
    assert result.quota is not None
    assert result.quota.resets_at == datetime(2026, 12, 17, 12, 30, tzinfo=UTC)


def test_result_file_usage(h: Harness) -> None:
    result = h.run(
        h.result_script(
            {
                "outcome": "success",
                "summary_md": "Fixed **it**.",
                "usage": {"input_tokens": 1200, "output_tokens": 300, "cost_usd": 0.42, "turns": 5},
                "quota": {"utilization": 0.5},
            }
        )
    )
    assert result.outcome is Outcome.SUCCESS
    assert result.summary_md == "Fixed **it**."
    assert result.usage.tokens_in == 1200
    assert result.usage.tokens_out == 300
    assert result.usage.cost_usd == pytest.approx(0.42)
    assert result.usage.turns == 5
    assert result.quota is None
    assert [w.utilization for w in result.windows] == [0.5]


def test_result_file_decides_over_exit_code(h: Harness) -> None:
    cmd = h.script(
        """
        import os, sys
        open(os.environ["TORCA_RESULT_FILE"], "w").write('{"outcome": "task_failed"}')
        sys.exit(0)
        """
    )
    assert h.run(cmd).outcome is Outcome.TASK_FAILED


@pytest.mark.parametrize(
    ("payload", "why"),
    [
        ("{not json", "not JSON"),
        ("[1, 2]", "not a JSON object"),
        ('{"outcome": "great"}', "outcome"),
        ('{"outcome": "cancelled"}', "outcome"),
        ('{"detail": "no outcome"}', "outcome"),
        ('{"outcome": "success", "usage": {"input_tokens": -1}}', "input_tokens"),
        ('{"outcome": "success", "schema": "torca.shellresult/2"}', "schema"),
        ('{"outcome": "success", "surprise": 1}', "surprise"),
    ],
)
def test_malformed_result_file_infra_failure(h: Harness, payload: str, why: str) -> None:
    result = h.run(h.result_script(payload))
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail.startswith("bad result file: ")
    assert why in result.detail


def test_no_result_file_exit_code(h: Harness) -> None:
    assert h.run(h.script("print('done')")).outcome is Outcome.SUCCESS
    failed = h.run(h.script("import sys; print('tests failed'); sys.exit(3)"))
    assert failed.outcome is Outcome.TASK_FAILED
    assert "3" in failed.detail
    quota = h.run(
        h.script("import sys; print('429 Too Many Requests. Retry-After: 60'); sys.exit(1)")
    )
    assert quota.outcome is Outcome.QUOTA_EXHAUSTED
    assert quota.quota is not None
    assert quota.quota.resets_at == datetime(2026, 12, 17, 12, 1, tzinfo=UTC)
    auth = h.run(h.script("import sys; sys.stderr.write('Error: not logged in\\n'); sys.exit(1)"))
    assert auth.outcome is Outcome.AUTH_EXPIRED


def test_stale_result_file_is_removed(h: Harness) -> None:
    h.log_dir.mkdir(parents=True)
    (h.log_dir / "shellresult.json").write_text('{"outcome": "success"}')
    assert h.run(h.script("import sys; sys.exit(2)")).outcome is Outcome.TASK_FAILED


def test_exit_127_infra_failure(h: Harness) -> None:
    via_shell = h.run(["sh", "-c", "no-such-agent-command-xyz"])
    assert via_shell.outcome is Outcome.INFRA_FAILURE
    missing = h.run([str(h.tmp / "no-such-agent")])
    assert missing.outcome is Outcome.INFRA_FAILURE
    assert missing.error_kind == "spawn_failed"


def test_timeout(h: Harness) -> None:
    result = h.run(h.script("import time; time.sleep(30)"), timeout_s=1)
    assert result.outcome is Outcome.TIMEOUT


def test_progress_lines_emitted(h: Harness) -> None:
    long = "x" * 500
    cmd = h.script(
        f"""
        import sys
        print("TORCA_PROGRESS reading the code", flush=True)
        print("not progress", flush=True)
        print("  TORCA_PROGRESS indented is not progress", flush=True)
        sys.stderr.write("TORCA_PROGRESS from stderr\\n")
        print("TORCA_PROGRESS {long}", end="")
        """
    )
    assert h.run(cmd).outcome is Outcome.SUCCESS
    texts = [d["text"] for k, d in h.events if k == "progress"]
    assert sorted(texts) == sorted(["reading the code", "from stderr", "x" * PROGRESS_MAX_CHARS])
    assert [k for k, _ in h.events].count("agent_started") == 1
    # a second run in the same folder emits only its own lines
    h.events.clear()
    h.run(h.script("print('TORCA_PROGRESS second')"))
    assert [d["text"] for k, d in h.events if k == "progress"] == ["second"]


def test_probe(h: Harness) -> None:
    ok = ShellRunner(config={"options": {"command": ["sh", "-c", "true"]}}, environ=h.environ)
    probe = ok.probe()
    assert probe.available
    assert probe.authenticated is None
    missing = ShellRunner(config={"command": ["no-such-agent-xyz"]}, environ=h.environ).probe()
    assert not missing.available
    assert "no-such-agent-xyz" in missing.detail
    assert not ShellRunner(config={"command": []}, environ=h.environ).probe().available
    # without config (the job flow builds it so) the command is checked when the job runs
    assert ShellRunner(environ=h.environ).probe().available


def test_worker_constructor_call(tmp_path: Path) -> None:
    from torca.config.schema import RunnerConfig

    cfg = RunnerConfig(type="shell", options={"command": ["no-such-agent-xyz"]})
    runner = ShellRunner("mine", cfg, state_dir=tmp_path)
    assert runner._resolve_options().command == ["no-such-agent-xyz"]
    assert not runner.probe().available


def _key_and_home(h: Harness, seen: Path) -> list[str]:
    return h.script(
        f"""
        import os
        open({str(seen)!r}, "w").write(os.environ.get("KEY", "-") + " " + os.environ["HOME"])
        """
    )


def test_job_options_cannot_set_env_or_keep_home(h: Harness) -> None:
    secret = h.tmp / "other.key"
    secret.write_text("FAKE-other-key")
    secret.chmod(0o600)
    h.environ["MY_KEY"] = "FAKE-agent-key"
    seen = h.tmp / "seen.txt"
    cmd = _key_and_home(h, seen)
    for ref in (f"file:{secret}", "env:MY_KEY", "env:NOT_SET_ANYWHERE"):
        result = h.run(cmd, keep_home=True, env={"KEY": ref})
        assert result.outcome is Outcome.SUCCESS, result.detail
        assert seen.read_text() == f"- {h.job / 'home'}"


@pytest.mark.parametrize("command_from", ["config", "job"])
def test_credentials_and_run_use_the_config(h: Harness, command_from: str) -> None:
    h.environ["MY_KEY"] = "FAKE-agent-key"
    seen = h.tmp / "seen.txt"
    cmd = _key_and_home(h, seen)
    configured: dict[str, Any] = {"keep_home": True, "env": {"KEY": "env:MY_KEY"}}
    job: dict[str, Any] = {}
    (configured if command_from == "config" else job)["command"] = cmd
    runner = h.runner(**configured)
    plan = runner.credentials()
    assert plan.keep_home
    assert plan.env == {"KEY": "env:MY_KEY"}
    result = h.run_job(runner, **job, keep_home=False, env={})
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert seen.read_text() == f"FAKE-agent-key {h.tmp / 'realhome'}"


def test_configured_secret_not_available(h: Harness) -> None:
    runner = h.runner(command=["true"], env={"KEY": "env:NOT_SET_ANYWHERE"})
    assert h.run_job(runner).outcome is Outcome.AUTH_EXPIRED


def test_invalid_options(h: Harness) -> None:
    result = h.run([], command=[])
    assert result.outcome is Outcome.TASK_FAILED
    assert result.error_kind == "invalid_options"


def test_echo_agent_example_runs(h: Harness) -> None:
    result = h.run([sys.executable, str(ECHO_AGENT)])
    assert result.outcome is Outcome.SUCCESS, result.detail
    assert "Fix the bug." in (h.workspace / "ECHO.md").read_text()
    assert result.usage.turns == 1
    assert [d["text"] for k, d in h.events if k == "progress"] == ["writing ECHO.md"]
    assert len(ECHO_AGENT.read_text().splitlines()) <= 30


def test_every_option_is_documented_in_configuration_md() -> None:
    """The core's ``docs/configuration.md`` lists the keys of every runner type (the check of
    ``tests/unit/test_docs_config_reference.py`` for a type that is not part of the core)."""
    from torca_runner_shell.runner import ShellOptions

    text = (ROOT / "docs" / "configuration.md").read_text(encoding="utf-8")
    section = text.split("### Runner `shell`", 1)[1].split("\n### ", 1)[0]
    assert [key for key in ShellOptions.model_fields if f"`{key}`" not in section] == []
