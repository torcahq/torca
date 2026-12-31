"""The ``gemini_cli`` runner (M2-E5-S6).

The agent is ``tests/fixtures/bin/gemini``, a stub that replays a fixture of ``stream-json`` events.
The fixtures follow the event format of Gemini CLI 0.74.0; they were written by hand, not recorded.
No agent and no network.
"""

from __future__ import annotations

import json
import os
import sys
import tomllib
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_runner_gemini.runner import GeminiCliRunner, GeminiEvidence

from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost
from torca.model import Outcome
from torca.plugins import (
    CredentialPlan,
    HomeBind,
    RunContext,
    RunnerRequest,
    RunnerResult,
    auth_flag_name,
)
from torca.runners.stream import StreamEnd

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(60),
]

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "gemini_cli"
BIN = ROOT / "tests" / "fixtures" / "bin"
KEY = "FAKE-gemini-key-0000000000000000"


class Run:
    def __init__(self, tmp: Path) -> None:
        self.log_dir = tmp / "job" / "logs"
        self.repo = tmp / "job" / "repo"
        self.home = tmp / "home"
        self.record = tmp / "record.json"
        self.repo.mkdir(parents=True)
        self.home.mkdir()
        self.events: list[tuple[str, dict[str, Any]]] = []

    def request(self, **options: Any) -> RunnerRequest:
        return RunnerRequest(
            job_key="inst:tickets:7:r1",
            workspace=self.repo,
            prompt="Fix the bug.",
            model="gemini-example",
            limits=Limits(timeout_s=30, max_turns=10),
            options=options,
            log_dir=self.log_dir,
        )

    def runner(self, fixture: str = "success", **config: Any) -> GeminiCliRunner:
        environ = {
            "PATH": f"{BIN}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}",
            "HOME": str(self.home),
            "GEMINI_API_KEY": "FAKE-inherited",
            "GEMINI_STUB_FIXTURE": str(FIXTURES / f"{fixture}.jsonl"),
            "GEMINI_STUB_RECORD": str(self.record),
            "TEST_KEY": KEY,
        }
        return GeminiCliRunner(
            config=config,
            state_dir=self.log_dir.parent / "state",
            environ=environ,
            pass_env=("GEMINI_STUB_FIXTURE", "GEMINI_STUB_RECORD"),
            progress_interval_s=0.0,
        )

    def __call__(self, fixture: str = "success", **options: Any) -> RunnerResult:
        ctx = RunContext(
            process=ProcessHost(term_grace_s=2),
            emit=lambda kind, data: self.events.append((kind, dict(data))),
            cancel_requested=lambda: False,
            log_dir=self.log_dir,
        )
        return self.runner(fixture).run(self.request(**options), ctx)

    def recorded(self) -> Mapping[str, Any]:
        value: Mapping[str, Any] = json.loads(self.record.read_text())
        return value


@pytest.fixture
def run(tmp_path: Path) -> Run:
    return Run(tmp_path)


@pytest.mark.parametrize(
    ("fixture", "outcome", "error_kind"),
    [
        ("success", Outcome.SUCCESS, None),
        ("quota_reset", Outcome.QUOTA_EXHAUSTED, "rate_limit"),
        ("quota_no_reset", Outcome.QUOTA_EXHAUSTED, "rate_limit"),
        ("auth_expired", Outcome.AUTH_EXPIRED, "auth_expired"),
        ("error_event", Outcome.TASK_FAILED, "agent_error"),
        ("no_result", Outcome.INFRA_FAILURE, "no_result"),
    ],
)
def test_mapping_fixtures(run: Run, fixture: str, outcome: Outcome, error_kind: str | None) -> None:
    before = datetime.now(tz=UTC)
    res = run(fixture)
    assert (res.outcome, res.error_kind) == (outcome, error_kind), res.detail
    assert res.runner_version == "Gemini CLI 0.74.0"
    assert res.session_ref == "00000000-0000-4000-8000-000000000001"
    if fixture == "success":
        assert res.summary_md == "Fixed the bug."
        assert (res.usage.tokens_in, res.usage.tokens_out, res.usage.cache_read) == (400, 100, 800)
        progress = [d for k, d in run.events if k == "progress"]
        assert progress == [{"turn": 1, "tool": "read_file", "text": "I will read the file."}]
        assert (run.log_dir / "events.jsonl").read_text().count("\n") == 8
    elif fixture == "quota_reset":
        assert res.quota is not None
        assert res.quota.resets_at is not None
        wait = timedelta(hours=3, minutes=12, seconds=5)
        assert before + wait <= res.quota.resets_at <= datetime.now(tz=UTC) + wait
    elif fixture == "quota_no_reset":
        assert res.quota is not None
        assert res.quota.resets_at is None
        assert (res.quota.kind, res.quota.scope) == (QuotaKind.USAGE_WINDOW, "daily")
    elif fixture == "error_event":
        assert "Invalid stream" in res.detail
    elif fixture == "no_result":
        assert "Error: stream closed" in res.detail


def _end(**kw: Any) -> StreamEnd:
    values: dict[str, Any] = {
        "timed_out": False,
        "timeout_s": 30.0,
        "cancelled": False,
        "exit_code": 1,
        "signal": None,
        "stderr_tail": "",
    }
    return StreamEnd(**{**values, **kw})


@pytest.mark.parametrize(
    ("evidence", "stderr", "outcome", "error_kind"),
    [
        ({"exit_code": 41}, "Please set an Auth method", Outcome.AUTH_EXPIRED, "auth_expired"),
        ({"exit_code": 173}, "", Outcome.QUOTA_EXHAUSTED, "rate_limit"),
        ({"exit_code": 247}, "", Outcome.INFRA_FAILURE, "server_error"),
        ({"exit_code": 52}, "", Outcome.INFRA_FAILURE, "cli_config"),
        ({"exit_code": 53}, "", Outcome.TASK_FAILED, "error_max_turns"),
        (
            {
                "result": {"status": "success"},
                "errors": [{"severity": "error", "message": "Maximum session turns exceeded"}],
            },
            "",
            Outcome.TASK_FAILED,
            "error_max_turns",
        ),
        (
            {"exit_code": 1, "result": {"status": "error", "error": {"message": "fetch failed"}}},
            "",
            Outcome.INFRA_FAILURE,
            "server_error",
        ),
        (
            {"result": {"status": "success"}},
            "429 Too Many Requests, retrying",
            Outcome.SUCCESS,
            None,
        ),
        ({"spawn_error": "No such file"}, "", Outcome.INFRA_FAILURE, "spawn_failed"),
    ],
)
def test_mapping_rows(
    run: Run,
    evidence: dict[str, Any],
    stderr: str,
    outcome: Outcome,
    error_kind: str | None,
) -> None:
    res = run.runner().map_events(GeminiEvidence.model_validate(evidence), _end(stderr_tail=stderr))
    assert (res.outcome, res.error_kind) == (outcome, error_kind), res.detail


def test_timeout_and_cancel(run: Run) -> None:
    runner = run.runner()
    assert runner.map_events(None, _end(timed_out=True)).outcome is Outcome.TIMEOUT
    assert runner.map_events(None, _end(cancelled=True)).outcome is Outcome.CANCELLED


@pytest.mark.parametrize("value", ["ignore", "instructions_only", "allow"])
def test_repo_settings_mapping(run: Run, value: str) -> None:
    (run.repo / "GEMINI.md").write_text("Use tabs.\n")
    (run.repo / "sub").mkdir()
    (run.repo / "sub" / "GEMINI.md").write_text("Sub rules.\n")
    outside = run.home / "secret.md"
    outside.write_text("outside the checkout")
    (run.repo / "linked").mkdir()
    (run.repo / "linked" / "GEMINI.md").symlink_to(outside)

    assert run(repo_settings=value).outcome is Outcome.SUCCESS
    seen = run.recorded()
    argv, env, settings = seen["argv"], seen["env"], seen["settings"]
    job_config = run.log_dir.parent / "gemini"
    assert Path(env["GEMINI_CLI_SYSTEM_SETTINGS_PATH"]) == job_config / "settings.json"
    assert not job_config.is_relative_to(run.repo)
    if value == "allow":
        assert env["GEMINI_CLI_TRUST_WORKSPACE"] == "true"
        assert "--extensions" not in argv
        assert "hooksConfig" not in settings
        assert "advanced" not in settings
    else:
        assert env["GEMINI_CLI_TRUST_WORKSPACE"] == "false"
        assert argv[argv.index("--extensions") + 1] == "none"
        assert settings["security"]["folderTrust"] == {"enabled": False}
        assert settings["hooksConfig"] == {"enabled": False}
        assert settings["skills"] == {"enabled": False}
        assert settings["advanced"] == {"ignoreLocalEnv": True}
    assert settings["model"] == {"maxSessionTurns": 10}

    if value == "instructions_only":
        assert "Use tabs." in seen["stdin"]
        assert "files under `sub/`" in seen["stdin"]
        assert "outside the checkout" not in seen["stdin"]
        assert seen["stdin"].endswith("# Task\n\nFix the bug.")
    else:
        assert seen["stdin"] == "Fix the bug."


def test_host_system_settings_are_kept(run: Run, tmp_path: Path) -> None:
    host = tmp_path / "system.json"
    host.write_text(json.dumps({"security": {"auth": {"enforcedType": "oauth-personal"}}}))
    runner = run.runner()
    runner._environ = {**runner._environ, "GEMINI_CLI_SYSTEM_SETTINGS_PATH": str(host)}
    env = runner.env(run.request())
    security = json.loads(Path(env["GEMINI_CLI_SYSTEM_SETTINGS_PATH"]).read_text())["security"]
    assert security["auth"] == {"enforcedType": "oauth-personal"}
    assert security["folderTrust"] == {"enabled": False}


def test_no_yolo_by_default(run: Run) -> None:
    assert run().outcome is Outcome.SUCCESS
    seen = run.recorded()
    assert "--yolo" not in seen["argv"]
    assert "--approval-mode" not in seen["argv"]
    rules = tomllib.loads(seen["policy"])["rule"]
    allowed = {r["toolName"] for r in rules}
    assert "write_file" in allowed
    assert not allowed & {"*", "run_shell_command", "web_fetch"}

    assert run(approval="all").outcome is Outcome.SUCCESS
    seen = run.recorded()
    assert "--yolo" in seen["argv"]
    assert [r["toolName"] for r in tomllib.loads(seen["policy"])["rule"]] == ["*"]


def test_allowed_tools_policy(run: Run) -> None:
    assert run(allowed_tools=["run_shell_command(uv run pytest)"]).outcome is Outcome.SUCCESS
    [rule] = tomllib.loads(run.recorded()["policy"])["rule"]
    assert rule["toolName"] == "run_shell_command"
    assert rule["commandPrefix"] == "uv run pytest"


@pytest.mark.parametrize(
    "options", [{"allowed_tools": ["*"]}, {"allowed_tools": ["read_file(x)"]}, {"nope": 1}]
)
def test_invalid_options(run: Run, options: dict[str, Any]) -> None:
    res = run(**options)
    assert (res.outcome, res.error_kind) == (Outcome.TASK_FAILED, "invalid_options")
    assert not run.record.exists()


def test_credentials(run: Run) -> None:
    host = run.runner()
    assert host.provider == "google"
    assert host.credentials() == CredentialPlan(
        keep_home=True, binds=[HomeBind(path="~/.gemini", writable=True)]
    )
    env = host.env(run.request())
    assert env["HOME"] == str(run.home)
    assert "GEMINI_API_KEY" not in env

    api = run.runner(credentials="env:TEST_KEY")
    env = api.env(run.request())
    assert env["GEMINI_API_KEY"] == KEY
    assert env["HOME"] != str(run.home)
    settings = json.loads(Path(env["GEMINI_CLI_SYSTEM_SETTINGS_PATH"]).read_text())
    assert settings["security"]["auth"] == {"selectedType": "gemini-api-key"}


def test_probe_reports_no_sandbox_capability(run: Run) -> None:
    runner = run.runner()
    assert "sandbox" not in runner.capabilities
    probe = runner.probe()
    assert probe.available
    assert probe.version == "Gemini CLI 0.74.0"
    assert probe.authenticated is False
    assert "no sandbox" in probe.detail
    assert "tested range" not in probe.detail

    (run.home / ".gemini").mkdir()
    (run.home / ".gemini" / "oauth_creds.json").write_text("{}")
    assert runner.probe().authenticated is True
    runner.auth_flag.parent.mkdir(parents=True)
    runner.auth_flag.write_text("x")
    assert runner.probe().authenticated is False


def test_probe_without_binary(tmp_path: Path) -> None:
    probe = GeminiCliRunner(environ={"PATH": str(tmp_path)}, state_dir=tmp_path).probe()
    assert probe.available is False
    assert "no sandbox" in probe.detail


def test_argv_golden(run: Run) -> None:
    job_config = run.log_dir.parent / "gemini"
    assert run.runner().argv(run.request(permission_mode="bypassPermissions")) == [
        sys.executable,
        "-P",
        "-m",
        "torca_runner_gemini.runner",
        str(run.log_dir),
        "--",
        "gemini",
        "-p",
        "",
        "--output-format",
        "stream-json",
        "--model",
        "gemini-example",
        "--extensions",
        "none",
        "--policy",
        str(job_config / "policy.toml"),
    ]


def test_plugin_name() -> None:
    assert GeminiCliRunner.PLUGIN_NAME == "gemini_cli"


def test_a_keyed_runner_has_an_auth_flag_of_its_own(tmp_path: Path) -> None:
    """A bad API key must not block the machine sign-in jobs of the same runner, or the reverse."""
    host = GeminiCliRunner("gemini", state_dir=tmp_path)
    keyed = GeminiCliRunner("gemini", {"credentials": "env:SOME_KEY"}, state_dir=tmp_path)
    assert host.auth_flag.name == "gemini"
    assert keyed.auth_flag.name == auth_flag_name("gemini", "env:SOME_KEY")
    assert keyed.auth_flag != host.auth_flag
