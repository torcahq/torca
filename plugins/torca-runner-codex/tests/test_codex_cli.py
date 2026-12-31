"""The ``codex_cli`` runner against the stub ``tests/fixtures/bin/codex``; no network, no Codex."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_runner_codex.runner import CodexCliRunner, Collector

from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost
from torca.plugins import Outcome, RunContext, RunnerRequest, RunnerResult, auth_flag_name
from torca.runners.stream import StreamEnd

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "codex_cli"
BIN = ROOT / "tests" / "fixtures" / "bin"
RESET = datetime.fromtimestamp(1797541200, tz=UTC)


def make_runner(
    tmp_path: Path, fixture: str = "success", credentials: str = "host_login", **env: str
) -> CodexCliRunner:
    user = tmp_path / "user"
    (user / ".codex").mkdir(parents=True, exist_ok=True)
    (user / ".codex" / "auth.json").write_text("{}", encoding="utf-8")
    environ = {
        "PATH": f"{BIN}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(user),
        "TORCA_TEST_CODEX_FIXTURE": str(FIXTURES / f"{fixture}.jsonl"),
        "TORCA_TEST_CODEX_RECORD": str(tmp_path / "seen.json"),
        **env,
    }
    return CodexCliRunner(
        config={"credentials": credentials}, environ=environ, state_dir=tmp_path / "state"
    )


def request(tmp_path: Path, model: str | None = None, **options: Any) -> RunnerRequest:
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    return RunnerRequest(
        job_key="job-1",
        workspace=work,
        prompt="Fix the bug.",
        model=model,
        limits=Limits(timeout_s=60),
        options=options,
        log_dir=tmp_path / "job" / "logs",
    )


def run(runner: CodexCliRunner, req: RunnerRequest) -> RunnerResult:
    ctx = RunContext(
        process=ProcessHost(),
        emit=lambda _kind, _data: None,
        cancel_requested=lambda: False,
        log_dir=req.log_dir,
    )
    return runner.run(req, ctx)


def seen(tmp_path: Path) -> dict[str, Any]:
    value: dict[str, Any] = json.loads((tmp_path / "seen.json").read_text(encoding="utf-8"))
    return value


def mapped(tmp_path: Path, events: list[Any], exit_code: int = 0) -> RunnerResult:
    collector = Collector()
    for event in events:
        collector.add(event)
    end = StreamEnd(False, 60, False, exit_code, None, "")
    return make_runner(tmp_path).map_events(collector.evidence, end)


def fixture_events(name: str) -> list[Any]:
    text = (FIXTURES / f"{name}.jsonl").read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines()]


def test_argv_golden(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    base = ["codex", "exec", "--json", "--sandbox", "workspace-write"]
    base += ["-c", 'approval_policy="never"', "--skip-git-repo-check"]
    ignore = ["--ignore-rules", "-c", "project_doc_max_bytes=0"]
    req = request(tmp_path)
    assert runner.codex_argv(req) == [*base, *ignore, "-"]
    with_model = runner.codex_argv(request(tmp_path, model="example-model"))
    assert with_model == [*base, *ignore, "--model", "example-model", "-"]
    argv = runner.argv(req)
    assert argv[1:6] == ["-P", "-m", "torca_runner_codex.runner", str(req.log_dir), "--"]
    assert argv[6:] == runner.codex_argv(req)
    assert runner.stdin(req) == b"Fix the bug."
    assert runner.provider == "openai"


@pytest.mark.parametrize(
    ("fixture", "outcome", "error_kind", "exit_code"),
    [
        ("success", Outcome.SUCCESS, None, 0),
        ("usage_limit", Outcome.QUOTA_EXHAUSTED, "usage_limit", 1),
        ("auth_expired", Outcome.AUTH_EXPIRED, "auth", 1),
        ("sandbox_denial", Outcome.TASK_FAILED, "permission_denied", 0),
        ("no_result", Outcome.INFRA_FAILURE, "no_result", 0),
    ],
)
def test_mapping_fixtures(
    tmp_path: Path, fixture: str, outcome: Outcome, error_kind: str | None, exit_code: int
) -> None:
    events = fixture_events(fixture)
    res = mapped(tmp_path, events, exit_code)
    assert (res.outcome, res.error_kind) == (outcome, error_kind)
    assert res.session_ref == events[0]["thread_id"]
    if fixture == "success":
        assert res.summary_md == "Fixed the bug; 3 tests pass."
        assert (res.usage.tokens_in, res.usage.cache_read, res.usage.tokens_out) == (200, 1000, 80)
        assert res.usage.turns == 1
    if fixture == "usage_limit":
        # Without a rollout file the reset time comes from the message (local time).
        assert res.quota is not None
        assert res.quota.kind is QuotaKind.USAGE_WINDOW
        assert res.quota.resets_at == datetime(2026, 12, 18, 9, 0).astimezone(UTC)


@pytest.mark.parametrize(
    ("message", "outcome", "error_kind"),
    [
        ("Quota exceeded. Check your plan and billing details.", "quota_exhausted", "billing"),
        ("unexpected status 429 Too Many Requests: slow", "quota_exhausted", "rate_limit"),
        ("unexpected status 503 Service Unavailable: x", "infra_failure", "server_error"),
        ("something else", "task_failed", "turn_failed"),
    ],
)
def test_other_failures(tmp_path: Path, message: str, outcome: str, error_kind: str) -> None:
    res = mapped(tmp_path, [{"type": "turn.failed", "error": {"message": message}}], 1)
    assert (res.outcome.value, res.error_kind) == (outcome, error_kind)


def test_error_event_before_success_is_ignored(tmp_path: Path) -> None:
    events = [
        {"type": "error", "message": "stream disconnected, retrying"},
        {"type": "turn.completed", "usage": {}},
    ]
    assert mapped(tmp_path, events).outcome is Outcome.SUCCESS


@pytest.mark.parametrize("mode", ["ignore", "instructions_only", "allow"])
def test_repo_settings_mapping(tmp_path: Path, mode: str) -> None:
    runner = make_runner(tmp_path)
    req = request(tmp_path, repo_settings=mode, permission_mode="bypassPermissions")
    assert run(runner, req).outcome is Outcome.SUCCESS
    got = seen(tmp_path)
    user_home = tmp_path / "user" / ".codex"
    codex_home = Path(got["env"]["CODEX_HOME"])
    assert ("project_doc_max_bytes=0" in got["argv"]) is (mode == "ignore")
    assert ("--ignore-rules" in got["argv"]) is (mode != "allow")
    if mode == "allow":
        assert codex_home == user_home
        return
    assert codex_home != user_home
    assert 'trust_level = "untrusted"' in (codex_home / "config.toml").read_text(encoding="utf-8")
    auth = codex_home / "auth.json"
    assert auth.is_symlink()
    assert auth.resolve() == (user_home / "auth.json").resolve()


def test_api_key_not_in_logs(tmp_path: Path) -> None:
    key = "sk-" + "FAKE" * 8
    runner = make_runner(tmp_path, credentials="env:EXAMPLE_KEY", EXAMPLE_KEY=key)
    req = request(tmp_path)
    res = run(runner, req)
    got = seen(tmp_path)
    assert got["env"]["OPENAI_API_KEY"] == got["env"]["CODEX_API_KEY"] == key
    assert "EXAMPLE_KEY" not in got["env"]
    assert not (Path(got["env"]["CODEX_HOME"]) / "auth.json").exists()
    assert res.outcome is Outcome.SUCCESS
    assert key not in res.model_dump_json()
    logs = list(req.log_dir.iterdir())
    assert {"agent.log", "events.jsonl", "result.json"} <= {p.name for p in logs}
    for path in logs:
        assert key not in path.read_text(encoding="utf-8"), path.name


def test_missing_api_key(tmp_path: Path) -> None:
    res = run(make_runner(tmp_path, credentials="env:EXAMPLE_KEY"), request(tmp_path))
    assert (res.outcome, res.error_kind) == (Outcome.AUTH_EXPIRED, "no_credential")


@pytest.mark.parametrize(
    ("options", "error_kind"),
    [({"codex_path": "/nonexistent/codex"}, "spawn_failed"), ({"tools": []}, "invalid_options")],
)
def test_run_that_cannot_start(tmp_path: Path, options: dict[str, Any], error_kind: str) -> None:
    res = run(make_runner(tmp_path), request(tmp_path, **options))
    assert res.error_kind == error_kind


def test_stub_binary_run_classifies_quota(tmp_path: Path) -> None:
    runner = make_runner(tmp_path, "usage_limit", OPENAI_API_KEY="sk-" + "FAKE" * 8)
    res = run(runner, request(tmp_path))
    assert res.outcome is Outcome.QUOTA_EXHAUSTED
    assert res.quota is not None
    assert (res.quota.scope, res.quota.resets_at) == ("five_hour", RESET)
    windows = [(w.window, w.utilization) for w in res.windows]
    assert windows == [("five_hour", 1.0), ("seven_day", 0.55)]
    assert res.runner_version == "0.178.0"
    assert seen(tmp_path)["stdin"] == "Fix the bug."
    assert "OPENAI_API_KEY" not in seen(tmp_path)["env"]  # host login: no inherited key


def test_version_outside_range_warns(tmp_path: Path) -> None:
    probe = make_runner(tmp_path, TORCA_TEST_CODEX_VERSION="9.0.0").probe()
    assert probe.available
    assert probe.authenticated
    assert "outside the tested range" in probe.detail
    assert "repo_settings" in probe.detail
    assert "outside the tested range" not in make_runner(tmp_path).probe().detail


def test_probe_without_login_and_deep(tmp_path: Path) -> None:
    runner = make_runner(tmp_path)
    assert runner.probe(deep=True).authenticated is True
    (tmp_path / "user" / ".codex" / "auth.json").unlink()
    assert runner.probe().authenticated is False


def test_credentials_plan(tmp_path: Path) -> None:
    plan = make_runner(tmp_path).credentials()
    assert plan.keep_home
    assert [(b.path, b.writable) for b in plan.binds] == [("~/.codex", True)]


def test_a_keyed_runner_has_an_auth_flag_of_its_own(tmp_path: Path) -> None:
    """A bad API key must not block the machine sign-in jobs of the same runner, or the reverse."""
    host = CodexCliRunner("codex", state_dir=tmp_path)
    keyed = CodexCliRunner("codex", {"credentials": "env:SOME_KEY"}, state_dir=tmp_path)
    assert host.auth_flag.name == "codex"
    assert keyed.auth_flag.name == auth_flag_name("codex", "env:SOME_KEY")
    assert keyed.auth_flag != host.auth_flag
