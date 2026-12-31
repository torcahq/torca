"""The ``claude_agent`` runner (M1-E5-S3): outcome mapping, credentials, options, env, probe.

No Claude binary and no network: the child runs the real SDK ``query()`` over
``torca_testing.fake_sdk_transport``, which replays the M0 spike's recorded streams.
"""

from __future__ import annotations

import itertools
import json
import os
import sys
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_sdk_transport import FIXTURE_ENV, OPTIONS_ENV

from torca.contracts.cause import Cause
from torca.contracts.parts import Limits, QuotaKind
from torca.host.process import ProcessHost
from torca.model import Outcome
from torca.plugins import RunContext, Runner, RunnerRequest, RunnerResult, load
from torca.policy import BUDGET_STOP_DETAIL
from torca.runners.claude_agent import options as options_mod
from torca.runners.claude_agent.child import build_options
from torca.runners.claude_agent.mapping import ClaudeEvidence, map_evidence
from torca.runners.claude_agent.options import ChildOptions, budget_to_pass
from torca.runners.claude_agent.runner import ClaudeAgentRunner, ProgressForwarder

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(120),
]

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "claude_agent"
NOTES = ROOT / "docs" / "agent-sdk-notes.md"

GH_TOKEN = "ghp_" + "FAKE" + "0" * 36
API_KEY = "sk-ant-api03-" + "FAKE" + "x" * 30
ACCESS = "FAKE" + "-access-token"
OTHER_TOKEN = "FAKE" + "-other-token-123"


# --------------------------------------------------------------------------------------- harness


class Harness:
    """Runs a ``ClaudeAgentRunner`` over a recorded stream; collects emitted events."""

    def __init__(self, tmp: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp = tmp
        self.monkeypatch = monkeypatch
        self.home = tmp / "home"
        (self.home / ".claude").mkdir(parents=True)
        self.job = tmp / "job"
        self.workspace = self.job / "repo"
        self.workspace.mkdir(parents=True)
        self.log_dir = self.job / "logs"
        self.env_dump = tmp / "env.json"
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.environ: dict[str, str] = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.home),
            "LANG": "C.UTF-8",
        }

    def runner(self, config: Mapping[str, Any] | None = None, **kw: Any) -> ClaudeAgentRunner:
        kw.setdefault("state_dir", self.tmp / "state")
        kw.setdefault("environ", self.environ)
        return ClaudeAgentRunner("claude", dict(config or {}), **kw)

    def request(
        self, *, budget: float | None = None, timeout_s: int = 60, **options: Any
    ) -> RunnerRequest:
        return RunnerRequest(
            job_key="inst:tickets:7:r1",
            workspace=self.workspace,
            prompt="Fix the bug.",
            model="haiku",
            limits=Limits(timeout_s=timeout_s, max_turns=10, budget_usd=budget),
            options={"permission_mode": "bypassPermissions", "repo_settings": "ignore", **options},
            log_dir=self.log_dir,
        )

    def run(
        self,
        fixture: Path | str,
        runner: ClaudeAgentRunner | None = None,
        req: RunnerRequest | None = None,
        *,
        fake: Mapping[str, Any] | None = None,
        cancel: Any = None,
        process: ProcessHost | None = None,
    ) -> RunnerResult:
        path = fixture if isinstance(fixture, Path) else FIXTURES / f"{fixture}.jsonl"
        self.environ[FIXTURE_ENV] = str(path)
        self.environ[OPTIONS_ENV] = json.dumps({"env_dump": str(self.env_dump), **(fake or {})})
        runner = runner or self.runner()
        req = req or self.request()
        ctx = RunContext(
            process=process or ProcessHost(term_grace_s=2),
            emit=lambda kind, data: self.events.append((kind, dict(data))),
            cancel_requested=cancel or (lambda: False),
            log_dir=req.log_dir,
        )
        return runner.run(req, ctx)

    def child_env(self) -> dict[str, Any]:
        data: dict[str, Any] = json.loads(self.env_dump.read_text())
        return data

    def kinds(self, kind: str) -> list[dict[str, Any]]:
        return [d for k, d in self.events if k == kind]


@pytest.fixture
def h(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:
    return Harness(tmp_path, monkeypatch)


def write_stream(path: Path, messages: list[dict[str, Any]]) -> Path:
    path.write_text("".join(json.dumps(m) + "\n" for m in messages))
    return path


def read_stream(name: str) -> list[dict[str, Any]]:
    return [json.loads(ln) for ln in (FIXTURES / f"{name}.jsonl").read_text().splitlines() if ln]


# ------------------------------------------------------------------------------- 1. the mapping

# fixture -> (outcome, error_kind, cost_usd, turns, tokens_in)
EXPECTED: dict[str, tuple[Outcome, str | None, float, int, int]] = {
    "success": (Outcome.SUCCESS, None, 0.00117122, 1, 1225),
    "tools_bypass": (Outcome.SUCCESS, None, 0.00201866, 4, 1258),
    "max_turns": (Outcome.TASK_FAILED, "error_max_turns", 0.00124219, 2, 1232),
    "budget_stop": (Outcome.TASK_FAILED, "error_max_budget_usd", 0.00117602, 1, 1225),
    "budget_stop_tools": (Outcome.TASK_FAILED, "error_max_budget_usd", 0.00108155, 1, 2),
    "permission_denied": (Outcome.TASK_FAILED, "permission_denied", 0.00217731, 4, 1258),
    "invalid_key": (Outcome.AUTH_EXPIRED, "authentication_failed", 0.0, 1, 0),
    "not_logged_in": (Outcome.AUTH_EXPIRED, "authentication_failed", 0.0, 1, 0),
    "auth_expired": (Outcome.AUTH_EXPIRED, "authentication_failed", 0.0, 1, 0),
}


def test_every_fixture_has_an_expectation() -> None:
    assert {p.stem for p in FIXTURES.glob("*.jsonl")} == set(EXPECTED)


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_mapping_fixtures(h: Harness, name: str) -> None:
    outcome, error_kind, cost, turns, tokens_in = EXPECTED[name]
    res = h.run(name)

    assert res.outcome is outcome, res.detail
    assert res.error_kind == error_kind
    budget = error_kind == "error_max_budget_usd"
    assert res.cause is (Cause.BUDGET_STOP if budget else None)
    assert res.usage.cost_usd == pytest.approx(cost)
    assert res.usage.cost_is_estimate is True  # costBasis "list": the CLI's own estimate
    assert res.usage.turns == turns
    assert res.usage.tokens_in == tokens_in
    assert res.quota is None  # every recorded rate-limit event says "allowed"
    assert res.session_ref == "00000000-0000-4000-8000-000000000001"
    assert res.runner_version == "claude-agent-sdk 0.2.195, Claude Code 2.1.348"

    # The SDK raised ResultError after each error result; the child kept the result instead.
    events = [json.loads(ln) for ln in (h.log_dir / "events.jsonl").read_text().splitlines()]
    assert events[-1]["class"] in ("ResultMessage", "exception")
    unexpected = [e for e in events if e["class"] == "exception" and not e["expected"]]
    assert not unexpected
    if outcome is Outcome.SUCCESS:
        assert res.summary_md
    if outcome is Outcome.AUTH_EXPIRED:
        assert "torca worker check --probe" in res.detail
        assert "claude auth login" in res.detail
    if name.startswith("budget_stop"):
        assert res.detail.startswith(BUDGET_STOP_DETAIL)  # the prefix torca.policy looks for


def test_auth_expired_detail_for_api_key(h: Harness) -> None:
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    res = h.run("invalid_key", h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"}))
    assert res.outcome is Outcome.AUTH_EXPIRED
    assert "Invalid API key" in res.detail
    assert "API key" in res.detail
    assert "torca worker check --probe" in res.detail


def _rate_limit(status: str, window: str = "five_hour", resets: int = 1798002000) -> dict[str, Any]:
    return {
        "status": status,
        "rate_limit_type": window,
        "resets_at": resets,
        "utilization": None,
        "raw": {
            "status": status,
            "resetsAt": resets,
            "rateLimitType": window,
            "unifiedWindows": {window: {"utilization": 1.0, "resetsAt": resets, "status": status}},
        },
    }


RESULT_OK = {"subtype": "success", "is_error": False, "num_turns": 1, "session_id": "s"}
RESULT_ERR = {"subtype": "success", "is_error": True, "num_turns": 1, "session_id": "s"}


@pytest.mark.parametrize(
    ("evidence", "outcome", "error_kind", "quota_kind", "scope"),
    [
        pytest.param(
            {
                "assistant_error": "rate_limit",
                "result": RESULT_ERR,
                "rate_limit": _rate_limit("rejected"),
            },
            Outcome.QUOTA_EXHAUSTED,
            "rate_limit",
            QuotaKind.USAGE_WINDOW,
            "five_hour",
            id="rate-limit-window",
        ),
        pytest.param(
            {"result": RESULT_OK, "rate_limit": _rate_limit("rejected", "seven_day")},
            Outcome.QUOTA_EXHAUSTED,
            "rate_limit",
            QuotaKind.USAGE_WINDOW,
            "seven_day",
            id="rejected-event",
        ),
        pytest.param(
            {"result": {**RESULT_ERR, "api_error_status": 429}},
            Outcome.QUOTA_EXHAUSTED,
            "rate_limit",
            QuotaKind.RATE_LIMIT,
            "",
            id="status-429",
        ),
        pytest.param(
            {"assistant_error": "billing_error", "result": RESULT_ERR},
            Outcome.QUOTA_EXHAUSTED,
            "billing_error",
            QuotaKind.BILLING,
            "billing",
            id="billing",
        ),
        pytest.param(
            {"assistant_error": "server_error", "result": {**RESULT_ERR, "api_error_status": 529}},
            Outcome.INFRA_FAILURE,
            "overloaded",
            QuotaKind.OVERLOADED,
            "api",
            id="overloaded-529",
        ),
        pytest.param(
            {"result": {**RESULT_ERR, "api_error_status": 500}},
            Outcome.INFRA_FAILURE,
            "server_error",
            None,
            None,
            id="server-500",
        ),
        pytest.param(
            {"result": {**RESULT_ERR, "api_error_status": 403}},
            Outcome.AUTH_EXPIRED,
            "authentication_failed",
            None,
            None,
            id="status-403",
        ),
        pytest.param(
            {"result": {**RESULT_OK, "stop_reason": "refusal"}},
            Outcome.TASK_FAILED,
            "refusal",
            None,
            None,
            id="refusal",
        ),
        pytest.param(
            {"result": {**RESULT_ERR, "subtype": "error_during_execution"}},
            Outcome.TASK_FAILED,
            "error_during_execution",
            None,
            None,
            id="unknown-error",
        ),
        pytest.param(
            {"result": RESULT_OK, "rate_limit": _rate_limit("allowed_warning")},
            Outcome.SUCCESS,
            None,
            None,
            None,
            id="warning-is-no-outcome",
        ),
        pytest.param(None, Outcome.INFRA_FAILURE, "no_result", None, None, id="no-evidence"),
    ],
)
def test_mapping_table(
    evidence: dict[str, Any] | None,
    outcome: Outcome,
    error_kind: str | None,
    quota_kind: QuotaKind | None,
    scope: str | None,
) -> None:
    res = map_evidence(_ev(evidence))
    assert res.outcome is outcome, res.detail
    assert res.error_kind == error_kind
    if quota_kind is None:
        assert res.quota is None
    else:
        assert res.quota is not None
        assert res.quota.kind is quota_kind
        assert res.quota.scope == scope
    if scope in ("five_hour", "seven_day"):
        assert res.quota is not None
        assert res.quota.resets_at == datetime.fromtimestamp(1798002000, tz=UTC)


def test_rate_limit_rejection_through_the_sdk(h: Harness) -> None:
    """A rejected window and the assistant's rate_limit error, as typed SDK messages."""
    msgs = read_stream("not_logged_in")
    init, assistant, result = msgs[0], msgs[1], msgs[-1]
    event = {
        "type": "rate_limit_event",
        "uuid": "00000000-0000-4000-8000-000000000009",
        "session_id": "00000000-0000-4000-8000-000000000001",
        "rate_limit_info": {
            "status": "rejected",
            "resetsAt": 1798002000,
            "rateLimitType": "five_hour",
            "unifiedWindows": {
                "five_hour": {"utilization": 1.0, "resetsAt": 1798002000, "status": "rejected"},
                "seven_day": {"utilization": 0.4, "resetsAt": 1798600000, "status": "allowed"},
            },
        },
    }
    assistant = {**assistant, "error": "rate_limit"}
    assistant["message"] = {
        **assistant["message"],
        "content": [{"type": "text", "text": "You've hit your limit"}],
    }
    result = {**result, "result": "You've hit your limit", "api_error_status": 429}
    path = write_stream(h.tmp / "rejected.jsonl", [init, event, assistant, result])

    res = h.run(path)

    assert res.outcome is Outcome.QUOTA_EXHAUSTED
    assert res.quota is not None
    assert res.quota.kind is QuotaKind.USAGE_WINDOW
    assert res.quota.scope == "five_hour"
    assert res.quota.resets_at == datetime.fromtimestamp(1798002000, tz=UTC)


def _rl_event(n: int, windows: dict[str, Any], status: str = "allowed") -> dict[str, Any]:
    return {
        "type": "rate_limit_event",
        "uuid": f"00000000-0000-4000-8000-00000000001{n}",
        "session_id": "00000000-0000-4000-8000-000000000001",
        "rate_limit_info": {
            "status": status,
            "resetsAt": 1798002000,
            "rateLimitType": "five_hour",
            "unifiedWindows": windows,
        },
    }


def test_mapping_captures_windows_from_raw(h: Harness) -> None:
    """Every rate-limit event counts, not only rejected ones; the latest per window wins."""
    msgs = read_stream("not_logged_in")
    init = msgs[0]
    result = {**msgs[-1], "subtype": "success", "is_error": False, "result": "done"}
    result.pop("api_error_status", None)
    first = _rl_event(
        1,
        {
            "five_hour": {"utilization": 0.5, "resetsAt": 1798002000, "status": "allowed"},
            "seven_day": {"utilization": 0.3, "resetsAt": 1798600000, "status": "allowed"},
        },
    )
    second = _rl_event(
        2,
        {"five_hour": {"utilization": 0.86, "resetsAt": 1798002000, "status": "allowed_warning"}},
        status="allowed_warning",
    )
    path = write_stream(h.tmp / "windows.jsonl", [init, first, second, result])

    res = h.run(path)

    assert [(w.window, w.utilization, w.resets_at) for w in res.windows] == [
        ("five_hour", 0.86, datetime.fromtimestamp(1798002000, tz=UTC)),
        ("seven_day", 0.3, datetime.fromtimestamp(1798600000, tz=UTC)),
    ]


def test_mapping_captures_windows_from_last_event_evidence() -> None:
    """Evidence written before the child kept ``windows``: the last event's raw windows."""
    res = map_evidence(_ev({"rate_limit": _rate_limit("rejected"), "result": RESULT_ERR}))
    assert [(w.window, w.utilization) for w in res.windows] == [("five_hour", 1.0)]
    assert res.outcome is Outcome.QUOTA_EXHAUSTED


def test_mapping_windows_empty_when_absent() -> None:
    assert map_evidence(_ev({"result": RESULT_OK})).windows == []
    assert map_evidence(None).windows == []
    bare = {"status": "allowed", "rate_limit_type": "five_hour", "raw": {"status": "allowed"}}
    assert map_evidence(_ev({"rate_limit": bare, "result": RESULT_OK})).windows == []
    junk = {"windows": {"five_hour": {"utilization": "high"}, "": {"utilization": 0.1}}}
    res = map_evidence(_ev({**junk, "result": RESULT_OK}))
    assert res.windows == []
    assert res.outcome is Outcome.SUCCESS


def _ev(evidence: dict[str, Any] | None) -> ClaudeEvidence | None:
    return None if evidence is None else ClaudeEvidence.model_validate(evidence)


# ----------------------------------------------------------------------- 2. credential plans


def test_host_login_plan(h: Harness) -> None:
    h.environ["ANTHROPIC_API_KEY"] = API_KEY
    runner = h.runner(pass_env=["ANTHROPIC_API_KEY"])  # even when the host passes it on

    plan = runner.credentials()
    assert plan.keep_home is True
    assert plan.env == {}

    res = h.run("success", runner)
    assert res.outcome is Outcome.SUCCESS
    env = h.child_env()
    assert "ANTHROPIC_API_KEY" not in env["names"]
    assert "ANTHROPIC_AUTH_TOKEN" not in env["names"]
    assert "HOME" in env["names"]
    assert runner.child_request(h.request()).options["credentials"] == "host_login"


def test_api_key_plan(h: Harness) -> None:
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    h.environ["ANTHROPIC_AUTH_TOKEN"] = OTHER_TOKEN
    runner = h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"})

    plan = runner.credentials()
    assert plan.keep_home is False
    assert plan.env == {"ANTHROPIC_API_KEY": "env:FAKE_ANTHROPIC_KEY"}

    res = h.run("success", runner)
    assert res.outcome is Outcome.SUCCESS
    names = h.child_env()["names"]
    assert "ANTHROPIC_API_KEY" in names
    assert "FAKE_ANTHROPIC_KEY" not in names
    assert "ANTHROPIC_AUTH_TOKEN" not in names
    assert runner.child_request(h.request()).options["credentials"] == "api_key"
    # The key never reaches a log or the evidence.
    for f in h.log_dir.iterdir():
        assert API_KEY not in f.read_text(errors="replace"), f.name


def test_child_home_is_real_for_host_login_and_per_job_for_api_key(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.host.process import scrub_env as real

    seen: list[dict[str, str]] = []

    def spy(*a: Any, **kw: Any) -> dict[str, str]:
        env = real(*a, **kw)
        seen.append(env)
        return env

    monkeypatch.setattr("torca.runners.claude_agent.runner.scrub_env", spy)
    h.run("success")
    assert seen[-1]["HOME"] == str(h.home)
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    h.run("success", h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"}))
    assert seen[-1]["HOME"] == str(h.job / "home")
    assert seen[-1]["ANTHROPIC_API_KEY"] == API_KEY


def test_api_key_missing_is_auth_expired(h: Harness) -> None:
    res = h.run("success", h.runner({"credentials": "env:FAKE_UNSET_KEY"}))
    assert res.outcome is Outcome.AUTH_EXPIRED
    assert "FAKE_UNSET_KEY" in res.detail
    assert "torca worker check --probe" in res.detail


def test_secret_in_agent_output_is_redacted(h: Harness) -> None:
    msgs = read_stream("success")
    for m in msgs:
        if m["type"] == "assistant":
            m["message"]["content"] = [{"type": "text", "text": f"key is {API_KEY} ok"}]
        if m["type"] == "result":
            m["result"] = f"key is {API_KEY} ok"
    path = write_stream(h.tmp / "leak.jsonl", msgs)
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    res = h.run(path, h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"}))
    assert res.outcome is Outcome.SUCCESS
    assert API_KEY not in res.summary_md
    for f in h.log_dir.iterdir():
        assert API_KEY not in f.read_text(errors="replace"), f.name
    assert all(API_KEY not in json.dumps(d) for _, d in h.events)


# ------------------------------------------------------------------------ 3. repo_settings


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "checkout"
    (root / "sub").mkdir(parents=True)
    (root / ".claude").mkdir()
    (root / ".git").mkdir()
    (root / "CLAUDE.md").write_text("End every reply with PINEAPPLE.\n@extra.md\n")
    (root / "extra.md").write_text("Put MANGO in every reply.\n")
    (root / "sub" / "CLAUDE.md").write_text("Replies about this folder include KIWI.\n")
    (root / ".git" / "CLAUDE.md").write_text("never GITFILE\n")
    (tmp_path / "outside.md").write_text("OUTSIDE text\n")
    (root / "sub" / "esc.md").write_text("@../../outside.md\n")
    hooks = {
        "hooks": {
            "SessionStart": [{"hooks": [{"type": "command", "command": "touch HOOKRAN"}]}],
            "PreToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": "true"}]}],
        },
        "apiKeyHelper": "echo FAKE-helper",
        "enableAllProjectMcpServers": True,
    }
    (root / ".claude" / "settings.json").write_text(json.dumps(hooks))
    (root / ".mcp.json").write_text(json.dumps({"mcpServers": {"x": {"command": "true"}}}))
    return root


def _cli_argv(kw: dict[str, Any]) -> list[str]:
    """The Claude Code command line the SDK would run for these options (nothing is started)."""
    from claude_agent_sdk import ClaudeAgentOptions
    from claude_agent_sdk._internal.transport.subprocess_cli import SubprocessCLITransport

    options = ClaudeAgentOptions(**{**kw, "cli_path": "/nonexistent/claude"})
    return SubprocessCLITransport("hi", options)._build_command()


@pytest.mark.parametrize("value", ["ignore", "instructions_only", "allow"])
def test_repo_settings_mapping(repo: Path, tmp_path: Path, value: str) -> None:
    req = RunnerRequest(
        job_key="k",
        workspace=repo,
        prompt="p",
        limits=Limits(timeout_s=60),
        options={},
        log_dir=tmp_path / "logs",
    )
    kw = build_options(req, ChildOptions.model_validate({"repo_settings": value}))
    argv = _cli_argv(kw)
    appended = kw["system_prompt"].get("append", "")

    assert kw["env"]["ENABLE_CLAUDEAI_MCP_SERVERS"] == "false"
    assert kw["system_prompt"]["preset"] == "claude_code"  # never the SDK's empty prompt
    if value == "ignore":
        assert kw["setting_sources"] == []
        assert "--setting-sources=" in argv
        assert not appended
        assert "--strict-mcp-config" not in argv
    elif value == "instructions_only":
        # Repository CLAUDE.md files yes (root, @ import, nested, labelled) ...
        assert "PINEAPPLE" in appended
        assert "MANGO" in appended
        assert "KIWI" in appended
        assert "## Applies to files under `sub/`" in appended
        assert appended.index("PINEAPPLE") < appended.index("KIWI")
        assert "GITFILE" not in appended
        # ... repository settings no: no project source, so no hook, MCP server or apiKeyHelper.
        assert kw["setting_sources"] == []
        assert kw["strict_mcp_config"] is True
        assert "--setting-sources=" in argv
        assert "--strict-mcp-config" in argv
        assert any(a.startswith("--append-system-prompt=") and "PINEAPPLE" in a for a in argv)
        assert not any("project" in a for a in argv)
        assert "HOOKRAN" not in appended
        assert "apiKeyHelper" not in appended
    else:
        assert kw["setting_sources"] == ["user", "project", "local"]
        assert "--setting-sources=user,project,local" in argv
        assert not appended


def test_import_never_leaves_the_repository(repo: Path) -> None:
    from torca.runners.claude_agent.instructions import build_instructions

    (repo / "sub" / "CLAUDE.md").write_text("@esc.md\n")
    text = build_instructions(repo)
    assert "OUTSIDE" not in text
    assert "@../../outside.md" in text


def test_explicit_setting_sources_win(tmp_path: Path) -> None:
    req = RunnerRequest(
        job_key="k", workspace=tmp_path, prompt="p", limits=Limits(timeout_s=60), log_dir=tmp_path
    )
    kw = build_options(req, ChildOptions(repo_settings="ignore", setting_sources=["user"]))
    assert kw["setting_sources"] == ["user"]


def test_options_passed_to_sdk(tmp_path: Path) -> None:
    req = RunnerRequest(
        job_key="k",
        workspace=tmp_path,
        prompt="p",
        model="opus",
        limits=Limits(timeout_s=60, max_turns=30, budget_usd=3.0),
        log_dir=tmp_path,
    )
    opts = ChildOptions(
        permission_mode="acceptEdits",
        allowed_tools=["Bash"],
        disallowed_tools=["WebFetch"],
        tools=["Bash", "Edit"],
        cli_path="/opt/claude",
        max_budget_usd=3.0,
    )
    kw = build_options(req, opts)
    assert kw["cwd"] == str(tmp_path)
    assert kw["model"] == "opus"
    assert kw["max_turns"] == 30
    assert kw["max_budget_usd"] == 3.0
    assert kw["permission_mode"] == "acceptEdits"
    assert kw["allowed_tools"] == ["Bash"]
    assert kw["disallowed_tools"] == ["WebFetch"]
    assert kw["tools"] == ["Bash", "Edit"]
    assert kw["cli_path"] == "/opt/claude"


def test_default_permission_mode_is_bypass() -> None:
    assert ChildOptions().permission_mode == "bypassPermissions"


def test_unknown_option_is_task_failed(h: Harness) -> None:
    res = h.run("success", req=h.request(sandbox_mode="weird"))
    assert res.outcome is Outcome.TASK_FAILED
    assert res.error_kind == "invalid_options"


# ------------------------------------------------------------------------- 4. environment


def test_child_env_scrubbed(h: Harness) -> None:
    h.environ.update(
        {
            "GITHUB_TOKEN": GH_TOKEN,
            "GH_TOKEN": GH_TOKEN,
            "TORCA_TRACKER_TOKEN": "FAKE-tracker-token",
            "PREFECT_API_URL": "http://127.0.0.1:4300/api",
            "PREFECT_API_KEY": "FAKE-prefect-key",
            "PREFECT__FLOW_RUN_ID": "00000000-0000-4000-8000-000000000000",
            "SSH_AUTH_SOCK": "/nonexistent/agent.sock",
            "ANTHROPIC_API_KEY": API_KEY,
            "CLAUDECODE": "1",
        }
    )
    res = h.run("success")
    assert res.outcome is Outcome.SUCCESS
    env = h.child_env()
    names = set(env["names"])
    for gone in (
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "TORCA_TRACKER_TOKEN",
        "SSH_AUTH_SOCK",
        "ANTHROPIC_API_KEY",
        "CLAUDECODE",
    ):
        assert gone not in names, gone
    assert not [n for n in names if n.startswith("PREFECT_")]
    assert env["values"]["ENABLE_CLAUDEAI_MCP_SERVERS"] == "false"
    assert {"PATH", "HOME", "TMPDIR"} <= names
    assert GH_TOKEN not in (h.log_dir / "agent.log").read_text()


def test_workspace_module_cannot_shadow_the_child(h: Harness) -> None:
    (h.workspace / "json.py").write_text("raise SystemExit('shadowed')\n")
    (h.workspace / "torca.py").write_text("raise SystemExit('shadowed')\n")
    assert h.run("success").outcome is Outcome.SUCCESS


# -------------------------------------------------------------------------------- 5. probe


def test_probe_without_sdk(h: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)  # import raises ImportError
    runner = h.runner()

    probe = runner.probe()
    assert probe.available is False
    assert "install torca-cli[claude]" in probe.detail

    runner.auth_flag.parent.mkdir(parents=True)
    runner.auth_flag.write_text("")
    probe = runner.probe()
    assert probe.available is False
    assert probe.authenticated is False


def test_probe_auth_flag_sticky(h: Harness) -> None:
    _write_login(h.home, token=ACCESS, expires=4102444800000)
    runner = h.runner()
    assert runner.probe().authenticated is True

    runner.auth_flag.parent.mkdir(parents=True)
    runner.auth_flag.write_text("")
    probe = runner.probe()
    assert probe.available is True
    assert probe.authenticated is False
    assert "torca worker check --probe" in probe.detail
    assert runner.auth_flag == h.tmp / "state" / "auth_failed" / "claude"


def _write_login(home: Path, *, token: str, expires: int) -> None:
    data = {"claudeAiOauth": {"accessToken": token, "refreshToken": token, "expiresAt": expires}}
    path = home / ".claude" / ".credentials.json"
    path.write_text(json.dumps(data))
    path.chmod(0o600)


def test_probe_reports_versions_and_credentials(h: Harness) -> None:
    runner = h.runner()
    probe = runner.probe()
    assert probe.available is True
    assert probe.version == "claude-agent-sdk 0.2.195, Claude Code 2.1.348"
    if sys.platform != "darwin":
        assert probe.authenticated is False  # no credential file
        assert "not logged in" in probe.detail

    _write_login(h.home, token="", expires=0)  # what a failed refresh leaves behind
    probe = runner.probe()
    assert probe.authenticated is False
    assert "FAKE" not in probe.detail

    _write_login(h.home, token=ACCESS, expires=4102444800000)
    probe = runner.probe()
    assert probe.authenticated is True
    assert "FAKE" not in probe.detail

    keyed = h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"})
    assert keyed.probe().authenticated is False
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    assert keyed.probe().authenticated is True
    assert API_KEY not in keyed.probe().detail


def test_probe_bad_cli_path(h: Harness) -> None:
    probe = h.runner({"options": {"cli_path": str(h.tmp / "missing-claude")}}).probe()
    assert probe.available is False
    assert "cli_path" in probe.detail


def test_probe_deep_runs_one_session(h: Harness) -> None:
    runner = h.runner()
    runner.auth_flag.parent.mkdir(parents=True)
    runner.auth_flag.write_text("")  # deep ignores the flag: it is what clears it
    h.environ[FIXTURE_ENV] = str(FIXTURES / "success.jsonl")
    assert runner.probe(deep=True).authenticated is True
    h.environ[FIXTURE_ENV] = str(FIXTURES / "auth_expired.jsonl")
    probe = runner.probe(deep=True)
    assert probe.authenticated is False
    assert "torca worker check --probe" in probe.detail


def test_loaded_from_the_builtin_table() -> None:
    cls = load("runner", "claude_agent")
    assert cls is ClaudeAgentRunner
    runner: Runner = ClaudeAgentRunner()
    assert isinstance(runner, Runner)


# ------------------------------------------------------------------ 6. progress, broken stream


def test_progress_lines_forwarded(tmp_path: Path) -> None:
    path = tmp_path / "progress.jsonl"
    now = [0.0]
    emitted: list[tuple[float, str, dict[str, Any]]] = []
    fwd = ProgressForwarder(
        path, lambda k, d: emitted.append((now[0], k, dict(d))), clock=lambda: now[0]
    )
    with path.open("w") as f:
        for second in range(13):
            now[0] = float(second)
            f.write(json.dumps({"kind": "progress", "turn": second + 1, "tool": None, "text": ""}))
            f.write("\n")
            if second == 7:
                f.write(json.dumps({"kind": "quota.warning", "scope": "five_hour"}) + "\n")
            f.write('{"kind": "progress", "turn": 99')  # partial line: not read yet
            f.flush()
            fwd.poll()
            f.write(', "tool": "Bash"}\n')

    progress = [(t, d) for t, k, d in emitted if k == "progress"]
    assert [t for t, _ in progress] == [0.0, 5.0, 10.0]
    times = [t for t, _ in progress]
    assert all(b - a >= 5.0 for a, b in itertools.pairwise(times))
    # The newest complete line each time (the partial "99" line is read only once complete).
    assert [d["turn"] for _, d in progress] == [1, 6, 11]
    warnings = [(t, d) for t, k, d in emitted if k == "quota.warning"]
    assert warnings == [(7.0, {"scope": "five_hour"})]  # not throttled


def test_progress_lines_forwarded_during_run(h: Harness) -> None:
    res = h.run("tools_bypass", fake={"delay_s": 0.05})
    assert res.outcome is Outcome.SUCCESS
    progress = h.kinds("progress")
    # Five turns arrive within well under 5 s: only one is forwarded, the newest one waiting at the
    # first poll (which turn that is depends on the poll timing).
    assert len(progress) == 1
    started = h.kinds("agent_started")
    assert len(started) == 1
    assert started[0]["pgid"] > 1
    lines = [json.loads(ln) for ln in (h.log_dir / "progress.jsonl").read_text().splitlines()]
    assert len(lines) == 5  # one per top-level assistant message
    forwarded = {**progress[0], "kind": "progress"}
    assert forwarded in lines


def test_stream_end_without_result_is_infra_failure(h: Harness) -> None:
    res = h.run("success", fake={"truncate": True, "exit_code": None})
    assert res.outcome is Outcome.INFRA_FAILURE
    assert res.error_kind == "no_result"
    assert "without a result" in res.detail

    res = h.run("max_turns", fake={"truncate": True, "exit_code": 137})
    assert res.outcome is Outcome.INFRA_FAILURE
    assert "ProcessError" in res.detail


def test_child_crash_without_evidence_is_infra_failure(h: Harness) -> None:
    res = h.run(h.tmp / "missing.jsonl")
    assert res.outcome is Outcome.INFRA_FAILURE


def test_timeout(h: Harness) -> None:
    res = h.run(
        "success",
        req=h.request(timeout_s=2),
        fake={"delay_s": 30},
        process=ProcessHost(term_grace_s=1),
    )
    assert res.outcome is Outcome.TIMEOUT
    assert "2 s" in res.detail


def test_cancel_stops_the_child(h: Harness) -> None:
    started = time.monotonic()
    res = h.run("success", fake={"delay_s": 30}, cancel=lambda: True)
    assert res.outcome is Outcome.CANCELLED
    assert time.monotonic() - started < 20


# ---------------------------------------------------------------------------------- 7. budget


def test_budget_branch(h: Harness) -> None:
    # V12 (e): enforced under a subscription login, so the budget is passed for both login kinds.
    assert options_mod.BUDGET_ENFORCED_UNDER_SUBSCRIPTION is True
    notes = NOTES.read_text()
    assert "`max_budget_usd` is enforced under a subscription login" in notes

    host = h.runner()
    assert host.child_request(h.request(budget=2.5)).options["max_budget_usd"] == 2.5
    assert host.child_request(h.request()).options["max_budget_usd"] is None
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY
    keyed = h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"})
    assert keyed.child_request(h.request(budget=2.5)).options["max_budget_usd"] == 2.5

    # enforce_budget = "auto": API-key logins only; false: never.
    auto = h.runner({"enforce_budget": "auto"})
    assert auto.child_request(h.request(budget=2.5)).options["max_budget_usd"] is None
    auto_key = h.runner({"enforce_budget": "auto", "credentials": "env:FAKE_ANTHROPIC_KEY"})
    assert auto_key.child_request(h.request(budget=2.5)).options["max_budget_usd"] == 2.5
    off = h.runner({"enforce_budget": False})
    assert off.child_request(h.request(budget=2.5)).options["max_budget_usd"] is None

    # A budget stop is a task failure with a plain reason.
    res = h.run("budget_stop", host, h.request(budget=0.000001))
    assert res.outcome is Outcome.TASK_FAILED
    assert res.detail.startswith(BUDGET_STOP_DETAIL)  # the prefix torca.policy looks for


@pytest.mark.parametrize(
    ("budget", "credentials", "enforce", "expected"),
    [
        (1.0, "host_login", True, 1.0),
        (1.0, "api_key", True, 1.0),
        (1.0, "host_login", "auto", None),
        (1.0, "api_key", "auto", 1.0),
        (1.0, "host_login", False, None),
        (None, "api_key", True, None),
    ],
)
def test_budget_to_pass(budget: Any, credentials: Any, enforce: Any, expected: Any) -> None:
    assert budget_to_pass(budget, credentials=credentials, enforce_budget=enforce) == expected


def test_without_subscription_enforcement_only_api_keys_get_a_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(options_mod, "BUDGET_ENFORCED_UNDER_SUBSCRIPTION", False)
    assert budget_to_pass(1.0, credentials="host_login", enforce_budget=True) is None
    assert budget_to_pass(1.0, credentials="api_key", enforce_budget=True) == 1.0


# ------------------------------------------------------------- 8. leftover background (3230)


def _bash_in_background(command: str) -> dict[str, Any]:
    return {
        "type": "assistant",
        "message": {
            "model": "claude-haiku-5-5",
            "id": "msg_FAKE_bg",
            "type": "message",
            "role": "assistant",
            "content": [
                {
                    "type": "tool_use",
                    "id": "toolu_FAKE_bg",
                    "name": "Bash",
                    "input": {"command": command, "run_in_background": True},
                }
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 1, "output_tokens": 1},
        },
        "parent_tool_use_id": None,
        "session_id": "00000000-0000-4000-8000-000000000001",
    }


def _console(h: Harness) -> str:
    return (h.log_dir / "console.log").read_text()


def _evidence(h: Harness) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((h.log_dir / "result.json").read_text())
    return data


def test_silence_after_result_ends_the_run_with_that_result(h: Harness) -> None:
    stream = write_stream(h.tmp / "s.jsonl", read_stream("success"))
    started = time.monotonic()
    res = h.run(stream, fake={"hang": True, "result_quiet_s": 1}, req=h.request(timeout_s=60))
    assert time.monotonic() - started < 30
    assert res.outcome is Outcome.SUCCESS, res.detail
    assert res.usage.cost_usd == pytest.approx(0.00117122)
    assert _evidence(h)["stopped_after_result"]["quiet_s"] == 1
    assert "[stopped] background command still running 1 s after the final result" in _console(h)


def test_new_turn_within_the_quiet_time_counts(h: Harness) -> None:
    first = read_stream("success")
    *head, assistant, result = first
    second = {**result, "total_cost_usd": 0.5, "result": "second"}
    stream = write_stream(
        h.tmp / "s.jsonl", [*head, assistant, result, {"_sleep_s": 1}, assistant, second]
    )
    res = h.run(stream, fake={"hang": True, "result_quiet_s": 3})
    assert res.outcome is Outcome.SUCCESS, res.detail
    assert res.usage.cost_usd == pytest.approx(0.5)
    assert _evidence(h)["result"]["result"] == "second"
    assert _evidence(h)["stopped_after_result"] is not None


def test_an_agent_that_works_again_is_not_stopped_while_a_command_is_silent(h: Harness) -> None:
    *head, assistant, result = read_stream("success")
    second = {**result, "total_cost_usd": 0.5, "result": "second"}
    # The second turn is silent for longer than the quiet time, as during a long test run.
    turns = [*head, assistant, result, {"_sleep_s": 0.2}, assistant, {"_sleep_s": 3}, second]
    stream = write_stream(h.tmp / "s.jsonl", turns)
    res = h.run(stream, fake={"hang": True, "result_quiet_s": 1}, req=h.request(timeout_s=60))
    assert res.outcome is Outcome.SUCCESS, res.detail
    assert _evidence(h)["result"]["result"] == "second"
    # The limit is back after the second result.
    assert _evidence(h)["stopped_after_result"] is not None


def test_stream_that_ends_by_itself_stops_nothing(h: Harness) -> None:
    res = h.run("success", fake={"result_quiet_s": 1})
    assert res.outcome is Outcome.SUCCESS
    assert _evidence(h)["stopped_after_result"] is None
    assert "[stopped]" not in _console(h)


def test_error_result_behaves_as_before(h: Harness) -> None:
    res = h.run("max_turns", fake={"result_quiet_s": 1})
    assert res.outcome is Outcome.TASK_FAILED
    assert res.error_kind == "error_max_turns"
    # An error result does not start the quiet time: a stream left open ends at the timeout only.
    res = h.run(
        "max_turns",
        req=h.request(timeout_s=4),
        fake={"hang": True, "result_quiet_s": 1, "exit_code": None},
        process=ProcessHost(term_grace_s=1),
    )
    assert res.outcome is Outcome.TIMEOUT


def test_leftover_background_sleep_is_stopped(h: Harness) -> None:
    pid_file = h.tmp / "sleep.pid"
    first = read_stream("success")
    *head, assistant, result = first
    stream = write_stream(
        h.tmp / "s.jsonl", [*head, _bash_in_background("sleep 300"), assistant, result]
    )
    spawn = ["sh", "-c", f'echo $$ > "{pid_file}"; exec sleep 300']
    res = h.run(stream, fake={"hang": True, "result_quiet_s": 1, "spawn": spawn})
    assert res.outcome is Outcome.SUCCESS, res.detail
    pid = int(pid_file.read_text())
    deadline = time.monotonic() + 5
    while _alive(pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not _alive(pid)
    stopped = _evidence(h)["stopped_after_result"]
    assert stopped["commands"] == ["sleep 300"]
    assert stopped["processes"] >= 1
    assert "after the final result: sleep 300\n" in _console(h)


def _alive(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] not in ("Z", "X")
    except FileNotFoundError:
        return False


def test_the_child_writes_every_field_the_present_version_wrote(h: Harness) -> None:
    """The model the child writes names the same keys as the dict it wrote before (ticket 3620)."""
    res = h.run(write_stream(h.tmp / "s.jsonl", read_stream("success")))
    assert res.outcome is Outcome.SUCCESS, res.detail
    before = json.loads(
        (ROOT / "tests/fixtures/runner_output/evidence/claude_agent_crashed.json").read_text()
    )
    written = _evidence(h)
    assert written["schema"] == "torca.claude_agent.evidence/1"
    assert set(written) - {"windows"} == set(before)
    assert isinstance(written["result"]["session_id"], str)


# ------------------------------------------------------------ refused tool calls (DENIED-CALLS)

_DENIED = {"permission_denials": [{"tool_name": "Bash"}, {"tool_name": "Bash"}]}


def test_a_call_refused_by_a_hook_does_not_fail_a_session_that_never_prompts() -> None:
    init = {"permissionMode": "bypassPermissions"}
    done = {**RESULT_OK, **_DENIED, "result": "DONE"}
    res = map_evidence(_ev({"init": init, "result": done}))
    assert (res.outcome, res.error_kind, res.summary_md) == (Outcome.SUCCESS, None, "DONE")
    assert res.detail == "agent finished; 2 tool call(s) refused by a rule or hook: Bash"

    failed = {**RESULT_ERR, **_DENIED, "subtype": "error_during_execution"}
    res = map_evidence(_ev({"init": init, "result": failed}))
    assert (res.outcome, res.error_kind) == (Outcome.TASK_FAILED, "error_during_execution")


@pytest.mark.parametrize("init", [None, {}, {"permissionMode": "default"}, {"permissionMode": 1}])
def test_a_refused_prompt_still_fails_the_job(init: dict[str, Any] | None) -> None:
    res = map_evidence(_ev({"init": init, "result": {**RESULT_OK, **_DENIED}}))
    assert (res.outcome, res.error_kind) == (Outcome.TASK_FAILED, "permission_denied")
    assert res.detail == "2 tool call(s) refused by the permission mode: Bash"
