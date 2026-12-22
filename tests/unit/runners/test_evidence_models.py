"""The result file of each stream runner is a model shared by writer and reader (ticket 3620).

Evidence that does not fit the model is no evidence: the runner's no-result row, never an
exception. Files written by the version before the models still map to the same result.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from torca.model import Outcome
from torca.plugins import RunnerResult
from torca.runners.claude_agent.child import _misfit, _Recorder
from torca.runners.claude_agent.mapping import ClaudeEvidence, ClaudeResult, map_evidence
from torca.runners.claude_agent.runner import ClaudeAgentRunner
from torca.runners.codex_cli import CodexCliRunner
from torca.runners.gemini_cli import GeminiCliRunner
from torca.runners.stream import StreamEnd, StreamRunner, _write_evidence, read_evidence

ROOT = Path(__file__).resolve().parents[3]
FIXTURES = ROOT / "tests" / "fixtures" / "runner_output" / "evidence"
END = StreamEnd(
    timed_out=False, timeout_s=600, cancelled=False, exit_code=0, signal=None, stderr_tail=""
)
ENV = {"HOME": "/nonexistent", "PATH": "/usr/bin"}


def _runner(name: str) -> StreamRunner[Any]:
    if name == "claude":
        return ClaudeAgentRunner(environ=ENV)
    if name == "codex":
        return CodexCliRunner(environ=ENV)
    return GeminiCliRunner(environ=ENV)


def _map(path: Path) -> RunnerResult:
    runner = _runner(path.name.split("_")[0])
    return runner.map_events(read_evidence(path, runner.evidence_model), END)


# The files below were written in the shape of the version before the models (the child's dict);
# expected.json is what that version mapped them to (``raw`` aside, checked below).
PRESENT = sorted(p.name for p in FIXTURES.glob("*_*.json"))


@pytest.mark.parametrize("name", PRESENT)
def test_a_file_of_the_present_version_maps_to_the_same_result(name: str) -> None:
    expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
    # cause and cause_paths are newer than expected.json (RESULT-CAUSE).
    got = _map(FIXTURES / name).model_dump(mode="json", exclude={"raw", "cause", "cause_paths"})
    assert got == expected[name.removesuffix(".json")]


@pytest.mark.parametrize("name", [n for n in PRESENT if not n.startswith("codex")])
def test_raw_is_the_result_as_written(name: str) -> None:
    written = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    assert _map(FIXTURES / name).raw == written["result"]


@pytest.mark.parametrize("name", [n for n in PRESENT if n.startswith("codex")])
def test_codex_raw_is_the_evidence_as_written(name: str) -> None:
    written = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    assert _map(FIXTURES / name).raw == written


@pytest.mark.parametrize("runner", ["claude", "codex", "gemini"])
@pytest.mark.parametrize(
    "result", [[{"session_id": "s"}], "done", None], ids=["list", "str", "null"]
)
def test_a_result_that_is_not_an_object_is_no_result(
    tmp_path: Path, runner: str, result: object
) -> None:
    source = next(n for n in PRESENT if n.startswith(runner) and "success" in n)
    evidence = json.loads((FIXTURES / source).read_text(encoding="utf-8"))
    # Codex has no ``result``: its turn's ``usage`` and the rollout's ``rate_limits`` are objects.
    keys = ["usage", "rate_limits"] if runner == "codex" else ["result"]
    for key in keys:
        evidence[key] = result
    if runner == "codex":
        evidence["completed"] = False  # no terminal event: the no-result row
    path = tmp_path / f"{runner}_result.json"
    path.write_text(json.dumps(evidence), encoding="utf-8")

    res = _map(path)

    assert (res.outcome, res.error_kind) == (Outcome.INFRA_FAILURE, "no_result"), res.detail


@pytest.mark.parametrize("runner", ["claude", "codex", "gemini"])
@pytest.mark.parametrize("text", ["[]", '"done"', "null", "{broken", "\xff"])
def test_a_file_that_is_not_an_object_is_no_evidence(
    tmp_path: Path, runner: str, text: str
) -> None:
    path = tmp_path / "result.json"
    path.write_bytes(text.encode("latin-1"))
    model = _runner(runner).evidence_model
    assert read_evidence(path, model) is None
    res = _runner(runner).map_events(None, END)
    assert (res.outcome, res.error_kind) == (Outcome.INFRA_FAILURE, "no_result")


@pytest.mark.parametrize("bad", ["odd", 1.5, [], {"x": "y"}], ids=["str", "float", "list", "dict"])
@pytest.mark.parametrize("runner", ["claude", "codex", "gemini"])
def test_an_odd_side_field_never_costs_the_result(tmp_path: Path, runner: str, bad: object) -> None:
    """A CLI that changes a number of its usage report must not fail finished work."""
    source = next(n for n in PRESENT if n.startswith(runner) and "success" in n)
    paths = {
        "claude": [
            ("result", "usage"),
            ("result", "usage", "input_tokens"),
            ("result", "model_usage"),
            ("result", "num_turns"),
            ("result", "total_cost_usd"),
            ("result", "session_id"),
            ("result", "result"),
            ("rate_limit",),
            ("windows",),
        ],
        "codex": [("usage",), ("usage", "input_tokens"), ("rate_limits",), ("thread_id",)],
        "gemini": [("init",), ("result", "stats"), ("result", "stats", "input_tokens")],
    }
    for keys in paths[runner]:
        evidence = json.loads((FIXTURES / source).read_text(encoding="utf-8"))
        at = evidence
        for key in keys[:-1]:
            at = at[key]
        at[keys[-1]] = bad
        path = tmp_path / f"{runner}_result.json"
        path.write_text(json.dumps(evidence), encoding="utf-8")
        res = _map(path)
        assert res.outcome is Outcome.SUCCESS, (keys, res.detail)


def test_a_rejected_limit_with_an_odd_number_is_still_a_limit() -> None:
    limit = {"status": "rejected", "rate_limit_type": "five_hour", "utilization": "all"}
    res = map_evidence(ClaudeEvidence.model_validate({"rate_limit": limit}))
    assert res.outcome is Outcome.QUOTA_EXHAUSTED


def test_one_malformed_window_does_not_hide_a_rejected_limit(tmp_path: Path) -> None:
    """The child keeps the rest of the event, and an old file with such a window still reads."""
    sdk = pytest.importorskip("claude_agent_sdk")
    windows = {
        "five_hour": {"status": "rejected", "utilization": 1.0, "resetsAt": 1_800_000_000},
        "seven_day": {"status": "allowed", "utilization": "high", "resetsAt": "2027-01-15"},
    }
    recorder = _Recorder(tmp_path)
    info = sdk.RateLimitInfo(
        status="rejected", rate_limit_type="five_hour", raw={"unifiedWindows": windows}
    )
    recorder.on_message(sdk.RateLimitEvent(rate_limit_info=info, uuid="u", session_id="s"))
    path = tmp_path / "read.json"
    limit = {"status": "rejected", "rate_limit_type": "five_hour"}
    path.write_text(
        json.dumps(
            {
                "rate_limit": {**limit, "raw": {"unifiedWindows": windows}},
                "result": {"subtype": "success", "is_error": False},
            }
        ),
        encoding="utf-8",
    )

    for evidence in (recorder.evidence, read_evidence(path, ClaudeEvidence)):
        assert evidence is not None
        assert evidence.exception is None
        res = map_evidence(evidence)
        assert res.outcome is Outcome.QUOTA_EXHAUSTED, res.detail
        assert res.quota is not None
        assert res.quota.scope == "five_hour"
        assert res.quota.resets_at is not None
        assert [w.window for w in res.windows] == ["five_hour"]


def test_unknown_fields_are_ignored_and_missing_ones_get_defaults(tmp_path: Path) -> None:
    path = tmp_path / "result.json"
    path.write_text(json.dumps({"result": {"subtype": "success"}, "new": 1}), encoding="utf-8")
    ev = read_evidence(path, ClaudeEvidence)
    assert ev is not None
    assert ev.result is not None
    assert (ev.turns, ev.windows, ev.result.session_id) == (0, None, None)


def test_the_console_error_is_written_back_without_losing_fields(tmp_path: Path) -> None:
    path = tmp_path / "result.json"
    path.write_bytes((FIXTURES / "claude_agent_denied.json").read_bytes())
    ev = read_evidence(path, ClaudeEvidence)
    assert ev is not None
    _write_evidence(path, ev.model_copy(update={"console_forward_error": "console file shrank"}))
    written = json.loads(path.read_text(encoding="utf-8"))
    before = json.loads((FIXTURES / "claude_agent_denied.json").read_text(encoding="utf-8"))
    assert written == {**before, "console_forward_error": "console file shrank"}


def test_a_misfit_names_the_field_never_the_value() -> None:
    with pytest.raises(ValidationError) as caught:
        ClaudeResult.model_validate({"subtype": ["FAKE-secret-value"]})
    text = str(_misfit("ResultMessage", caught.value))
    assert "subtype" in text
    assert "ResultMessage" in text
    assert "FAKE-secret-value" not in text
