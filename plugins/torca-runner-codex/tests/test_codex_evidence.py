"""The result file of the ``codex_cli`` runner is a model shared by writer and reader (ticket 3620).

Evidence that does not fit the model is no evidence: the no-result row, never an exception.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from torca_runner_codex.runner import CodexCliRunner

from torca.model import Outcome
from torca.plugins import RunnerResult
from torca.runners.stream import StreamEnd, read_evidence

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "runner_output" / "evidence"
END = StreamEnd(
    timed_out=False, timeout_s=600, cancelled=False, exit_code=0, signal=None, stderr_tail=""
)
ENV = {"HOME": "/nonexistent", "PATH": "/usr/bin"}
PRESENT = sorted(p.name for p in FIXTURES.glob("*_*.json"))
PATHS = [("usage",), ("usage", "input_tokens"), ("rate_limits",), ("thread_id",)]
ODD = ["odd", 1.5, [], {"x": "y"}]


def _map(path: Path) -> RunnerResult:
    runner = CodexCliRunner(environ=ENV)
    return runner.map_events(read_evidence(path, runner.evidence_model), END)


@pytest.mark.parametrize("name", PRESENT)
def test_a_file_maps_to_the_expected_result(name: str) -> None:
    expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
    got = _map(FIXTURES / name).model_dump(mode="json", exclude={"raw", "cause", "cause_paths"})
    assert got == expected[name.removesuffix(".json")]


@pytest.mark.parametrize("name", PRESENT)
def test_raw_is_the_evidence_as_written(name: str) -> None:
    written = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    assert _map(FIXTURES / name).raw == written


@pytest.mark.parametrize(
    "result", [[{"session_id": "s"}], "done", None], ids=["list", "str", "null"]
)
def test_a_usage_that_is_not_an_object_is_no_result(tmp_path: Path, result: object) -> None:
    source = next(n for n in PRESENT if "success" in n)
    evidence = json.loads((FIXTURES / source).read_text(encoding="utf-8"))
    # Codex has no ``result``: its turn's ``usage`` and the rollout's ``rate_limits`` are objects.
    evidence["usage"] = evidence["rate_limits"] = result
    evidence["completed"] = False  # no terminal event: the no-result row
    path = tmp_path / "result.json"
    path.write_text(json.dumps(evidence), encoding="utf-8")
    res = _map(path)
    assert (res.outcome, res.error_kind) == (Outcome.INFRA_FAILURE, "no_result"), res.detail


@pytest.mark.parametrize("text", ["[]", '"done"', "null", "{broken", "\xff"])
def test_a_file_that_is_not_an_object_is_no_evidence(tmp_path: Path, text: str) -> None:
    path = tmp_path / "result.json"
    path.write_bytes(text.encode("latin-1"))
    runner = CodexCliRunner(environ=ENV)
    assert read_evidence(path, runner.evidence_model) is None
    res = runner.map_events(None, END)
    assert (res.outcome, res.error_kind) == (Outcome.INFRA_FAILURE, "no_result")


@pytest.mark.parametrize("bad", ODD, ids=["str", "float", "list", "dict"])
def test_an_odd_side_field_never_costs_the_result(tmp_path: Path, bad: object) -> None:
    """A CLI that changes a number of its usage report must not fail finished work."""
    source = next(n for n in PRESENT if "success" in n)
    for keys in PATHS:
        evidence = json.loads((FIXTURES / source).read_text(encoding="utf-8"))
        at = evidence
        for key in keys[:-1]:
            at = at[key]
        at[keys[-1]] = bad
        path = tmp_path / "result.json"
        path.write_text(json.dumps(evidence), encoding="utf-8")
        res = _map(path)
        assert res.outcome is Outcome.SUCCESS, (keys, res.detail)
