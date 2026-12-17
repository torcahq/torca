"""The ``live`` workflow holds an agent login on its machine: it must only start by hand."""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "live.yml"


def test_live_workflow_manual_only() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    workflow = yaml.safe_load(text)
    # YAML 1.1 reads the key `on` as the boolean true.
    triggers = workflow[True]
    assert list(triggers) == ["workflow_dispatch"]
    assert triggers["workflow_dispatch"]["inputs"]["runner"]["default"] == "claude"
    assert "secrets." not in text
    assert workflow["jobs"]
    for job in workflow["jobs"].values():
        assert "torca-live" in job["runs-on"]
        assert job["environment"] == "live"
