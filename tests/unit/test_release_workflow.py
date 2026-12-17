"""The release workflow publishes only from version tags, and without a stored token."""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "release.yml"


def test_release_workflow_shape() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    workflow = yaml.safe_load(text)

    # YAML 1.1 reads the key `on` as the boolean True.
    assert workflow[True] == {"push": {"tags": ["v*"]}}

    jobs = workflow["jobs"]
    assert workflow["permissions"] == {"contents": "read"}
    assert jobs["publish"]["permissions"] == {"id-token": "write"}
    assert jobs["publish"]["needs"] == "build"
    assert jobs["wheelhouse"]["permissions"] == {"contents": "write"}
    for name in jobs.keys() - {"publish", "wheelhouse"}:
        assert "permissions" not in jobs[name], name

    assert "secrets." not in text
    assert all("secrets" not in job for job in jobs.values())
