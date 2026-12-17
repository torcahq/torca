"""Checks on the GitHub Actions workflows that no pull request run exercises."""

import re
from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[2] / ".github" / "workflows"


def test_drift_workflow_shape() -> None:
    text = (WORKFLOWS / "prefect-drift.yml").read_text(encoding="utf-8")
    workflow = yaml.safe_load(text)

    # YAML 1.1 reads the key `on` as the boolean True.
    triggers = workflow[True]
    assert set(triggers) == {"schedule", "workflow_dispatch"}
    [schedule] = triggers["schedule"]
    minute, hour, day, month, weekday = schedule["cron"].split()
    assert minute.isdigit()
    assert hour.isdigit()
    assert (day, month) == ("*", "*")
    assert weekday.isdigit()  # weekly

    assert workflow["permissions"] == {"issues": "write", "contents": "read"}
    assert all("permissions" not in job for job in workflow["jobs"].values())

    # Every use of the `secrets` context, in any spelling, must name GITHUB_TOKEN.
    expressions = " ".join(re.findall(r"\$\{\{(.*?)\}\}", text))
    assert set(re.findall(r"\bsecrets\b(?:\.(\w+))?", expressions)) <= {"GITHUB_TOKEN"}
    assert all("secrets" not in job for job in workflow["jobs"].values())
