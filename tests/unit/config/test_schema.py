import re
from pathlib import Path

import pytest
from pydantic import TypeAdapter, ValidationError

from torca.config.schema import (
    Duration,
    HostConfig,
    RunnerConfig,
    SecretRef,
    TorcaConfig,
    parse_duration,
)
from torca.model import Outcome

NOTES = Path(__file__).parents[3] / "docs" / "agent-sdk-notes.md"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "env:TORCA_TOKEN",
        "env:_x1",
        "file:/etc/torca/token",
        "file:~/token",
        "file:a b",
        "keyring:torca/github",
    ],
)
def test_secret_ref_syntax(value):
    assert TypeAdapter(SecretRef).validate_python(value) == value


@pytest.mark.parametrize(
    "value",
    [
        "keyring:",
        "keyring:torca",
        "keyring:/gh",
        "keyring:torca/",
        "cmd:pass show token",
        "prefect:secret/token",
        "host:forge_github",
        "ghp_FAKE0000000000000000000000000000000000",
        "env:",
        "env:1BAD",
        "env:A B",
        "file:",
        "file:a\nb",
    ],
)
def test_secret_ref_syntax_rejected(value):
    with pytest.raises(ValidationError):
        TypeAdapter(SecretRef).validate_python(value)


@pytest.mark.parametrize(
    ("value", "seconds"),
    [(0, 0), (90, 90), ("45s", 45), ("30m", 1800), ("6h", 21600), ("2d", 172800)],
)
def test_duration_parse(value, seconds):
    assert parse_duration(value) == seconds
    assert TypeAdapter(Duration).validate_python(value) == seconds


@pytest.mark.parametrize("value", [-1, True, 1.5, "30", "m", "1h30m", "-5m", " 5m", "5w", None])
def test_duration_parse_rejected(value):
    with pytest.raises(ValueError, match="expected seconds"):
        parse_duration(value)


def test_enforce_budget_default():
    notes = NOTES.read_text(encoding="utf-8")
    answer = re.search(r"\*\*V12 \(e\) answer:\*\* (yes|no)", notes)
    assert answer is not None
    expected = True if answer[1] == "yes" else "auto"
    assert RunnerConfig(type="claude_agent").enforce_budget == expected


def test_permission_mode_default_follows_notes():
    notes = NOTES.read_text(encoding="utf-8")
    mode = re.search(r"\*\*Permission mode:\*\* `(\w+)`", notes)
    assert mode is not None
    assert RunnerConfig(type="claude_agent").permission_mode == mode[1]


@pytest.mark.parametrize("value", [True, False, "auto"])
def test_enforce_budget_values(value):
    assert RunnerConfig(type="x", enforce_budget=value).enforce_budget == value


@pytest.mark.parametrize(
    ("table", "match"),
    [
        ({"runners": {"x": {"type": "fake", "enforce_budget": "yes"}}}, "true, false"),
        ({"runners": {"x": {"type": "fake", "credentials": ""}}}, "host_login"),
        ({"runners": {"x": {}}}, "type"),
        ({"trackers": {"jira": {"type": "jira"}}}, "tickets"),
        ({"publishers": {"r": {"type": "no-such-forge"}}}, "github"),
        ({"notify": {"channels": {"c": {"type": "command"}}}}, "needs argv"),
        ({"notify": {"channels": {"c": {"type": "stdout", "argv": ["x"]}}}}, "only for"),
        ({"intake": {"lookahead": 0}}, "greater than 0"),
        ({"intake": {"lookahead": "2"}}, "integer"),
        ({"bridge": {"installation": "a:b"}}, "letters"),
        ({"kinds": {}}, "Extra inputs"),
        ({"runners": []}, "dictionary"),
    ],
)
def test_invalid_values(table, match):
    with pytest.raises(ValidationError, match=match):
        TorcaConfig.model_validate(table)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("repo", "https://user:FAKE@example.com/r.git"),
        ("repo", ""),
        ("context_repos", [{"url": "https://example.com/d.git", "dest": "../out"}]),
        ("context_repos", [{"url": "https://example.com/d.git", "dest": "/abs"}]),
        ("context_repos", [{"url": "https://example.com/d.git", "dest": ".git/x"}]),
        ("cleanup", {"delete_repo_on": ["sucess"]}),
        ("budget_usd", 0),
    ],
)
def test_invalid_project_values(key, value):
    project = {"repo": "https://example.com/r.git", "publisher": "github", key: value}
    with pytest.raises(ValidationError):
        TorcaConfig.model_validate({"projects": {"api": project}})


def test_delete_repo_on_uses_outcome_values():
    default = TorcaConfig.model_validate(
        {"projects": {"api": {"repo": "https://example.com/r.git", "publisher": "github"}}}
    )
    assert default.projects["api"].cleanup.delete_repo_on == [Outcome.SUCCESS, Outcome.NO_CHANGES]
    names = [o.value for o in Outcome]
    project = {
        "repo": "https://example.com/r.git",
        "publisher": "github",
        "cleanup": {"delete_repo_on": names},
    }
    config = TorcaConfig.model_validate({"projects": {"api": project}})
    assert config.projects["api"].cleanup.delete_repo_on == list(Outcome)


def test_ssh_repo_url_accepted():
    project = {"repo": "git@example.com:example-org/api.git", "publisher": "github"}
    config = TorcaConfig.model_validate({"projects": {"api": project}})
    assert config.projects["api"].repo == project["repo"]


def test_builtin_table_keeps_its_type_when_partly_overridden():
    config = TorcaConfig.model_validate(
        {"runners": {"claude": {"repo_settings": "allow"}, "fake": {"type": "fake"}}}
    )
    assert config.runners["claude"].type == "claude_agent"
    assert config.runners["claude"].repo_settings == "allow"
    assert set(config.runners) == {"claude", "fake"}


@pytest.mark.parametrize("routes", ["auto", ["default", "large"], []])
def test_host_routes(routes):
    assert HostConfig(routes=routes).routes == routes


def test_host_routes_rejected():
    with pytest.raises(ValidationError, match="list of route names"):
        HostConfig.model_validate({"routes": "all"})
