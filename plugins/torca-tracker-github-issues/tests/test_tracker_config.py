"""``[trackers.<t>]`` keys of the ``github_issues`` feeder, checked by this package's ``Config``."""

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from torca_tracker_github_issues.feeder import github_trackers

from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.trackers.tickets import tracker_name

GH = {"type": "github_issues", "repos": ["example-org/app"], "token": "env:GH_TOKEN"}


def make(**trackers: dict[str, Any]) -> TorcaConfig:
    return TorcaConfig.model_validate({"trackers": trackers})


def test_github_issues_tracker_keys() -> None:
    cfg = make(gh=GH)
    assert cfg.trackers["gh"].type == "github_issues"
    gh = github_trackers(cfg)["gh"]
    assert gh.repos == ["example-org/app"]
    assert gh.ready_label == "agent"
    assert gh.allowed_actors == []
    assert gh.api_url is None
    # The built-in tickets tracker is still there and still found by name.
    assert tracker_name(cfg) == "tickets"

    full = make(gh={**GH, "ready_label": "torca", "allowed_actors": ["release-bot"]})
    assert github_trackers(full)["gh"].allowed_actors == ["release-bot"]


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ({"type": "github_issues", "token": "env:GH_TOKEN"}, "needs repos"),
        ({"type": "github_issues", "repos": ["example-org/app"]}, "needs token"),
        ({"type": "github_issues"}, "needs repos and token"),
        ({**GH, "repos": ["app"]}, "owner/name"),
        ({**GH, "repos": ["example-org/.."]}, "owner/name"),
        ({**GH, "token": "ghp_plain"}, "secret reference"),
        ({**GH, "labels": ["x"]}, "Extra inputs"),
    ],
)
def test_tracker_key_errors(table: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError) as error:
        make(other=table)
    assert message in str(error.value)
    assert "ghp_plain" not in str(error.value)


def test_a_file_with_the_tracker_settings_still_loads(tmp_path: Path) -> None:
    """The settings did not change, so a Bridge and its workers upgraded in turn still start."""
    path = tmp_path / "torca.toml"
    path.write_text(
        """
[projects.api]
repo = "https://example.com/example-org/api.git"
publisher = "github"

[publishers.github]
type = "github"

[trackers.issues]
type = "github_issues"
repos = ["example-org/api"]
ready_label = "agent"
allowed_actors = ["release-bot"]
auth = "app"
app_id = 7
private_key = "file:/etc/torca/app.pem"
""",
        encoding="utf-8",
    )
    config = load_config(path)
    assert github_trackers(config)["issues"].app_id == 7
