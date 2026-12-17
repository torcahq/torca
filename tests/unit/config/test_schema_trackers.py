"""``[trackers.<t>]`` keys: the ``tickets`` queue and the ``github_issues`` feeder."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.schema import TorcaConfig
from torca.trackers.tickets import tracker_name

GH = {"type": "github_issues", "repos": ["example-org/app"], "token": "env:GH_TOKEN"}


def make(**trackers: dict[str, Any]) -> TorcaConfig:
    return TorcaConfig.model_validate({"trackers": trackers})


def test_github_issues_tracker_keys() -> None:
    cfg = make(gh=GH)
    gh = cfg.trackers["gh"]
    assert gh.type == "github_issues"
    assert gh.repos == ["example-org/app"]
    assert gh.ready_label == "agent"
    assert gh.allowed_actors == []
    assert gh.api_url is None
    # The built-in tickets tracker is still there and still found by name.
    assert tracker_name(cfg) == "tickets"

    full = make(gh={**GH, "ready_label": "torca", "allowed_actors": ["release-bot"]})
    assert full.trackers["gh"].allowed_actors == ["release-bot"]


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ({"type": "github_issues", "token": "env:GH_TOKEN"}, "needs repos"),
        ({"type": "github_issues", "repos": ["example-org/app"]}, "needs token"),
        ({"type": "github_issues"}, "needs repos and token"),
        ({**GH, "repos": ["app"]}, "owner/name"),
        ({**GH, "repos": ["example-org/.."]}, "owner/name"),
        ({**GH, "token": "ghp_plain"}, "secret reference"),
        ({"type": "tickets", "repos": ["example-org/app"]}, "takes no repos"),
        ({"type": "tickets", "ready_label": "agent"}, "takes no ready_label"),
        ({"type": "tickets", "token": "env:GH_TOKEN", "api_url": "x"}, "takes no token, api_url"),
        ({**GH, "labels": ["x"]}, "Extra inputs"),
    ],
)
def test_tracker_key_errors(table: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError) as error:
        make(other=table)
    assert message in str(error.value)
    assert "ghp_plain" not in str(error.value)


def test_builtin_tickets_tracker_refuses_github_keys() -> None:
    with pytest.raises(ValidationError, match="takes no repos"):
        make(tickets={"repos": ["example-org/app"]})
