"""``[trackers.<t>]`` keys: the ``tickets`` queue, and a type that is not installed."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca import plugins
from torca.config.schema import TorcaConfig
from torca.trackers.tickets import tracker_name


def make(**trackers: dict[str, Any]) -> TorcaConfig:
    return TorcaConfig.model_validate({"trackers": trackers})


def test_the_default_tracker_is_tickets() -> None:
    assert tracker_name(make()) == "tickets"


@pytest.mark.parametrize(
    "table",
    [
        {"type": "tickets", "repos": ["example-org/app"]},
        {"type": "tickets", "ready_label": "agent"},
        {"type": "tickets", "token": "env:GH_TOKEN", "api_url": "x"},
    ],
)
def test_tickets_tracker_takes_no_key(table: dict[str, Any]) -> None:
    with pytest.raises(ValidationError, match="takes no"):
        make(other=table)


def test_builtin_tickets_tracker_refuses_github_keys() -> None:
    with pytest.raises(ValidationError, match="takes no repos"):
        make(tickets={"repos": ["example-org/app"]})


def test_an_unknown_type_lists_the_types() -> None:
    with pytest.raises(ValidationError, match=r"unknown tracker type 'nope'; available: .*tickets"):
        make(other={"type": "nope"})


def test_a_type_of_a_package_that_is_not_installed_names_the_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(plugins.TRACKERS, "github_issues", raising=False)
    with pytest.raises(ValidationError) as error:
        make(other={"type": "github_issues", "repos": ["example-org/app"], "token": "env:T"})
    assert 'tracker type "github_issues" is not installed' in str(error.value)
    assert "#subdirectory=plugins/torca-tracker-github-issues" in str(error.value)
