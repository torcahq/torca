"""``[projects.<p>.merger]``: off by default, never on a production branch."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.schema import TorcaConfig

REPO = "https://github.com/example-org/app.git"


def make(project: dict[str, Any]) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {
                "github": {"type": "github"},
                "gitea": {"type": "gitea", "api_url": "https://forge.example.com"},
                "store": {"type": "repos"},
            },
            "projects": {"app": {"repo": REPO, "publisher": "github", **project}},
        }
    )


def _errors(error: pytest.ExceptionInfo[ValidationError]) -> list[tuple[str, str]]:
    return [(".".join(map(str, e["loc"])), e["msg"]) for e in error.value.errors()]


def test_off_by_default_even_on_main() -> None:
    assert not make({}).projects["app"].merger.enabled


def test_on_an_integration_branch() -> None:
    cfg = make({"base_branch": "stage", "merger": {"enabled": True}})
    assert cfg.projects["app"].merger.enabled
    assert cfg.merger_publisher(cfg.projects["app"]) == "github"


@pytest.mark.parametrize("base", ["main", "master", "production", "release/2.1", "Main"])
def test_never_on_a_production_branch(base: str) -> None:
    with pytest.raises(ValidationError) as error:
        make({"base_branch": base, "merger": {"enabled": True}})
    [(loc, msg)] = _errors(error)
    assert loc == "projects.app.merger"
    assert "never merges into" in msg


def test_no_key_allows_it() -> None:
    with pytest.raises(ValidationError):
        make({"merger": {"enabled": True, "never_merge_into": []}})


def test_a_publisher_without_the_merger_methods_says_so() -> None:
    with pytest.raises(ValidationError) as error:
        make({"publisher": "gitea", "base_branch": "stage", "merger": {"enabled": True}})
    [(loc, msg)] = _errors(error)
    assert loc == "projects.app.merger"
    assert 'publisher "gitea"' in msg
    assert "merge_at" in msg


def test_a_repos_project_merges_through_promote_via() -> None:
    cfg = make(
        {
            "publisher": "store",
            "promote_via": "github",
            "base_branch": "stage",
            "merger": {"enabled": True},
        }
    )
    assert cfg.merger_publisher(cfg.projects["app"]) == "github"
