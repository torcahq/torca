"""The merger keys: ``[merger]`` and ``[projects.<p>.merger]`` (MERGER-STORE)."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.schema import TorcaConfig

REPO = "https://github.com/example-org/app.git"


def make(project: dict[str, Any], **top: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {
                "github": {"type": "github"},
                "gitea": {"type": "gitea", "api_url": "https://forge.example.com"},
                "store": {"type": "repos"},
                "app": {"type": "github", "auth": "app", "app_id": 7, "private_key": "file:/k"},
            },
            "projects": {"app": {"repo": REPO, "publisher": "github", **project}},
            **top,
        }
    )


def errors(project: dict[str, Any], **top: Any) -> list[tuple[str, str]]:
    with pytest.raises(ValidationError) as error:
        make(project, **top)
    return [(".".join(map(str, e["loc"])), e["msg"]) for e in error.value.errors()]


ON = {"base_branch": "develop", "merger": {"enabled": True}}


def test_off_by_default_and_nothing_to_check() -> None:
    cfg = make({})
    assert cfg.merger_projects() == []
    settings = cfg.merger_of("app")
    assert (settings.policy, settings.batch_size, settings.test_delay, settings.method) == (
        "merge_first",
        12,
        120,
        "merge",
    )
    assert settings.require == ["proof", "ticket"]
    assert settings.never_merge_into == ["main", "master", "production", "release/*"]


def test_project_keys_override_the_defaults() -> None:
    cfg = make(
        {"base_branch": "develop", "merger": {"enabled": True, "batch_size": 3}},
        merger={"interval": "30m", "batch_size": 12, "method": "squash"},
    )
    assert cfg.merger_projects() == ["app"]
    settings = cfg.merger_of("app")
    assert (settings.batch_size, settings.interval, settings.method) == (3, 1800, "squash")
    # [merger] enabled turns it on for every project that does not say otherwise.
    cfg = make({"base_branch": "develop"}, merger={"enabled": True})
    assert cfg.merger_projects() == ["app"]
    cfg = make({"merger": {"enabled": False}}, merger={"enabled": True})
    assert cfg.merger_projects() == []


@pytest.mark.parametrize("base", ["main", "master", "production", "release/2.0", "Main"])
def test_never_merges_into_a_protected_base(base: str) -> None:
    ((loc, msg),) = errors({**ON, "base_branch": base})
    assert loc == "projects.app.base_branch"
    assert f'never merges into "{base}"' in msg
    assert "set base_branch to an integration branch" in msg


def test_never_merge_into_adds_branches_but_keeps_the_builtin_ones() -> None:
    ((loc, msg),) = errors(
        {**ON},
        merger={"never_merge_into": ["main", "master", "production", "release/*", "develop"]},
    )
    assert loc == "projects.app.base_branch"
    assert '"develop"' in msg
    ((loc, msg),) = errors({}, merger={"never_merge_into": ["develop", "main"]})
    assert loc == "merger"
    assert "never_merge_into must keep" in msg
    assert '"master"' in msg
    assert "do not take these out" in msg


def test_not_together_with_the_gate() -> None:
    project = {**ON, "publisher": "store", "promote_via": "github", "gate": {"enabled": True}}
    ((loc, msg),) = errors(project)
    assert loc == "projects.app.gate.enabled"
    assert "turn one off" in msg
    # The gate alone, or the merger off, is fine.
    make({**project, "merger": {"enabled": False}})


@pytest.mark.parametrize(
    ("key", "value", "advice"),
    [
        ("policy", "test_first", 'use "merge_first"'),
        ("on_red", "revert", 'use "fix"'),
        ("method", "rebase", 'use "merge" or "squash"'),
    ],
)
@pytest.mark.parametrize("where", ["project", "defaults"])
def test_refused_values_name_the_key(key: str, value: str, advice: str, where: str) -> None:
    if where == "project":
        ((loc, msg),) = errors({"merger": {key: value}})
        assert loc == f"projects.app.merger.{key}"
    else:
        ((loc, msg),) = errors({}, merger={key: value})
        assert loc == f"merger.{key}"
    assert f'{key} = "{value}"' in msg
    assert advice in msg


@pytest.mark.parametrize("key", ["promote_to", "may_promote"])
def test_promote_keys_are_not_available_yet(key: str) -> None:
    value: object = "production" if key == "promote_to" else ["cli:octo"]
    for project, top in (({"merger": {key: value}}, {}), ({}, {"merger": {key: value}})):
        ((_, msg),) = errors(project, **top)
        assert f"{key} is not available yet" in msg
        assert "take it out" in msg


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("batch_size", 0),
        ("batch_size", 101),
        ("retest_red", 3),
        ("max_fix_attempts", 6),
        ("require", ["proof", "luck"]),
        ("while_red", "maybe"),
        ("on_draft", "close"),
        ("interval", "soon"),
    ],
)
def test_out_of_range_values(key: str, value: object) -> None:
    ((loc, _),) = errors({"merger": {key: value}})
    assert loc.startswith(f"projects.app.merger.{key}")


@pytest.mark.parametrize("name", ["develop", "Develop", " develop", "refs/heads/develop"])
def test_retarget_from_the_base_itself(name: str) -> None:
    ((loc, msg),) = errors({**ON, "merger": {"enabled": True, "retarget_from": [name]}})
    assert loc == "projects.app.merger.retarget_from"
    assert "take it out of retarget_from" in msg


def test_a_project_cannot_set_the_protected_branches() -> None:
    ((loc, _),) = errors({**ON, "merger": {"enabled": True, "never_merge_into": []}})
    assert loc == "projects.app.merger.never_merge_into"


@pytest.mark.parametrize("inherited", [False, True])
def test_a_publisher_without_the_merger_methods_says_so(inherited: bool) -> None:
    project: dict[str, Any] = {"publisher": "gitea", "base_branch": "stage"}
    if inherited:
        ((loc, msg),) = errors(project, merger={"enabled": True})
    else:
        ((loc, msg),) = errors({**project, "merger": {"enabled": True}})
    assert loc == "projects.app.merger"
    assert 'publisher "gitea"' in msg
    assert "merge_at" in msg


def test_a_repos_project_merges_through_promote_via() -> None:
    cfg = make({**ON, "publisher": "store", "promote_via": "github"})
    assert cfg.merger_publisher(cfg.projects["app"]) == "github"
    cfg = make(ON)
    assert cfg.merger_publisher(cfg.projects["app"]) == "github"


def test_a_merger_nobody_set_is_not_shown() -> None:
    shown = make({}).model_dump(mode="json", exclude_none=True)
    assert "merger" not in shown
    assert "merger" not in shown["projects"]["app"]


def test_a_project_merger_publisher_comes_first() -> None:
    cfg = make({**ON, "merger": {"enabled": True, "publisher": "app"}})
    project = cfg.projects["app"]
    assert cfg.merger_publisher(project) == "app"
    assert project.publisher == "github"  # what its jobs publish through
    cfg = make(
        {**ON, "publisher": "store", "promote_via": "github", "merger": {"publisher": "app"}}
    )
    project = cfg.projects["app"]
    assert cfg.merger_publisher(project) == "app"
    assert (project.publisher, project.promote_via) == ("store", "github")
    # The key is no merger setting: merger_of has nothing of it.
    assert not hasattr(cfg.merger_of("app"), "publisher")


def test_test_runs_clone_with_the_projects_forge_publisher() -> None:
    merger = {"enabled": True, "publisher": "app"}
    for project, expected in (
        ({"publisher": "github"}, "github"),  # what its workers read with already
        ({"publisher": "store", "promote_via": "github"}, "github"),
        ({"publisher": "store"}, "app"),  # torca repos is no forge: only the merger's is left
    ):
        cfg = make({**ON, **project, "merger": merger})
        assert cfg.merger_test_publisher(cfg.projects["app"]) == expected
        assert cfg.merger_publisher(cfg.projects["app"]) == "app"


def test_a_merger_publisher_on_another_github() -> None:
    other = {"type": "github", "api_url": "https://github.example.com/api/v3"}
    same = {"type": "github", "api_url": "https://api.github.com/"}
    base = {"github": {"type": "github"}}
    project = {**ON, "merger": {"enabled": True, "publisher": "second"}}
    make(project, publishers={**base, "second": same})
    ((loc, msg),) = errors(project, publishers={**base, "second": other})
    assert loc == "projects.app.merger.publisher"
    assert "another GitHub (https://github.example.com/api/v3)" in msg


@pytest.mark.parametrize("enabled", [True, False])
def test_an_unknown_merger_publisher(enabled: bool) -> None:
    ((loc, msg),) = errors({**ON, "merger": {"enabled": enabled, "publisher": "nope"}})
    assert loc == "projects.app.merger.publisher"
    assert 'unknown publisher "nope"' in msg
    assert "[publishers.nope]" in msg


def test_a_merger_publisher_that_cannot_merge() -> None:
    ((loc, msg),) = errors({**ON, "merger": {"enabled": True, "publisher": "gitea"}})
    assert loc == "projects.app.merger.publisher"
    assert 'publisher "gitea"' in msg
    assert "merge_at" in msg
    # The publisher really used is checked, not the project's own (a gitea that cannot merge).
    make({**ON, "publisher": "gitea", "merger": {"enabled": True, "publisher": "app"}})
    ((loc, msg),) = errors({**ON, "publisher": "gitea", "merger": {"enabled": True}})
    assert loc == "projects.app.merger"
    assert 'publisher "gitea"' in msg


def test_the_merger_publisher_is_not_a_default() -> None:
    ((loc, msg),) = errors({}, merger={"publisher": "app"})
    assert loc == "merger"
    assert "[projects.<p>.merger] only" in msg
