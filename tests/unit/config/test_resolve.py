from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.resolve import (
    DEFAULT_TEMPLATE,
    ResolveError,
    effective_priority,
    project_for,
    render_prompt,
    resolve_git,
    resolve_job,
)
from torca.config.schema import PromptConfig, TorcaConfig
from torca.contracts.jobspec import JobItem, RepoRef
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_cfg(**extra: Any) -> TorcaConfig:
    data: dict[str, Any] = {
        "defaults": {"model": "d-model", "timeout_s": 100, "max_turns": 10},
        "projects": {
            "api": {
                "repo": "https://example.com/example-org/api.git",
                "publisher": "github",
                "base_branch": "develop",
                "after_job": ["cleanup.sh"],
                "mirror_path": "/mirrors/api",
                "context_repos": [
                    {"url": "https://example.com/example-org/ctx.git", "dest": "ctx"}
                ],
                "verify": {"commands": ["make test"], "on_fail": "fail"},
                "open_pr": True,
                "draft": True,
            },
            "web": {"repo": "https://example.com/example-org/web.git", "publisher": "github"},
        },
        "runners": {
            "claude": {"type": "claude_agent"},
            "other": {"type": "fake"},
        },
        "routes": {"default": {}, "big": {"requires": ["gpu"]}},
        "publishers": {"github": {"type": "github"}},
    }
    for key, value in extra.items():
        section, _, name = key.partition("__")
        target = data.setdefault(section, {})
        if name:
            target[name] = {**target.get(name, {}), **value}
        else:
            target.update(value)
    return TorcaConfig.model_validate(data)


def make_item(**kw: Any) -> WorkItem:
    base: dict[str, Any] = {
        "ref": ItemRef(tracker="tickets", id="42"),
        "repo": "example-org/api",
        "project": "api",
        "title": "Fix the thing",
        "body": "Do it.",
        "created_at": NOW,
        "updated_at": NOW,
    }
    return WorkItem.model_validate({**base, **kw})


def spec(item: WorkItem | None = None, cfg: TorcaConfig | None = None, project: str = "api"):
    return resolve_job(item or make_item(), project, cfg or make_cfg(), 1, "inst")


# ------------------------------------------------------------------------------ precedence

KEYS = [
    # key, defaults, project, ticket, getter
    ("model", "d-model", "p-model", "t-model", lambda s: s.runner.model),
    ("timeout_s", 100, 200, 300, lambda s: s.runner.limits.timeout_s),
    ("max_turns", 10, 20, 30, lambda s: s.runner.limits.max_turns),
    ("route", "default", "big", "default", lambda s: s.route),
    ("runner", "claude", "other", "claude", lambda s: s.runner.name),
]


@pytest.mark.parametrize(("key", "dflt", "proj", "ticket", "get"), KEYS)
@pytest.mark.parametrize("layers", ["defaults", "project", "ticket"])
def test_precedence_layers(key, dflt, proj, ticket, get, layers):
    cfg = make_cfg()
    item_over: dict[str, Any] = {}
    if layers in ("project", "ticket"):
        cfg.projects["api"] = cfg.projects["api"].model_copy(update={key: proj})
    if layers == "ticket":
        item_over = {key: ticket}
    result = spec(make_item(overrides=item_over), cfg)
    expected = {"defaults": dflt, "project": proj, "ticket": ticket}[layers]
    assert get(result) == expected


def test_project_fills_the_rest():
    result = spec()
    assert result.repo.base_branch == "develop"
    assert result.after_job == ["cleanup.sh"]
    assert result.mirror_path == "/mirrors/api"
    assert [(c.url, c.dest) for c in result.context_repos] == [
        ("https://example.com/example-org/ctx.git", "ctx")
    ]
    assert result.verify.commands == ["make test"]
    assert result.verify.on_fail == "fail"
    assert result.publish.publisher == "github"
    assert result.publish.draft is True
    assert [o.value for o in result.cleanup.delete_repo_on] == ["success", "no_changes"]
    assert result.branch == "torca/42-fix-the-thing/r1"
    assert result.job_key == "torca:inst:tickets:42:r1"
    assert result.repo.slug == "example-org/api"


# ---------------------------------------------------------------------------- commit identity


def test_git_identity_default_without_config():
    git = spec().git
    assert (git.name, git.email) == ("torca", "torca@localhost")
    assert git.allowed_emails == ["torca@localhost"]


def test_git_identity_defaults_then_project_key_by_key():
    cfg = make_cfg(
        defaults={"git": {"name": "example-bot", "email": "bot@example.org"}},
        projects__api={"git": {"email": "api-bot@example.org"}},
    )
    api = resolve_git("api", cfg)
    assert (api.name, api.email) == ("example-bot", "api-bot@example.org")
    # allowed_emails defaults to exactly the resolved email.
    assert api.allowed_emails == ["api-bot@example.org"]
    web = spec(make_item(project="web", repo="example-org/web"), cfg, "web").git
    assert (web.name, web.email, web.allowed_emails) == (
        "example-bot",
        "bot@example.org",
        ["bot@example.org"],
    )


def test_git_allowed_emails_project_beats_defaults():
    globs = ["*@users.noreply.github.com"]
    cfg = make_cfg(
        defaults={"git": {"email": "bot@example.org", "allowed_emails": ["*@example.org"]}},
        projects__api={"git": {"allowed_emails": globs}},
    )
    assert resolve_git("api", cfg).allowed_emails == globs
    assert resolve_git("web", cfg).allowed_emails == ["*@example.org"]


def test_git_unknown_key_is_an_error():
    with pytest.raises(ValueError, match="mail"):
        make_cfg(defaults={"git": {"mail": "bot@example.org"}})


def test_requires_from_route():
    assert spec(make_item(overrides={"route": "big"})).requires == ["gpu"]


def test_unknown_runner_or_route_is_an_error():
    with pytest.raises(ResolveError, match="runner"):
        spec(make_item(overrides={"runner": "nope"}))
    with pytest.raises(ResolveError, match="route"):
        spec(make_item(overrides={"route": "nope"}))
    with pytest.raises(ResolveError, match="project"):
        spec(project="nope")


# ----------------------------------------------------------------------------------- prompt


def render(body: str, template: str | None = None, **kw: Any) -> str:
    item = JobItem(tracker="tickets", id="42", title="T", body=body)
    repo = RepoRef(url="https://example.com/o/r.git", base_branch="main", slug="o/r")
    return render_prompt(template, item, repo, "torca/42/r1", **kw)


def test_prompt_braces_in_body_literal():
    body = "use {item.id} and {0} and {branch} and {{x}}"
    out = render(body)
    assert body in out
    assert "ticket 42: T" in out
    assert "o/r, branch torca/42/r1" in out


def test_prompt_braces_in_body_literal_through_resolve():
    result = spec(make_item(body="keep {item.id} {0}"))
    assert "keep {item.id} {0}" in result.prompt


def test_custom_template_fields_and_other_braces():
    out = render("B", '{item.tracker}/{item.id} {repo.base_branch} {branch} {"a": 1} {item.url}')
    assert out == 'tickets/42 main torca/42/r1 {"a": 1} '


@pytest.mark.parametrize("bad", ["{item.nope}", "{repo.nope}", "{title}", "{0}x{name}"])
def test_unknown_placeholder_is_an_error(bad):
    if bad == "{0}x{name}":
        bad = "{name}"
    with pytest.raises(ResolveError):
        render("b", bad)


def test_default_template_asks_for_flags():
    assert DEFAULT_TEMPLATE.rstrip().endswith(
        "Finish with lines that start with `DECIDE:` or `GAP:` for anything a person must judge; "
        "write none if there is nothing."
    )
    assert "`DECIDE:`" in spec().prompt
    assert spec().prompt.rstrip().endswith("write none if there is nothing.")


def test_append_and_truncation():
    out = render("x" * 50, "{item.body}", max_body_bytes=10, append="Extra rule.")
    assert out.startswith("x" * 10 + "\n\n[body truncated]")
    assert "x" * 11 not in out
    assert out.rstrip().endswith("Extra rule.")


def test_truncation_does_not_split_a_character():
    out = render("é" * 10, "{item.body}", max_body_bytes=5)
    assert out.startswith("éé\n")


def test_resolve_uses_prompt_config_and_intake_limit():
    cfg = make_cfg(intake={"max_body_bytes": 8})
    cfg.projects["api"] = cfg.projects["api"].model_copy(
        update={"prompt": PromptConfig(template="[{item.body}]", append="More.")}
    )
    result = spec(make_item(body="0123456789"), cfg)
    assert result.prompt.startswith("[01234567\n\n[body truncated]]")
    assert result.prompt.rstrip().endswith("More.")
    assert result.item.body.startswith("01234567")


# --------------------------------------------------------------------- start_ref, push_to


def test_start_ref_push_to_from_ticket():
    result = spec(make_item(start_ref="feature/x", push_to="feature/x"))
    assert result.repo.start_ref == "feature/x"
    assert result.publish.push_to == "feature/x"
    assert result.publish.open_pr is False
    plain = spec()
    assert plain.repo.start_ref is None
    assert plain.publish.push_to is None
    assert plain.publish.open_pr is True


def test_resolve_passes_workflow_push():
    assert spec().publish.workflow_push is False
    cfg = make_cfg()
    cfg.projects["api"] = cfg.projects["api"].model_copy(update={"workflow_push": True})
    assert spec(make_item(), cfg).publish.workflow_push is True


# ----------------------------------------------------------------------------------- budget


@pytest.mark.parametrize(
    ("enforce", "credentials", "expected"),
    [
        (True, "host_login", 3.0),
        (True, "env:FAKE_KEY", 3.0),
        (False, "host_login", None),
        (False, "env:FAKE_KEY", None),
        ("auto", "host_login", None),
        ("auto", "env:FAKE_KEY", 3.0),
        ("auto", "file:/run/FAKE_KEY", 3.0),
    ],
)
@pytest.mark.parametrize("source", ["project", "ticket"])
def test_budget_only_when_enforced(enforce, credentials, expected, source):
    cfg = make_cfg(
        runners__claude={
            "type": "claude_agent",
            "enforce_budget": enforce,
            "credentials": credentials,
        }
    )
    if source == "project":
        cfg.projects["api"] = cfg.projects["api"].model_copy(update={"budget_usd": 3.0})
        item = make_item()
    else:
        item = make_item(overrides={"budget_usd": 3.0})
    assert spec(item, cfg).runner.limits.budget_usd == expected


def test_ticket_budget_beats_project_and_none_stays_none():
    cfg = make_cfg()
    cfg.projects["api"] = cfg.projects["api"].model_copy(update={"budget_usd": 3.0})
    assert spec(make_item(overrides={"budget_usd": 1.5}), cfg).runner.limits.budget_usd == 1.5
    assert spec().runner.limits.budget_usd is None
    assert spec(make_item(overrides={"budget_usd": 0}), cfg).runner.limits.budget_usd is None


# ------------------------------------------------------------------------------ project_for


@pytest.mark.parametrize(
    ("repo", "project", "expected"),
    [
        ("example-org/api", "x", "api"),
        ("Example-Org/API", "x", "api"),
        ("https://example.com/example-org/web.git", "x", "web"),
        ("git@example.com:example-org/web.git", "x", "web"),
        ("example-org/other", "api", None),
        (None, "web", "web"),
        (None, "ghost", None),
        ("", "ghost", None),
    ],
)
def test_project_for(repo, project, expected):
    assert project_for(make_item(repo=repo, project=project), make_cfg()) == expected


def test_unmatched_item_returns_none():
    assert project_for(make_item(repo="example-org/none", project="api"), make_cfg()) is None


def test_resolution_deterministic():
    item = make_item(overrides={"model": "m"}, start_ref="r")
    first, second = spec(item), spec(item)
    assert first == second
    assert first.model_dump_json() == second.model_dump_json()
    # The same ticket in another run changes the run-dependent parts only.
    third = resolve_job(item, "api", make_cfg(), 2, "inst")
    assert third.branch.endswith("/r2")
    assert third.model_copy(update={"branch": "", "job_key": "", "run": 1, "prompt": ""}) == (
        first.model_copy(update={"branch": "", "job_key": "", "prompt": ""})
    )


@pytest.mark.parametrize(("given", "expected"), [(50, 50), (0, 0), (100, 100)])
def test_effective_priority(given, expected):
    assert effective_priority(make_item(priority=given)) == expected


def test_runner_options_carry_repo_settings_and_permission_mode():
    options = spec().runner.options
    assert options["permission_mode"] == "bypassPermissions"
    assert options["repo_settings"] == "ignore"  # project unset: the runner's value
    cfg = make_cfg(
        projects__api={"repo_settings": "instructions_only"},
        runners__claude={"permission_mode": "acceptEdits", "options": {"max_thinking": 1}},
    )
    options = spec(cfg=cfg).runner.options
    assert options == {
        "permission_mode": "acceptEdits",
        "repo_settings": "instructions_only",
        "max_thinking": 1,
    }


# ------------------------------------------------------------------------- neutral defaults


@pytest.mark.unknown_base
def test_an_unknown_default_branch_is_a_refusal_not_main():
    with pytest.raises(ResolveError, match="torca repo set web --base"):
        spec(project="web")
    # A ticket that names its base does not need the remote's answer.
    assert spec(make_item(base="release/2"), project="web").repo.base_branch == "release/2"


def test_no_pull_request_label_and_the_protected_branches_travel_in_the_spec():
    plain = spec(project="web")
    assert plain.publish.pr_labels == []
    assert plain.publish.protected_branches == []
    cfg = make_cfg(
        defaults={"protected_branches": ["stage"]},
        projects__web={"protected_branches": ["release/*", "stage"], "pr_labels": ["bot"]},
    )
    result = spec(project="web", cfg=cfg)
    assert result.publish.protected_branches == ["stage", "release/*"]
    assert result.publish.pr_labels == ["bot"]


@pytest.mark.parametrize("name", ["release/[0-9", "refs/tags/v1", "a b", "refs/heads/"])
def test_a_protected_branch_that_would_protect_nothing_is_refused(name):
    with pytest.raises(ValidationError):
        make_cfg(defaults={"protected_branches": [name]})


# ------------------------------------------------------------------- report and review tickets


def test_change_ticket_jobspec_is_unchanged():
    import json
    from pathlib import Path

    snap = Path(__file__).parent / "snapshots" / "change_jobspec.json"
    assert json.loads(spec().model_dump_json()) == json.loads(snap.read_text())


@pytest.mark.parametrize("delivers", ["report", "review"])
def test_report_and_review_publish_nothing(delivers):
    cfg = make_cfg()
    changed = spec(make_item(delivers=delivers, push_to="feature/x"), cfg)
    assert (changed.publish.type, changed.publish.clone_type) == ("none", "github")
    assert changed.publish.open_pr is False
    assert changed.publish.push_to is None
    assert changed.verify.commands == []
    assert (changed.verify.timeout_s, changed.verify.on_fail) == (1800, "fail")
    assert changed.after_job == ["cleanup.sh"]
    assert ("VERDICT: PASS" in changed.prompt) is (delivers == "review")
    assert "git log -p" not in changed.prompt
    assert "ticket 42: Fix the thing" in changed.prompt
    assert "DECIDE:" in changed.prompt


def test_report_prompt_names_start_ref_and_from_ref_as_plain_text():
    item = make_item(delivers="report", start_ref="abc123", from_ref="v1.{item.id}")
    prompt = spec(item).prompt
    assert "HEAD is abc123" in prompt
    assert "`git log -p v1.{item.id}..HEAD`" in prompt
    assert "asks for a report, not a change" in prompt
    assert "HEAD is the tip of develop" in spec(make_item(delivers="review")).prompt


def test_custom_template_is_ignored_for_a_report_but_append_stays():
    cfg = make_cfg(projects__api={"prompt": {"template": "CUSTOM {item.id}", "append": "EXTRA"}})
    prompt = spec(make_item(delivers="report"), cfg).prompt
    assert "CUSTOM" not in prompt
    assert prompt.rstrip().endswith("EXTRA")
    assert "CUSTOM" in spec(make_item(), cfg).prompt
