"""``resolve_job`` and ``resolved_choice``: the ticket, else the project, else ``[defaults]``."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from torca.config.load import load_config, removed_settings
from torca.config.resolve import resolve_job, resolved_choice
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_cfg(
    *, defaults: dict[str, Any] | None = None, project: dict[str, Any] | None = None
) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "defaults": {
                "model": "d-model",
                "timeout_s": 100,
                "max_turns": 10,
                "runner": "claude",
                "route": "default",
                **(defaults or {}),
            },
            "projects": {
                "app": {
                    "repo": "https://example.com/example-org/app.git",
                    "publisher": "github",
                    **(project or {}),
                }
            },
            "runners": {
                "claude": {"type": "claude_agent", "enforce_budget": True},
                "other": {"type": "fake", "enforce_budget": True},
            },
            "publishers": {"github": {"type": "github"}},
            "routes": {"default": {}, "gpu": {}},
        }
    )


def make_item(**overrides: Any) -> WorkItem:
    return WorkItem.model_validate(
        {
            "ref": ItemRef(tracker="tickets", id="42"),
            "project": "app",
            "title": "Fix the thing",
            "created_at": NOW,
            "updated_at": NOW,
            "overrides": overrides,
        }
    )


def value_of(cfg: TorcaConfig, key: str, **overrides: Any) -> object:
    spec = resolve_job(make_item(**overrides), "app", cfg, 1, "inst")
    return {
        "model": spec.runner.model,
        "runner": spec.runner.name,
        "timeout_s": spec.runner.limits.timeout_s,
        "max_turns": spec.runner.limits.max_turns,
        "budget_usd": spec.runner.limits.budget_usd,
        "route": spec.route,
    }[key]


# key: (value in [defaults] or None, value in the project, value in the ticket)
LAYERS = {
    "model": ("d-model", "p-model", "t-model"),
    "runner": ("claude", "other", "claude"),
    "timeout_s": (100, 200, 300),
    "max_turns": (10, 20, 30),
    "budget_usd": (1.0, 2.0, 3.0),
    "route": ("default", "gpu", "default"),
}


@pytest.mark.parametrize("key", LAYERS)
def test_three_layers(key: str) -> None:
    base, own, top = LAYERS[key]
    defaults = {} if base is None else {key: base}
    assert value_of(make_cfg(defaults=defaults), key) == base
    assert value_of(make_cfg(defaults=defaults, project={key: own}), key) == own
    assert value_of(make_cfg(defaults=defaults, project={key: own}), key, **{key: top}) == top
    # A ticket that sets nothing leaves the project's value; a project that sets nothing, the
    # default's.
    assert value_of(make_cfg(defaults=defaults, project={key: own}), key, model=None) == own


def test_choice_names_the_layer() -> None:
    cfg = make_cfg(project={"model": "p-model", "budget_usd": 2})
    choice = resolved_choice(make_item(max_turns=5), "app", cfg)
    assert choice["model"] == "p-model"
    assert choice["layers"] == {
        "runner": "defaults",
        "model": "project",
        "timeout_s": "defaults",
        "max_turns": "ticket",
        "budget_usd": "project",
    }
    assert set(choice) == {"runner", "model", "limits", "layers"}


def test_store_row_with_a_tier_resolves_with_the_profile_model() -> None:
    cfg = make_cfg(project={"model": "p-model"})
    spec = resolve_job(make_item(tier="high", size="L"), "app", cfg, 1, "inst")
    assert spec.runner.model == "p-model"
    assert spec.runner.limits.timeout_s == 100


def test_config_with_removed_settings_warns_and_resolves(tmp_path: Path) -> None:
    path = tmp_path / "torca.toml"
    path.write_text(
        """
[defaults]
model = "d-model"
tier = "standard"
size = "M"

[tiers.standard]
describe = "Everyday"
chain = [{ runner = "claude", model = "s-model", budget_factor = 2 }]
retry_on_next = true

[sizes.M]
max_turns = 50

[tickets]
required_sections = ["Why"]
label_prefix = { kind = "kind:" }
[tickets.kinds.bug]
tier = "standard"

[runners.claude]
type = "claude_agent"

[publishers.github]
type = "github"

[routes.default]

[projects.app]
repo = "https://example.com/example-org/app.git"
publisher = "github"
tier = "standard"
size = "M"
""",
        encoding="utf-8",
    )
    warnings = removed_settings(path)
    cfg = load_config(path)
    assert [key for _, key, _ in warnings] == [
        "tiers",
        "sizes",
        "tickets.kinds",
        "tickets.label_prefix",
        "defaults.tier",
        "defaults.size",
        "projects.app.tier",
        "projects.app.size",
    ]
    assert all("no longer part of torca, ignored" in message for _, _, message in warnings)
    spec = resolve_job(
        make_item().model_copy(update={"labels": ["kind:bug"]}), "app", cfg, 1, "inst"
    )
    assert spec.runner.model == "d-model"
    assert spec.runner.limits.max_turns == cfg.defaults.max_turns


def test_config_validate_warns_about_removed_settings(tmp_path: Path) -> None:
    from torca.control import config as control

    path = tmp_path / "torca.toml"
    path.write_text('[tiers.high]\ndescribe = "Hard"\nchain = []\n[sizes.M]\nmax_turns = 5\n')
    host = tmp_path / "host.toml"
    host.write_text("")
    view = control.validate(path, host)
    assert view.ok
    assert [w.key for w in view.warnings] == ["tiers", "sizes"]
    assert {w.message for w in view.warnings} == {"no longer part of torca, ignored"}


def test_defaults_budget_caps_every_ticket() -> None:
    cfg = make_cfg(defaults={"budget_usd": 1.5})
    assert value_of(cfg, "budget_usd") == 1.5
    assert make_cfg(defaults={"budget_usd": 0.0}).defaults.budget_usd == 0.0
