"""``resolve_job`` and ``resolved_choice`` with ``[tiers]`` and ``[sizes]``."""

from datetime import UTC, datetime
from typing import Any

import pytest

from torca.config.resolve import ResolveError, resolve_job, resolved_choice
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)

TIERS = {
    "standard": {"describe": "Everyday", "chain": [{"runner": "claude", "model": "s-model"}]},
    "high": {"describe": "Hard", "chain": [{"runner": "other", "model": "h-model"}]},
}
SIZES = {
    "M": {"timeout_s": 500, "max_turns": 50, "budget_usd": 6},
    "L": {"timeout_s": "1h"},
}


def make_cfg(
    *,
    defaults: dict[str, Any] | None = None,
    project: dict[str, Any] | None = None,
    enforce_budget: bool = True,
    tables: bool = True,
) -> TorcaConfig:
    data: dict[str, Any] = {
        "defaults": {"model": "d-model", "timeout_s": 100, "max_turns": 10, **(defaults or {})},
        "projects": {
            "app": {
                "repo": "https://example.com/example-org/app.git",
                "publisher": "github",
                **(project or {}),
            }
        },
        "runners": {
            "claude": {"type": "claude_agent"},
            "other": {"type": "fake", "enforce_budget": enforce_budget},
        },
        "publishers": {"github": {"type": "github"}},
    }
    if tables:
        data |= {"tiers": TIERS, "sizes": SIZES}
    return TorcaConfig.model_validate(data)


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


def runner_of(
    cfg: TorcaConfig, **overrides: Any
) -> tuple[str, str | None, int, int | None, float | None]:
    runner = resolve_job(make_item(**overrides), "app", cfg, 1, "inst").runner
    limits = runner.limits
    return runner.name, runner.model, limits.timeout_s, limits.max_turns, limits.budget_usd


def test_no_tiers_unchanged():
    cfg = make_cfg(project={"model": "p-model", "budget_usd": 2}, tables=False)
    assert runner_of(cfg) == ("claude", "p-model", 100, 10, 2)


def test_tier_sets_runner_and_model():
    cfg = make_cfg(defaults={"tier": "high"})
    assert runner_of(cfg)[:2] == ("other", "h-model")


def test_project_keys_beat_defaults_tier():
    cfg = make_cfg(defaults={"tier": "high"}, project={"model": "p-model", "runner": "claude"})
    assert runner_of(cfg)[:2] == ("claude", "p-model")
    # The project's own tier beats its pinned keys only in a higher layer: the ticket's.
    assert runner_of(cfg, tier="high")[:2] == ("other", "h-model")


def test_size_sets_limits():
    cfg = make_cfg(defaults={"size": "M"}, project={"max_turns": 20})
    # The project's own max_turns beats the [defaults] size, which beats [defaults] keys.
    assert runner_of(cfg)[2:] == (500, 20, 6)
    # A higher size changes only what it names.
    assert runner_of(cfg, size="L")[2:] == (3600, 20, 6)


def test_ticket_tier_beats_project():
    cfg = make_cfg(defaults={"tier": "high"}, project={"tier": "standard"})
    assert runner_of(cfg)[:2] == ("claude", "s-model")
    assert runner_of(cfg, tier="high")[:2] == ("other", "h-model")


def test_explicit_model_beats_tier():
    cfg = make_cfg(defaults={"size": "M"})
    got = runner_of(
        cfg, tier="high", model="t-model", runner="claude", timeout_s=7, max_turns=8, budget_usd=1
    )
    assert got == ("claude", "t-model", 7, 8, 1)


@pytest.mark.parametrize("key", ["tier", "size"])
@pytest.mark.parametrize("tables", [True, False])
def test_unknown_tier_resolve_error(key, tables):
    with pytest.raises(ResolveError, match=f"unknown {key} 'nope'"):
        runner_of(make_cfg(tables=tables), **{key: "nope"})


def test_budget_only_when_enforced():
    cfg = make_cfg(defaults={"size": "M"}, enforce_budget=False)
    assert runner_of(cfg)[4] == 6
    assert runner_of(cfg, tier="high")[4] is None
    assert runner_of(cfg, tier="high", budget_usd=3)[4] is None


def test_resolved_choice_layers():
    cfg = make_cfg(defaults={"size": "M"}, project={"tier": "standard"})
    assert resolved_choice(make_item(size="L", max_turns=8), "app", cfg) == {
        "tier": "standard",
        "size": "L",
        "runner": "claude",
        "model": "s-model",
        "limits": {"timeout_s": 3600, "max_turns": 8, "budget_usd": 6},
        "layers": {
            "tier": "project",
            "size": "ticket",
            "runner": "project.tier",
            "model": "project.tier",
            "timeout_s": "ticket.size",
            "max_turns": "ticket",
            "budget_usd": "defaults.size",
        },
        "steps": [
            {
                "tier": "standard",
                "runner": "claude",
                "model": "s-model",
                "limits": {"timeout_s": 3600, "max_turns": 8, "budget_usd": 6},
                "downgrade": False,
            }
        ],
    }
    plain = resolved_choice(make_item(), "app", make_cfg(tables=False))
    assert (plain["tier"], plain["size"], plain["limits"]["budget_usd"]) == (None, None, None)
    assert plain["layers"]["model"] == "defaults"
    assert plain["layers"]["budget_usd"] is None
