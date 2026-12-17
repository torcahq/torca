"""``resolve_steps``: multi-step tier chains, ``allow_downgrade`` and ``budget_factor``."""

from datetime import UTC, datetime
from typing import Any

from torca.config.resolve import resolve_job, resolve_steps, resolved_choice
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_cfg(*, high: dict[str, Any] | None = None, project: dict[str, Any] | None = None):
    tiers = {
        "high": {
            "describe": "Hard",
            "chain": [
                {"runner": "claude", "model": "big"},
                {"runner": "other", "model": "other-big", "budget_factor": 0.5},
            ],
            **(high or {}),
        },
        "standard": {
            "describe": "Everyday",
            "chain": [{"runner": "claude", "model": "mid"}],
        },
        "low": {"describe": "Easy", "chain": [{"runner": "other", "model": "small"}]},
    }
    return TorcaConfig.model_validate(
        {
            "defaults": {"tier": "high", "size": "M", "timeout_s": 100},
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
            "tiers": tiers,
            "sizes": {"M": {"max_turns": 50, "budget_usd": 6}},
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


def summary(cfg: TorcaConfig, **overrides: Any) -> list[tuple[str | None, str, str | None, bool]]:
    steps = resolve_steps(make_item(**overrides), "app", cfg)
    return [(s.tier, s.runner.name, s.runner.model, s.downgrade) for s in steps]


def test_two_step_chain_steps():
    assert summary(make_cfg()) == [
        ("high", "claude", "big", False),
        ("high", "other", "other-big", False),
    ]
    steps = resolve_steps(make_item(), "app", make_cfg())
    assert [s.runner.type for s in steps] == ["claude_agent", "fake"]
    assert [s.runner.limits.max_turns for s in steps] == [50, 50]


def test_explicit_runner_single_step():
    cfg = make_cfg(high={"allow_downgrade": True})
    # No fallback: the ticket's runner takes the tier's model, and no other step follows.
    assert summary(cfg, runner="other") == [(None, "other", "big", False)]
    assert summary(cfg, model="pinned") == [("high", "claude", "pinned", False)]


def test_project_model_single_step():
    # A model pinned above the tier fits only the first step's runner: no other step follows.
    cfg = make_cfg(high={"allow_downgrade": True}, project={"model": "pinned"})
    assert summary(cfg) == [("high", "claude", "pinned", False)]
    # A project that names its own tier keeps the whole chain.
    cfg = make_cfg(project={"tier": "high"})
    assert [s[1:3] for s in summary(cfg)] == [("claude", "big"), ("other", "other-big")]


def test_downgrade_appends_lower_tier():
    cfg = make_cfg(high={"allow_downgrade": True})
    assert summary(cfg) == [
        ("high", "claude", "big", False),
        ("high", "other", "other-big", False),
        ("standard", "claude", "mid", True),
        ("low", "other", "small", True),
    ]
    # The flag belongs to the tier the ticket runs in; the lowest tier has nothing below it.
    assert summary(cfg, tier="standard") == [("standard", "claude", "mid", False)]
    assert summary(cfg, tier="low") == [("low", "other", "small", False)]
    choice = resolved_choice(make_item(), "app", cfg)
    assert [(s["runner"], s["downgrade"]) for s in choice["steps"]] == [
        ("claude", False),
        ("other", False),
        ("claude", True),
        ("other", True),
    ]
    assert (choice["runner"], choice["model"]) == ("claude", "big")


def test_budget_factor():
    cfg = make_cfg(high={"chain": [{"runner": "claude", "model": "big", "budget_factor": 2}]})
    assert [s.runner.limits.budget_usd for s in resolve_steps(make_item(), "app", cfg)] == [12]
    two = resolve_steps(make_item(), "app", make_cfg())
    assert [s.runner.limits.budget_usd for s in two] == [6, 3]
    # A budget a layer sets with its own key is not scaled.
    pinned = resolve_steps(make_item(budget_usd=4), "app", make_cfg())
    assert [s.runner.limits.budget_usd for s in pinned] == [4, 4]


def test_resolve_job_unchanged():
    for cfg in (make_cfg(), make_cfg(high={"allow_downgrade": True})):
        job = resolve_job(make_item(), "app", cfg, 1, "inst")
        assert job.runner == resolve_steps(make_item(), "app", cfg)[0].runner
        assert (job.runner.name, job.runner.model, job.runner.limits.budget_usd) == (
            "claude",
            "big",
            6,
        )
