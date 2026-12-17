"""Ticket kinds: a ``kind:<name>`` label gives a ticket its default tier."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from torca.cli.main import app
from torca.config.resolve import ResolveError, resolve_job, resolved_choice
from torca.config.schema import TorcaConfig
from torca.contracts.parts import ItemRef
from torca.model import WorkItem

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_cfg(
    *, project: dict[str, Any] | None = None, tickets: dict[str, Any] | None = None
) -> TorcaConfig:
    tiers = {
        name: {"describe": name, "chain": [{"runner": "claude", "model": f"{name}-model"}]}
        for name in ("low", "standard", "high")
    }
    return TorcaConfig.model_validate(
        {
            "projects": {
                "app": {
                    "repo": "https://example.com/example-org/app.git",
                    "publisher": "github",
                    **(project or {}),
                }
            },
            "publishers": {"github": {"type": "github"}},
            "tiers": tiers,
            "tickets": {"kinds": {"feature": {"tier": "standard"}}, **(tickets or {})},
        }
    )


def make_item(*labels: str, **overrides: Any) -> WorkItem:
    return WorkItem.model_validate(
        {
            "ref": ItemRef(tracker="tickets", id="42"),
            "project": "app",
            "title": "Fix the thing",
            "labels": list(labels),
            "created_at": NOW,
            "updated_at": NOW,
            "overrides": overrides,
        }
    )


def model_of(cfg: TorcaConfig, item: WorkItem) -> str | None:
    return resolve_job(item, "app", cfg, 1, "inst").runner.model


def test_kind_sets_tier():
    cfg = make_cfg()
    assert model_of(cfg, make_item("agent", "kind:feature")) == "standard-model"
    assert model_of(cfg, make_item("agent")) == "sonnet"


def test_first_kind_label_counts():
    cfg = make_cfg(tickets={"kinds": {"a": {"tier": "low"}, "b": {"tier": "high"}}})
    assert model_of(cfg, make_item("kind:b", "kind:a")) == "high-model"


def test_own_label_prefix():
    cfg = make_cfg(tickets={"label_prefix": {"kind": "type/"}})
    assert model_of(cfg, make_item("kind:nope", "type/feature")) == "standard-model"


def test_ticket_tier_beats_kind():
    cfg = make_cfg()
    assert model_of(cfg, make_item("kind:feature", tier="high")) == "high-model"
    assert model_of(cfg, make_item("kind:feature", model="t-model")) == "t-model"


def test_kind_beats_project_default():
    for project in ({"tier": "low"}, {"model": "p-model"}):
        assert model_of(make_cfg(project=project), make_item("kind:feature")) == "standard-model"


@pytest.mark.parametrize("label", ["kind:nope", "kind:"])
def test_unknown_kind_resolve_error(label):
    with pytest.raises(ResolveError, match="unknown kind"):
        model_of(make_cfg(), make_item(label, tier="high"))


def test_resolved_choice_layer_kind():
    choice = resolved_choice(make_item("kind:feature"), "app", make_cfg(project={"tier": "low"}))
    assert choice["tier"] == "standard"
    assert choice["layers"]["tier"] == "kind"
    assert choice["layers"]["model"] == "kind.tier"


def test_kind_with_unknown_tier_is_invalid():
    with pytest.raises(ValueError, match='unknown tier "nope"'):
        make_cfg(tickets={"kinds": {"feature": {"tier": "nope"}}})


def test_guide_lists_kinds(tmp_path: Path):
    config = tmp_path / "torca.toml"
    config.write_text(
        '[tiers.standard]\ndescribe = "Everyday"\n'
        'chain = [{ runner = "claude", model = "sonnet" }]\n'
        "[tickets.kinds]\n"
        'feature = { tier = "standard", describe = "New behaviour" }\n'
        'chore = { tier = "standard" }\n'
    )
    text = CliRunner().invoke(app, ["--config", str(config), "ticket", "guide"]).stdout
    assert "Kinds (label kind:<name>, sets the default tier):" in text
    assert "  feature (tier standard): New behaviour" in text
    assert "  chore (tier standard)\n" in text
    data = json.loads(
        CliRunner().invoke(app, ["--config", str(config), "ticket", "guide", "--json"]).stdout
    )
    assert data["kinds"]["feature"] == {"tier": "standard", "describe": "New behaviour"}
    assert data["kind_label_prefix"] == "kind:"
