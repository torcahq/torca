"""Validation of ``[tiers]``, ``[sizes]`` and the ``tier``/``size`` keys that name them."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.schema import TorcaConfig

STEP = {"runner": "claude", "model": "opus"}


def tier(*steps: dict[str, str]) -> dict[str, Any]:
    return {"tiers": {"high": {"describe": "Hard", "chain": list(steps)}}}


def errors(data: dict[str, Any]) -> list[tuple[str, str]]:
    with pytest.raises(ValidationError) as caught:
        TorcaConfig.model_validate(data)
    return [(".".join(map(str, e["loc"])), e["msg"]) for e in caught.value.errors()]


@pytest.mark.parametrize("steps", [[], [STEP, STEP]])
def test_multi_step_chain_refused(steps):
    [(path, message)] = errors(tier(*steps))
    assert path == "tiers.high.chain"
    assert "multi-step chains are Release 2" in message


def test_unknown_runner_refused():
    [(path, message)] = errors(tier({"runner": "nope", "model": "opus"}))
    assert path == "tiers.high.chain.0.runner"
    assert 'unknown runner "nope"' in message


@pytest.mark.parametrize("key", ["tier", "size"])
def test_defaults_must_name_existing(key):
    project = {"repo": "https://example.com/example-org/app.git", "publisher": "fake", key: "no"}
    found = errors({"defaults": {key: "no"}, "projects": {"app": project}})
    assert [path for path, _ in found] == [f"defaults.{key}", f"projects.app.{key}"]
    assert all(f'unknown {key} "no"' in message for _, message in found)


def test_describe_is_required():
    [(path, _)] = errors({"tiers": {"high": {"chain": [STEP]}}})
    assert path == "tiers.high.describe"


def test_size_needs_a_limit():
    [(path, message)] = errors({"sizes": {"M": {}}})
    assert path == "sizes.M"
    assert "at least one" in message


def test_valid_tables():
    cfg = TorcaConfig.model_validate(
        {**tier(STEP), "sizes": {"M": {"max_turns": 5}}, "defaults": {"tier": "high", "size": "M"}}
    )
    assert cfg.tiers["high"].chain[0].model == "opus"
    assert cfg.sizes["M"].timeout_s is None
