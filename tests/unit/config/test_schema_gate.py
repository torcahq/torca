"""The merge gate keys: ``[gate]`` and ``[projects.<p>.gate]``."""

from typing import Any

import pytest
from pydantic import ValidationError

from torca.config.schema import TorcaConfig
from torca.core.gate import gate_settings, gated_projects

REPO = "https://github.com/example-org/app.git"


def make(project: dict[str, Any], **top: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "publishers": {"github": {"type": "github"}, "store": {"type": "github"}},
            "projects": {"app": {"repo": REPO, "publisher": "store", **project}},
            **top,
        }
    )


def test_gate_needs_promote_via():
    with pytest.raises(ValidationError) as error:
        make({"gate": {"enabled": True}})
    assert [(".".join(map(str, e["loc"])), e["msg"]) for e in error.value.errors()] == [
        ("projects.app.gate", "the merge gate needs promote_via")
    ]
    # Off, the table is harmless without promote_via.
    assert not make({"gate": {"enabled": False}}).projects["app"].gate.enabled


def test_gate_defaults_and_overrides():
    cfg = make({"promote_via": "github", "gate": {"enabled": True}})
    settings = gate_settings(cfg, "app")
    assert (settings.ci_timeout_s, settings.method, settings.required_checks) == (
        3600,
        "squash",
        None,
    )
    assert gated_projects(cfg) == ["app"]

    cfg = make(
        {"promote_via": "github", "gate": {"enabled": True, "method": "rebase"}},
        gate={"ci_timeout_s": "30m", "method": "merge", "required_checks": ["test"]},
    )
    settings = gate_settings(cfg, "app")
    assert (settings.ci_timeout_s, settings.method, settings.required_checks) == (
        1800,
        "rebase",
        ("test",),
    )


def test_gate_rejects_unknown_method():
    with pytest.raises(ValidationError):
        make({}, gate={"method": "fast-forward"})
