"""A config whose publisher still has the removed ``type = "repos"``.

A config file with that type is refused, but the code that reads old torca repos entries stays for
installations that have them. These tests mark the publisher after the config is validated.
"""

from __future__ import annotations

from torca.config.schema import TorcaConfig


def with_legacy_repos(config: TorcaConfig, *names: str) -> TorcaConfig:
    """``config`` with the publishers ``names`` set to ``type = "repos"``, past the validator."""
    for name in names:
        config.publishers[name] = config.publishers[name].model_copy(update={"type": "repos"})
    return config
