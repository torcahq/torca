"""The minimum worker version published by ``bridge apply`` (``torca.compat``)."""

from typing import Any

import pytest

from torca import compat, prefect_io
from torca.compat import features_in_use, required_worker_version
from torca.config.schema import TorcaConfig

REPO = "https://github.com/example-org/app.git"


def make(**projects: str) -> TorcaConfig:
    """A config whose projects (name → publisher) use a ``github`` or a ``repos`` publisher."""
    publishers: dict[str, Any] = {"github": {"type": "github"}, "store": {"type": "repos"}}
    tables = {name: {"repo": REPO, "publisher": pub} for name, pub in projects.items()}
    return TorcaConfig.model_validate({"publishers": publishers, "projects": tables})


def test_no_features_floor_version(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "FEATURE_MIN_VERSION", {"repos_publisher": "0.2.0"})
    monkeypatch.setattr(compat, "features_in_use", lambda cfg: set())
    assert required_worker_version(make(app="github")) == prefect_io.MIN_WORKER_VERSION


def test_repos_project_raises_minimum() -> None:
    # Every config has a runner, so account pauses are always possible (``account_scope``).
    assert features_in_use(make(app="github")) == {"account_scope"}
    # A repos publisher that no project uses changes nothing.
    assert "repos_publisher" not in features_in_use(make())
    cfg = make(app="github", lib="store")
    assert features_in_use(cfg) == {"repos_publisher", "account_scope"}
    assert required_worker_version(cfg) == compat.FEATURE_MIN_VERSION["account_scope"]


def test_max_of_features(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        compat, "FEATURE_MIN_VERSION", {"repos_publisher": "0.10.0", "other": "0.9.0"}
    )
    monkeypatch.setattr(compat, "features_in_use", lambda cfg: {"repos_publisher", "other"})
    # Compared as versions, not as text ("0.10.0" < "0.9.0" as strings).
    assert required_worker_version(make()) == "0.10.0"
    monkeypatch.setattr(compat, "MIN_WORKER_VERSION", "1.0.0")
    assert required_worker_version(make()) == "1.0.0"
