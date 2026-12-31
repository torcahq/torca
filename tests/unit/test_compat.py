"""The minimum worker version published by ``bridge apply`` (``torca.compat``)."""

from typing import Any

import pytest
from packaging.version import Version

from torca import compat, prefect_io
from torca.compat import features_in_use, required_worker_version
from torca.config.schema import TorcaConfig
from torca.contracts.base import CONTRACT_MAJOR
from torca.control import PolicyRefused
from torca.control.worker import check_compatibility

REPO = "https://github.com/example-org/app.git"


def make(**projects: str) -> TorcaConfig:
    """A config whose projects (name → publisher) use a ``github`` publisher."""
    publishers: dict[str, Any] = {"github": {"type": "github"}}
    tables = {name: {"repo": REPO, "publisher": pub} for name, pub in projects.items()}
    return TorcaConfig.model_validate({"publishers": publishers, "projects": tables})


def test_no_features_floor_version(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "FEATURE_MIN_VERSION", {"feature_a": "0.2.0"})
    monkeypatch.setattr(compat, "features_in_use", lambda cfg: set())
    assert required_worker_version(make(app="github")) == prefect_io.MIN_WORKER_VERSION


def test_runner_queues_always_in_use() -> None:
    # Every config has a runner, so account pauses are always possible (``account_scope``).
    cfg = make(app="github")
    assert features_in_use(cfg) == {"runner_queues", "account_scope"}
    assert required_worker_version(cfg) == compat.FEATURE_MIN_VERSION["runner_queues"]


def test_runner_queues_minimum() -> None:
    wanted = Version(required_worker_version(make(app="github")))
    assert wanted == Version("0.2.1.dev0")
    assert Version("0.2.0") < wanted <= Version("1.0.0rc0")


def test_account_scope_minimum() -> None:
    # 0.2.0 workers cannot parse ``account:`` scopes and must not take such jobs.
    wanted = Version(compat.FEATURE_MIN_VERSION["account_scope"])
    assert wanted == Version("0.2.1.dev0")
    assert Version("0.2.0") < wanted <= Version("1.0.0rc0")


def published() -> dict[str, Any]:
    """What ``bridge apply`` publishes for a config that uses the always-on features."""
    return {
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": required_worker_version(make(app="github")),
    }


@pytest.mark.parametrize("own", ["0.2.1.dev3+gabc1234", "1.0.0rc0", "1.0.0rc1", "1.0.0"])
def test_release_candidates_and_branch_builds_pass(own: str) -> None:
    check_compatibility(published(), own_version=own)


def test_0_2_0_worker_is_refused() -> None:
    with pytest.raises(PolicyRefused, match="version skew") as refused:
        check_compatibility(published(), own_version="0.2.0")
    assert "run `torca worker upgrade` on this machine" in str(refused.value)


def test_max_of_features(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(compat, "FEATURE_MIN_VERSION", {"feature_a": "0.10.0", "other": "0.9.0"})
    monkeypatch.setattr(compat, "features_in_use", lambda cfg: {"feature_a", "other"})
    # Compared as versions, not as text ("0.10.0" < "0.9.0" as strings).
    assert required_worker_version(make()) == "0.10.0"
    monkeypatch.setattr(compat, "MIN_WORKER_VERSION", "1.0.0")
    assert required_worker_version(make()) == "1.0.0"


def test_a_runner_api_key_needs_a_worker_that_sends_it_to_the_agent() -> None:
    plain = make(app="github")
    keyed = TorcaConfig.model_validate(
        {
            **plain.model_dump(),
            "runners": {"claude": {"type": "claude_agent", "credentials": "env:KEY"}},
        }
    )
    assert "runner_credentials" not in features_in_use(plain)
    assert "runner_credentials" in features_in_use(keyed)
    assert required_worker_version(keyed) == compat.FEATURE_MIN_VERSION["runner_credentials"]
    assert "machine's login" in compat.worker_version_reasons(keyed)["runner_credentials"]
    # A worker without the field is held, never given the job.
    with pytest.raises(PolicyRefused, match="version skew"):
        check_compatibility(
            {
                "contract_major": CONTRACT_MAJOR,
                "min_worker_version": required_worker_version(keyed),
            },
            own_version="1.10.0",
        )
    # 1.10.1 is released without the field: it is held too.
    with pytest.raises(PolicyRefused, match="version skew"):
        check_compatibility(
            {
                "contract_major": CONTRACT_MAJOR,
                "min_worker_version": required_worker_version(keyed),
            },
            own_version="1.10.1",
        )
