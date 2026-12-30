"""Which control flows ``torca bridge run`` serves, and on what schedule."""

from datetime import timedelta
from typing import Any

import pytest
from prefect import flow

from torca import plugins
from torca.bridge import CONTROL_FLOWS, control_deployments
from torca.config.schema import TorcaConfig


def served(config: dict[str, Any]) -> dict[str, Any]:
    cfg = TorcaConfig.model_validate(config)
    return {str(d.flow_name): d for d in control_deployments(cfg)}


@flow(name="feeder_of_a_plugin")
def feeder_of_a_plugin() -> None:
    return None


def test_only_the_core_flows_without_a_tracker_plugin() -> None:
    assert set(served({})) == set(CONTROL_FLOWS)


def test_a_tracker_flow_is_served_only_when_its_tracker_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        plugins, "load_tracker_flow", lambda t: feeder_of_a_plugin if t == "tickets" else None
    )
    assert set(served({})) == {*CONTROL_FLOWS, "feeder_of_a_plugin"}

    deployments = served({"intake": {"poll_interval_s": 45}})
    flow_ = deployments["feeder_of_a_plugin"]
    [schedule] = flow_.schedules
    assert schedule.schedule.interval == timedelta(seconds=45)
    assert flow_.concurrency_limit == 1
    assert flow_.concurrency_options.collision_strategy == "CANCEL_NEW"
