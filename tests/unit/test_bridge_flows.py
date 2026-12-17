"""Which control flows ``torca bridge run`` serves, and on what schedule."""

from datetime import timedelta
from typing import Any

from torca.bridge import CONTROL_FLOWS, control_deployments
from torca.config.schema import TorcaConfig

GH = {"type": "github_issues", "repos": ["example-org/app"], "token": "env:GH_TOKEN"}


def served(config: dict[str, Any]) -> dict[str, Any]:
    cfg = TorcaConfig.model_validate(config)
    return {str(d.flow_name): d for d in control_deployments(cfg)}


def test_github_flow_served_only_when_configured() -> None:
    assert set(served({})) == {"intake", "reconcile", "report"}

    deployments = served({"intake": {"poll_interval_s": 45}, "trackers": {"gh": GH}})
    assert set(deployments) == set(CONTROL_FLOWS)
    feeder = deployments["github_issues"]
    [schedule] = feeder.schedules
    assert schedule.schedule.interval == timedelta(seconds=45)
    assert feeder.concurrency_limit == 1
    assert feeder.concurrency_options.collision_strategy == "CANCEL_NEW"
