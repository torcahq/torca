"""``project.set`` from the service is refused: the setting moved to the queue (LEAN-CLOUD-REPOS).

An older web app still sends it. The answer says where the setting went and nothing is written:
no stored value, no queue assignment, no event. A malformed request is still never run.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from tests.unit.cloud.test_queue_actions import Env, env, prefect
from torca.control import projects as control

__all__ = ["env", "prefect"]  # the fixtures


def state() -> dict[str, Any]:
    return {
        p.name: (p.queue, p.weight, p.max_running, p.queue_set, sorted(p.stored))
        for p in control.list_projects().projects
    }


@pytest.mark.parametrize(
    "args",
    [
        {"weight": 3},
        {"max_running": 2},
        {"max_running": None},
        {"reset": ["weight"]},
        {"queue": "QUEUE"},
        {"reset": ["queue"]},
    ],
)
def test_every_project_set_is_refused_with_the_pointer_to_the_queue(
    env: Env, args: dict[str, Any]
) -> None:
    queue = env.make("fast")
    args = {k: queue if v == "QUEUE" else v for k, v in args.items()}
    before = state()
    result = env.do("project.set", {"project": "api", **args})
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert "moved to the queue" in result["refusal"]["reason"]
    assert result["result"]["moved_to"] == "queue"
    assert "queue.set" in result["result"]["use"]
    assert state() == before
    assert env.events == []


def test_an_expect_changes_nothing_about_the_refusal(env: Env) -> None:
    result = env.do(
        "project.set",
        {"project": "api", "queue": env.make("fast")},
        expect={"changed_at": "2020-01-01T00:00:00Z"},
    )
    assert result["state"] == "refused"
    assert "moved to the queue" in result["refusal"]["reason"]


def test_off_by_default(env: Env) -> None:
    env.ask("project.set", {"project": "api", "weight": 2})
    env.run(queue_actions=False)
    assert "project.set" not in env.policy()["requests"]
    assert env.events == []


@pytest.mark.parametrize(
    "args",
    [
        {"project": "api", "queue": "fast"},
        {"project": "api", "queue": "Q_ABC"},
        {"project": "api", "weight": 0},
        {"project": "api", "max_running": 0},
        {"project": "api", "weight": True},
        {"project": "api", "weight": None},
        {"project": "api", "queue": None},
        {"project": "api"},
        {"project": "api", "reset": ["queue", "queue"]},
        {"project": "api", "queue": "q_abcdef", "reset": ["queue"]},
        {"project": "api", "reset": ["priority"]},
        {"project": "../x", "weight": 2},
    ],
)
def test_bad_arguments_are_never_run(env: Env, args: dict[str, Any]) -> None:
    before = state()
    result = env.do("project.set", args)
    assert result["refusal"]["code"] == "unknown_request", result
    assert state() == before
    assert env.events == []


def test_the_stored_requests_of_an_older_web_app_are_refused(env: Env) -> None:
    previous = Path(__file__).parents[2] / "contracts" / "cloud" / "previous"
    answer = json.loads((previous / "sync_answer_projects.json").read_text())
    sent = [r for r in answer["requests"] if r["name"] == "project.set"]
    assert sent
    before = state()
    for request in sent:
        result = env.do("project.set", {**request["args"], "project": "api"})
        assert (result["state"], result["result"]["moved_to"]) == ("refused", "queue")
    assert state() == before
