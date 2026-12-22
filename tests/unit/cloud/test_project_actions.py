"""``project.set`` from the service: a project's queue, share and limit (QUEUES-PROJECT-SET).

From a signed answer of the fake service to the result in the next ``sync``, against a real store
and the same ``torca.control.projects`` function as ``torca project set``.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.unit.cloud.test_queue_actions import MEMBER, Env, done, env, prefect
from torca import project_store
from torca.control import projects as control

__all__ = ["env", "prefect"]  # the fixtures


def view(name: str = "api") -> control.ProjectView:
    return control.show_project(None, name).project


def state() -> dict[str, Any]:
    return {
        p.name: (p.queue, p.weight, p.max_running, p.queue_set, sorted(p.stored))
        for p in control.list_projects().projects
    }


def test_set_runs_with_the_member_as_the_person(env: Env) -> None:
    result = done(env.do("project.set", {"project": "api", "weight": 3, "max_running": 2}))
    assert result["changed"] is True
    assert (result["weight"], result["max_running"]) == (3, 2)
    assert result["old"] == {}
    assert sorted(result["old_unset"]) == ["max_running", "weight"]
    p = view()
    assert (p.weight, p.max_running, p.set_by) == (3, 2, MEMBER)
    assert [e.actor for e in control.show_project(None, "api").events] == [MEMBER]
    ((type_, data, _),) = env.events
    assert type_ == "cloud.project_set"
    assert data["project"] == "api"
    assert data["requested_by"] == MEMBER


def test_null_is_no_limit_and_left_out_keeps(env: Env) -> None:
    control.set_project(None, "api", max_running=4)
    done(env.do("project.set", {"project": "api", "weight": 2}))
    assert view().max_running == 4
    done(env.do("project.set", {"project": "api", "max_running": None}))
    p = view()
    assert (p.weight, p.max_running) == (2, None)
    assert p.stored["max_running"].value is None


def test_queue_is_queue_assign(env: Env) -> None:
    fast = env.make("fast")
    result = done(env.do("project.set", {"project": "api", "queue": fast}))
    assert result["queue"] == fast
    assert result["old_unset"] == ["queue"]
    assert env.project_queue("api") == fast


def test_the_same_value_writes_nothing(env: Env) -> None:
    control.set_project(None, "api", weight=3)
    result = done(env.do("project.set", {"project": "api", "weight": 3}))
    assert result["changed"] is False
    assert len(control.show_project(None, "api").events) == 1


def test_off_by_default(env: Env) -> None:
    before = state()
    env.ask("project.set", {"project": "api", "weight": 3})
    env.run(queue_actions=False)
    assert env.policy()["queue_actions"] is False
    assert "project.set" not in env.policy()["requests"]
    assert state() == before


def test_an_unknown_project_is_refused(env: Env) -> None:
    result = env.do("project.set", {"project": "nope", "weight": 3})
    assert result["state"] == "refused"
    assert result["refusal"]["code"] == "changed"
    assert "nope" in result["refusal"]["reason"]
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
        {"project": "api", "reset": ["weight", "weight"]},
        {"project": "api", "weight": 2, "reset": ["weight"]},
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


def test_an_unknown_queue_is_refused(env: Env) -> None:
    result = env.do("project.set", {"project": "api", "queue": "q_zzzzzz", "weight": 4})
    assert result["refusal"]["code"] == "changed"
    assert view().weight == 1


def test_a_stale_changed_at_is_refused_and_a_fresh_one_runs(env: Env) -> None:
    control.set_project(None, "api", weight=3)
    seen = view().set_at
    assert seen is not None
    stale = env.do(
        "project.set",
        {"project": "api", "weight": 5},
        expect={"changed_at": "2020-01-01T00:00:00Z"},
    )
    assert stale["refusal"]["code"] == "changed"
    assert view().weight == 3
    seen_at = seen.isoformat()
    fresh = env.do("project.set", {"project": "api", "weight": 5}, expect={"changed_at": seen_at})
    assert done(fresh)["weight"] == 5


def test_the_same_id_twice_runs_once(env: Env) -> None:
    request = env.ask("project.set", {"project": "api", "weight": 2})
    env.run(rounds=5)
    assert env.result(request)["state"] == "done"
    assert len(env.events) == 1
    assert len(project_store.project_events(env.store, "api")) == 1


@pytest.mark.parametrize(
    "args",
    [
        {"weight": 4},
        {"max_running": None},
        {"weight": 2, "max_running": 7},
        {"queue": "fast"},
        {"reset": ["weight", "max_running", "queue"]},
    ],
)
def test_undo_built_only_from_the_result(env: Env, args: dict[str, Any]) -> None:
    fast = env.make("fast")
    slow = env.make("slow")
    control.set_project(None, "api", weight=3, queue=slow)
    control.set_project(None, "web", max_running=2)
    args = {k: fast if v == "fast" else v for k, v in args.items()}
    before = state()
    for project in ("api", "web"):
        result = done(env.do("project.set", {"project": project, **args}))
        if not result["changed"]:
            continue
        undo: dict[str, Any] = {"project": project, **result["old"]}
        if result["old_unset"]:
            undo["reset"] = result["old_unset"]
        done(env.do("project.set", undo))
    assert state() == before


@pytest.mark.parametrize("bad", [1.5, True, 0, "2"])
def test_the_arguments_take_whole_numbers_only(bad: object) -> None:
    from pydantic import ValidationError

    from torca.contracts.cloud.requests.projects import SetProjectArgs

    with pytest.raises(ValidationError) as error:
        SetProjectArgs.model_validate({"project": "api", "weight": bad})
    if bad == 0 and bad is not False:
        assert "pause" in str(error.value)
