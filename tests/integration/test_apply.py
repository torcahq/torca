"""``prefect_io.apply()`` and ``read_routes()`` against a real Prefect server (SPEC §8.1, R31)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from torca import compat, prefect_io
from torca.config.schema import TorcaConfig
from torca.contracts.base import CONTRACT_MAJOR
from torca.contracts.pauses import PausesEnvelope
from torca.model import Pause, PauseReason, PauseScope
from torca.prefect_io import Change, ChangeAction, ObjectKind
from torca.testing.prefect_harness import PrefectServer

POOL = "torca-apply"
INSTALLATION = "it01"


def _config(routes: dict[str, Any] | None = None, **extra: Any) -> TorcaConfig:
    data: dict[str, Any] = {
        "bridge": {"installation": INSTALLATION},
        "prefect": {"pool": POOL},
        "routes": routes
        if routes is not None
        else {"default": {}, "gpu": {"requires": ["gpu", "cuda"], "priority": 1}},
    }
    data.update(extra)
    return TorcaConfig.model_validate(data)


def _wipe() -> None:
    """Remove everything apply creates, so each test starts from an empty server."""
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.exceptions import ObjectNotFound

    def wipe(client: SyncPrefectClient) -> None:
        try:
            dep = client.read_deployment_by_name(prefect_io.JOB_DEPLOYMENT)
            client.delete_deployment(dep.id)
        except ObjectNotFound:
            pass
        for pool in client.read_work_pools():
            if pool.name == POOL:
                client.delete_work_pool(pool.name)
        for var in client.read_variables():
            if var.name.startswith("torca_"):
                client.delete_variable_by_name(var.name)

    prefect_io._call("wipe", wipe)


@pytest.fixture(scope="module")
def configured(
    prefect_server: PrefectServer, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[PrefectServer]:
    prefect_io.configure(
        prefect_server.api_url,
        tmp_path_factory.mktemp("prefect-client"),
        state_dir=tmp_path_factory.mktemp("state"),
        installation=INSTALLATION,
    )
    try:
        yield prefect_server
    finally:
        prefect_io.reset()


@pytest.fixture
def server(configured: PrefectServer) -> PrefectServer:
    _wipe()
    return configured


def _by_key(changes: list[Change]) -> dict[tuple[ObjectKind, str], Change]:
    keyed = {(c.kind, c.name): c for c in changes}
    assert len(keyed) == len(changes), f"duplicate change lines: {changes}"
    return keyed


def _snapshot() -> dict[str, Any]:
    """Everything apply manages, as plain values."""
    from prefect.client.orchestration import SyncPrefectClient
    from prefect.exceptions import ObjectNotFound

    def read(client: SyncPrefectClient) -> dict[str, Any]:
        snap: dict[str, Any] = {}
        try:
            pool = client.read_work_pool(POOL)
            snap["pool"] = (pool.type, pool.is_paused)
            snap["queues"] = sorted(
                (q.name, q.priority, q.description)
                for q in client.read_work_queues(work_pool_name=POOL)
            )
        except ObjectNotFound:
            snap["pool"] = None
        try:
            dep = client.read_deployment_by_name(prefect_io.JOB_DEPLOYMENT)
            snap["deployment"] = (dep.id, dep.updated, dep.entrypoint, dep.work_queue_name)
        except ObjectNotFound:
            snap["deployment"] = None
        snap["variables"] = sorted(
            (v.name, str(v.value), str(v.updated))
            for v in client.read_variables()
            if v.name.startswith("torca_")
        )
        return snap

    return prefect_io._call("snapshot", read)


# ------------------------------------------------------------------------------------------ tests


def test_apply_creates_all_objects(server: PrefectServer) -> None:
    from prefect.client.orchestration import SyncPrefectClient

    changes = prefect_io.apply(_config())

    keyed = _by_key(changes)
    expected = {
        (ObjectKind.WORK_POOL, POOL),
        (ObjectKind.WORK_QUEUE, "default@claude"),
        (ObjectKind.WORK_QUEUE, "gpu@claude"),
        (ObjectKind.DEPLOYMENT, prefect_io.JOB_DEPLOYMENT),
        (ObjectKind.VARIABLE, prefect_io.PAUSES_VARIABLE),
        (ObjectKind.VARIABLE, prefect_io.INSTALL_VARIABLE),
    }
    assert set(keyed) == expected
    assert {c.action for c in changes} == {ChangeAction.CREATE}

    def read(client: SyncPrefectClient) -> dict[str, Any]:
        dep = client.read_deployment_by_name(prefect_io.JOB_DEPLOYMENT)
        return {
            "pool": client.read_work_pool(POOL),
            "queues": {q.name: q for q in client.read_work_queues(work_pool_name=POOL)},
            "deployment": dep,
            "flow": client.read_flow(dep.flow_id),
        }

    got = prefect_io._call("read", read)
    assert got["pool"].type == "process"
    assert got["pool"].base_job_template, "the process worker's default job template is set"
    queues = got["queues"]
    # Prefect's own `default` queue, and no `control` queue (R31, O5).
    assert set(queues) == {"default", "default@claude", "gpu@claude"}
    assert queues["gpu@claude"].priority == 1
    assert queues["default@claude"].priority == 10
    dep = got["deployment"]
    assert got["flow"].name == "job"
    assert dep.entrypoint == prefect_io.JOB_ENTRYPOINT == "torca.flows.job:job"
    assert dep.work_pool_name == POOL
    assert dep.work_queue_name == "default@claude"
    assert dep.pull_steps in (None, [])
    assert not dep.schedules
    assert set(dep.parameter_openapi_schema["properties"]) == {"spec"}

    pauses = PausesEnvelope.model_validate(prefect_io.read_variable(prefect_io.PAUSES_VARIABLE))
    assert pauses.installation == INSTALLATION
    assert pauses.pauses == []
    assert prefect_io.read_variable(prefect_io.INSTALL_VARIABLE) == {
        "installation": INSTALLATION,
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": compat.required_worker_version(_config()),
    }


def test_apply_idempotent(server: PrefectServer) -> None:
    # Two routes with the same (default) priority: creating the second queue moves the first one
    # down in Prefect, and apply must still converge.
    cfg = _config({"default": {}, "build": {}, "gpu": {"requires": ["gpu"], "priority": 1}})
    first = prefect_io.apply(cfg)
    assert {c.action for c in first} == {ChangeAction.CREATE}
    before = _snapshot()

    second = prefect_io.apply(cfg)

    assert [(c.kind, c.name) for c in second] == [(c.kind, c.name) for c in first]
    assert all(c.action is ChangeAction.UNCHANGED for c in second), second
    assert _snapshot() == before
    routes = prefect_io.read_routes(POOL)
    priorities = {name: r.priority for name, r in routes.items()}
    assert priorities == {"gpu": 1, "build": 10, "default": 10}


def test_apply_updates_changed_objects(server: PrefectServer) -> None:
    prefect_io.apply(_config())
    cfg = _config(
        {"default": {"priority": 5}, "gpu": {"requires": ["gpu"], "priority": 1}},
        defaults={"route": "gpu"},
    )

    keyed = _by_key(prefect_io.apply(cfg))

    assert keyed[ObjectKind.WORK_QUEUE, "default@claude"].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.WORK_QUEUE, "gpu@claude"].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.DEPLOYMENT, prefect_io.JOB_DEPLOYMENT].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.WORK_POOL, POOL].action is ChangeAction.UNCHANGED
    routes = prefect_io.read_routes(POOL)
    assert routes["default"].priority == 5
    assert routes["gpu"].requires == ("gpu",)
    assert all(c.action is ChangeAction.UNCHANGED for c in prefect_io.apply(cfg))


def test_apply_dry_run_changes_nothing(server: PrefectServer) -> None:
    empty = _snapshot()
    planned = prefect_io.apply(_config(), dry_run=True)
    assert {c.action for c in planned} == {ChangeAction.CREATE}
    assert _snapshot() == empty

    applied = prefect_io.apply(_config())
    assert applied == planned
    before = _snapshot()
    changed = _config({"default": {"priority": 3}, "cpu": {"requires": ["avx"]}})

    keyed = _by_key(prefect_io.apply(changed, dry_run=True))

    assert keyed[ObjectKind.WORK_QUEUE, "default@claude"].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.WORK_QUEUE, "cpu@claude"].action is ChangeAction.CREATE
    assert keyed[ObjectKind.WORK_QUEUE, "gpu@claude"].action is ChangeAction.REMOVED
    assert _snapshot() == before


def test_route_description_roundtrip(server: PrefectServer) -> None:
    cfg = _config(
        {
            "default": {},
            "gpu": {"requires": ["gpu", "cuda"], "priority": 1},
            "big": {"requires": ["mem64"], "priority": 3},
        }
    )
    prefect_io.apply(cfg)

    routes = prefect_io.read_routes(POOL)

    assert list(routes) == ["gpu", "big", "default"]  # by priority
    for name, route in cfg.routes.items():
        assert routes[name].requires == tuple(route.requires)
        assert routes[name].priority == route.priority
    assert prefect_io.read_routes("no-such-pool") == {}


def test_removed_route_reported_not_deleted(server: PrefectServer) -> None:
    prefect_io.apply(_config())

    keyed = _by_key(prefect_io.apply(_config({"default": {}})))

    removed = keyed[ObjectKind.WORK_QUEUE, "gpu@claude"]
    assert removed.action is ChangeAction.REMOVED
    assert "kept" in removed.detail
    assert set(prefect_io.read_routes(POOL)) == {"default", "gpu"}


def test_pauses_variable_preserved(server: PrefectServer) -> None:
    prefect_io.apply(_config())
    pause = Pause(
        scope=PauseScope.parse("all"),
        reason=PauseReason.MANUAL,
        since=datetime(2026, 12, 16, tzinfo=UTC),
        set_by="cli",
    )
    prefect_io.update_pauses(lambda env: env.model_copy(update={"pauses": [pause]}))
    stored = prefect_io.read_variable(prefect_io.PAUSES_VARIABLE)

    changes = _by_key(prefect_io.apply(_config(bridge={"installation": "other"})))

    assert changes[ObjectKind.VARIABLE, prefect_io.PAUSES_VARIABLE].action is (
        ChangeAction.UNCHANGED
    )
    assert changes[ObjectKind.VARIABLE, prefect_io.INSTALL_VARIABLE].action is ChangeAction.UPDATE
    assert prefect_io.read_variable(prefect_io.PAUSES_VARIABLE) == stored
    assert len(prefect_io.read_pauses().pauses) == 1


def _queues() -> dict[str, Any]:
    from prefect.client.orchestration import SyncPrefectClient

    def read(client: SyncPrefectClient) -> dict[str, Any]:
        return {q.name: q for q in client.read_work_queues(work_pool_name=POOL)}

    return prefect_io._call("queues", read)


def test_apply_creates_route_runner_queues(server: PrefectServer) -> None:
    runners = {"claude": {"type": "fake"}, "codex": {"type": "fake"}}
    cfg = _config(runners=runners)

    keyed = _by_key(prefect_io.apply(cfg))

    names = {"default@claude", "default@codex", "gpu@claude", "gpu@codex"}
    for name in names:
        assert keyed[ObjectKind.WORK_QUEUE, name].action is ChangeAction.CREATE
    queues = _queues()
    assert names <= set(queues)
    for name in names:
        route, runner = prefect_io.parse_queue(name)
        assert runner in runners
        assert queues[name].priority == (1 if route == "gpu" else 10)
        requires = ["gpu", "cuda"] if route == "gpu" else []
        assert queues[name].description == prefect_io.route_description(requires)
    routes = prefect_io.read_routes(POOL)
    assert list(routes) == ["gpu", "default"]
    assert set(routes["gpu"].queues) == {"gpu@claude", "gpu@codex"}
    assert routes["gpu"].requires == ("gpu", "cuda")
    assert all(c.action is ChangeAction.UNCHANGED for c in prefect_io.apply(cfg))


def test_apply_keeps_bare_queue_with_runs(server: PrefectServer) -> None:
    from prefect.client.orchestration import SyncPrefectClient

    prefect_io.apply(_config())
    gpu = prefect_io.route_description(["gpu", "cuda"])

    def release_1(client: SyncPrefectClient) -> None:
        """The queues Release 1 wrote: bare `<route>` names; one run waits in `gpu`.

        `_call` runs this again from the start after a transient failure (the test server's
        SQLite answers 503 while it is locked), so each step checks what an earlier attempt
        already did."""
        default = client.read_work_queue_by_name("default", work_pool_name=POOL)
        client.update_work_queue(default.id, description=prefect_io.route_description([]))
        if "gpu" not in {q.name for q in client.read_work_queues(work_pool_name=POOL)}:
            client.create_work_queue(name="gpu", description=gpu, priority=1, work_pool_name=POOL)
        if prefect_io._count_waiting(client, POOL, "gpu"):
            return  # an earlier attempt created the run; only its answer was lost
        dep = client.read_deployment_by_name(prefect_io.JOB_DEPLOYMENT)
        # A Scheduled run whose parameters are not checked: only its queue matters here.
        client.request(
            "POST",
            "/deployments/{id}/create_flow_run",
            path_params={"id": dep.id},
            json={"work_queue_name": "gpu", "enforce_parameter_schema": False},
        ).raise_for_status()

    prefect_io._call("release 1", release_1)
    assert set(prefect_io.read_routes(POOL)["gpu"].queues) == {"gpu@claude", "gpu"}

    keyed = _by_key(prefect_io.apply(_config()))

    kept = keyed[ObjectKind.WORK_QUEUE, "gpu"]
    assert kept.action is ChangeAction.KEPT
    assert kept.detail == "queue gpu kept: 1 runs left (old workers)"
    # An empty bare queue is retired: it stops being a route queue but is not deleted.
    assert keyed[ObjectKind.WORK_QUEUE, "default"].action is ChangeAction.RETIRE
    queues = _queues()
    assert "gpu" in queues
    assert prefect_io.parse_route_description(queues["default"].description) is None
    assert prefect_io.read_routes(POOL)["default"].queues == ("default@claude",)

    def take_run(client: SyncPrefectClient) -> None:
        for run in client.read_flow_runs():
            if run.work_queue_name == "gpu":
                client.delete_flow_run(run.id)

    prefect_io._call("take run", take_run)

    keyed = _by_key(prefect_io.apply(_config()))

    assert keyed[ObjectKind.WORK_QUEUE, "gpu"].action is ChangeAction.RETIRE
    # Still there (a worker started earlier still polls it), but no longer a route queue.
    assert prefect_io.parse_route_description(_queues()["gpu"].description) is None
    assert prefect_io.read_routes(POOL)["gpu"].queues == ("gpu@claude",)
    assert all(c.action is ChangeAction.UNCHANGED for c in prefect_io.apply(_config()))
