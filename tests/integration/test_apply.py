"""``prefect_io.apply()`` and ``read_routes()`` against a real Prefect server (SPEC §8.1, R31)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from torca import prefect_io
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
        (ObjectKind.WORK_QUEUE, "default"),
        (ObjectKind.WORK_QUEUE, "gpu"),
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
    assert set(queues) == {"default", "gpu"}  # no `control` queue (R31, O5)
    assert queues["gpu"].priority == 1
    assert queues["default"].priority == 10
    dep = got["deployment"]
    assert got["flow"].name == "job"
    assert dep.entrypoint == prefect_io.JOB_ENTRYPOINT == "torca.flows.job:job"
    assert dep.work_pool_name == POOL
    assert dep.work_queue_name == "default"
    assert dep.pull_steps in (None, [])
    assert not dep.schedules
    assert set(dep.parameter_openapi_schema["properties"]) == {"spec"}

    pauses = PausesEnvelope.model_validate(prefect_io.read_variable(prefect_io.PAUSES_VARIABLE))
    assert pauses.installation == INSTALLATION
    assert pauses.pauses == []
    assert prefect_io.read_variable(prefect_io.INSTALL_VARIABLE) == {
        "installation": INSTALLATION,
        "contract_major": CONTRACT_MAJOR,
        "min_worker_version": prefect_io.MIN_WORKER_VERSION,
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

    assert keyed[ObjectKind.WORK_QUEUE, "default"].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.WORK_QUEUE, "gpu"].action is ChangeAction.UPDATE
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

    assert keyed[ObjectKind.WORK_QUEUE, "default"].action is ChangeAction.UPDATE
    assert keyed[ObjectKind.WORK_QUEUE, "cpu"].action is ChangeAction.CREATE
    assert keyed[ObjectKind.WORK_QUEUE, "gpu"].action is ChangeAction.REMOVED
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

    removed = keyed[ObjectKind.WORK_QUEUE, "gpu"]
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
