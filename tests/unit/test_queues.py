"""Work queue names ``<route>@<runner>`` (docs/queues.md)."""

from __future__ import annotations

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest

from torca import prefect_io
from torca.config.schema import TorcaConfig
from torca.host.watchkeeper import bare_queues, worker_queues
from torca.prefect_io import RouteInfo


def test_queue_for_route_at_runner() -> None:
    assert prefect_io.queue_for("gpu", "codex") == "gpu@codex"
    assert prefect_io.queue_for("default", "claude") == "default@claude"


def test_parse_queue() -> None:
    assert prefect_io.parse_queue("gpu@codex") == ("gpu", "codex")
    assert prefect_io.parse_queue("gpu") == ("gpu", None)  # a Release 1 queue
    for route, runner in [("default", "claude"), ("big-mem", "gemini_2")]:
        assert prefect_io.parse_queue(prefect_io.queue_for(route, runner)) == (route, runner)


def test_worker_queues_route_by_runner_then_bare() -> None:
    queues = worker_queues(["gpu", "default"], ["claude", "codex"], bare={"default"})
    assert queues == ["gpu@claude", "gpu@codex", "default@claude", "default@codex", "default"]
    assert worker_queues(["gpu"], []) == []


def test_read_routes_merges_runner_queues() -> None:
    infos = [
        RouteInfo("gpu", ("gpu",), 1, ("gpu",)),
        RouteInfo("gpu", ("gpu",), 1, ("gpu@codex",)),
        RouteInfo("gpu", ("gpu",), 1, ("gpu@claude",)),
        RouteInfo("default", (), 10, ("default@claude",)),
    ]
    routes = prefect_io._merge_routes(infos)
    assert list(routes) == ["gpu", "default"]
    assert routes["gpu"].queues == ("gpu@claude", "gpu@codex", "gpu")
    assert bare_queues(routes) == {"gpu"}


def test_route_name_with_at_rejected() -> None:
    # `a@b@claude` would read back as route `a`, runner `b@claude`.
    with pytest.raises(ValueError, match="route names cannot contain '@'"):
        prefect_io.queue_for("a@b", "claude")
    cfg = TorcaConfig.model_validate(
        {"bridge": {"installation": "inst01"}, "routes": {"default": {}, "a@b": {}}}
    )
    with pytest.raises(ValueError, match="route names cannot contain '@': a@b"):
        prefect_io._desired(cfg, None)


class _RetireClient:
    """The client calls :func:`prefect_io._retire_empty_queues` makes, recorded."""

    def __init__(self, waiting: dict[str, int]) -> None:
        self.waiting = waiting
        self.updated: dict[str, str] = {}
        self.deleted: list[str] = []

    def read_work_pool(self, pool: str) -> Any:
        return SimpleNamespace(default_queue_id="id-default")

    def count_flow_runs(self, **kwargs: Any) -> int:
        (queue,) = kwargs["flow_run_filter"].work_queue_name.any_
        return self.waiting.get(queue, 0)

    def read_work_queue_by_name(self, name: str, work_pool_name: str) -> Any:
        return SimpleNamespace(id=f"id-{name}", name=name)

    def update_work_queue(self, queue_id: str, **fields: Any) -> None:
        self.updated[queue_id] = fields["description"]

    def delete_work_queue_by_id(self, queue_id: str) -> None:
        self.deleted.append(queue_id)


def test_empty_bare_queue_retired_not_deleted(monkeypatch: pytest.MonkeyPatch) -> None:
    """A worker started while a bare queue existed still names it in every poll; Prefect
    refuses the whole poll if it is missing. So apply only clears its route description."""
    client = _RetireClient(waiting={"busy": 2})

    def call(op: str, fn: Callable[[Any], Any], budget_s: float | None = None) -> Any:
        return fn(client)

    monkeypatch.setattr(prefect_io, "_call", call)
    kept = prefect_io._retire_empty_queues("pool", ["gpu", "default", "busy"])

    assert kept == ["busy"]
    assert client.deleted == []
    assert set(client.updated) == {"id-gpu", "id-default"}
    assert prefect_io.parse_route_description(client.updated["id-gpu"]) is None
    assert client.updated["id-default"] == "The work pool's default queue."
