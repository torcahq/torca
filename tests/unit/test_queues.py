"""Work queue names ``<route>@<runner>`` (docs/queues.md)."""

from __future__ import annotations

from torca import prefect_io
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
