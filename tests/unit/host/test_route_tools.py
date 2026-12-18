"""``[routes.<r>] tools``: a worker says which commands it lacks, and keeps taking work."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.unit.host.test_watchkeeper import Checks, FakeClock, Spawner, make
from torca import prefect_io
from torca.config.schema import RouteConfig
from torca.host.checks import accepting, route_tools
from torca.prefect_io import RouteInfo
from torca.testing.fake_prefect_io import FakePrefectIO


@pytest.fixture
def bin_dir(tmp_path: Path) -> Path:
    folder = tmp_path / "bin"
    folder.mkdir()
    tool = folder / "present-tool"
    tool.write_text("#!/bin/sh\n")
    tool.chmod(0o755)
    return folder


def test_no_tools_named_means_no_check() -> None:
    assert RouteConfig().tools == []
    assert route_tools({}) is None
    assert route_tools({"web": ()}) is None


def test_missing_tools_warn_per_route(bin_dir: Path) -> None:
    tools = {"web": ("present-tool", "gone-a"), "api": ("gone-b", "gone-a"), "x": ()}
    check = route_tools(tools, str(bin_dir))
    assert check is not None
    assert (check.ok, check.hard) == (False, False)
    assert check.detail == "missing: gone-a (route web); gone-b, gone-a (route api)"
    assert accepting([check])


def test_all_tools_present(bin_dir: Path) -> None:
    check = route_tools({"web": ("present-tool",)}, str(bin_dir))
    assert check is not None
    assert check.ok
    assert check.detail == "present: present-tool"


def test_description_round_trip_and_unchanged_without_tools() -> None:
    plain = prefect_io.route_description(["web"])
    assert plain == '{"torca_route":{"requires":["web"]}}'
    assert prefect_io.parse_route_tools(plain) == ()
    described = prefect_io.route_description(["web"], ["bun", "node"])
    assert prefect_io.parse_route_description(described) == ("web",)
    assert prefect_io.parse_route_tools(described) == ("bun", "node")
    for other in (None, "", "by hand", '{"torca_route":{"requires":[],"tools":"bun"}}'):
        assert prefect_io.parse_route_tools(other) == ()


def test_host_report_names_missing_tools_of_its_own_routes(tmp_path: Path, bin_dir: Path) -> None:
    keeper = make(
        tmp_path,
        FakePrefectIO(installation="a1b2"),
        FakeClock(),
        Spawner(),
        Checks(),
        [],
        environ={"PATH": str(bin_dir)},
    )
    routes = {
        "default": RouteInfo("default", (), tools=("present-tool", "gone-a")),
        "special": RouteInfo("special", ("special",), tools=("gone-b",)),
    }
    keeper._read_routes = lambda: routes
    keeper.compute_routes()
    assert keeper.check()  # still healthy
    guard = next(g for g in keeper.build_report().guards if g.name == "tools")
    assert (guard.ok, guard.detail) == (False, "missing: gone-a (route default)")
