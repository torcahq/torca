"""``plan()``: routes served by the same hosts share their free slots and the look-ahead."""

from __future__ import annotations

import itertools
import random
from dataclasses import replace
from typing import Any

import pytest

from tests.unit.test_plan import INTERVAL, NOW, cand, host, ref
from torca.contracts.hostreport import HostReport
from torca.plan import Candidate, Plan, PlanInputs, PlanQueue, plan

FAIR = {"web": 1, "api": 1}


def run(candidates: list[Candidate], hosts: list[HostReport], **kw: Any) -> Plan:
    shares = kw.pop("weights", None)
    if shares:  # a queue of its own for each project, as the upgrade makes them
        kw["queues"] = {
            f"q_{n}": PlanQueue(id=f"q_{n}", name=n, weight=w) for n, w in shares.items()
        }
        candidates = [replace(c, queue=f"q_{c.spec.project}") for c in candidates]
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=[],
            pauses=[],
            unstarted_by_route=kw.pop("unstarted_by_route", {}),
            host_reports=hosts,
            now=NOW,
            lookahead=kw.pop("lookahead", 0),
            max_claims_per_pass=100,
            report_interval_s=INTERVAL,
            **kw,
        )
    )


def ids(p: Plan) -> list[str]:
    return [c.item.ref.id for c in p.selected]


def two_routes() -> tuple[list[Candidate], list[HostReport]]:
    """web tickets on route x, api tickets on route y; both routes on h1 (2 free) and h2 (1)."""
    web = [cand(f"w{i}", route="x", project="web", priority=60, age_min=i) for i in range(4)]
    api = [cand(f"a{i}", route="y", project="api", age_min=i) for i in range(4)]
    hosts = [host("h1", routes=("x", "y"), limit=2), host("h2", routes=("x", "y"), limit=1)]
    return web + api, hosts


def test_shared_hosts_count_free_slots_once() -> None:
    cs, hosts = two_routes()
    got = run(cs, hosts, weights=FAIR)
    assert ids(got) == ["w0", "a0", "w1"]
    assert got.waiting[ref("a1")] == "look-ahead full"


def test_shared_hosts_share_the_lookahead() -> None:
    cs, hosts = two_routes()
    got = run(cs, hosts, weights=FAIR, lookahead=2)
    assert ids(got) == ["w0", "a0", "w1", "a1", "w2"]


def test_behind_counts_runs_of_other_routes_on_the_same_hosts() -> None:
    cs, hosts = two_routes()
    got = run(cs, hosts, weights=FAIR)
    # w2 comes before a1 in priority order, but api was behind and took the shared slot.
    assert got.waiting[ref("w2")] == "behind queue api"


@pytest.mark.parametrize("first", ["x", "y"])
def test_no_slot_is_stranded(first: str) -> None:
    # A serves x and y, B only x; one slot each. Whichever comes first, both start.
    hosts = [host("A", routes=("x", "y"), limit=1), host("B", routes=("x",), limit=1)]
    second = "y" if first == "x" else "x"
    cs = [
        cand("1", route=first, priority=90),
        cand("2", route=second, priority=80),
        cand("3", route="x", priority=70),
    ]
    got = run(cs, hosts)
    assert ids(got) == ["1", "2"]
    assert got.waiting == {ref("3"): "look-ahead full"}


def test_disjoint_routes_keep_their_own_lookahead() -> None:
    hosts = [host("h1", routes=("x",), limit=1), host("h2", routes=("y",), limit=1)]
    cs = [cand(f"x{i}", route="x") for i in range(3)] + [cand(f"y{i}", route="y") for i in range(3)]
    got = run(cs, hosts, lookahead=1)
    assert ids(got) == ["x0", "x1", "y0", "y1"]


def test_unstarted_runs_take_slots_of_other_routes_once() -> None:
    hosts = [host("h1", routes=("x", "y"), limit=2)]
    cs = [cand("y0", route="y"), cand("y1", route="y", age_min=1)]
    # The same unstarted run of x, in both maps: it holds one slot, not two.
    got = run(
        cs,
        hosts,
        unstarted_by_route={"x": 1},
        unstarted_by_queue={("x", "claude"): 1},
    )
    assert ids(got) == ["y0"]
    assert got.waiting[ref("y1")] == "look-ahead full"


def test_unstarted_runs_without_runner_tag_count_for_the_route() -> None:
    hosts = [host("h1", routes=("x", "y"), limit=2)]
    cs = [cand("y0", route="y"), cand("y1", route="y", age_min=1)]
    got = run(cs, hosts, unstarted_by_route={"x": 2}, unstarted_by_queue={("x", "claude"): 1})
    assert ids(got) == []


def test_unstarted_runs_on_their_hosts_only() -> None:
    # x's unstarted run can only use h1; y on h2 is not affected.
    hosts = [host("h1", routes=("x", "y"), limit=1), host("h2", routes=("y",), limit=1)]
    cs = [cand("y0", route="y"), cand("y1", route="y", age_min=1)]
    got = run(cs, hosts, unstarted_by_route={"x": 1}, unstarted_by_queue={("x", "claude"): 1})
    assert ids(got) == ["y0"]


def test_runner_logged_in_on_one_host_only() -> None:
    hosts = [
        host("A", routes=("x", "y"), limit=1, runners={"claude": True}),
        host("B", routes=("x", "y"), limit=1, runners={"codex": True}),
    ]
    cs = [
        cand("1", route="x", runner="claude", priority=90),
        cand("2", route="y", runner="claude", priority=80),
        cand("3", route="y", runner="codex", priority=70),
    ]
    got = run(cs, hosts)
    assert ids(got) == ["1", "3"]
    assert got.waiting[ref("2")] == "no free machine for runner claude on route y"


@pytest.mark.parametrize("first", ["x", "y"])
def test_runner_hosts_across_routes(first: str) -> None:
    # x@claude can only use A; y@codex too (B does not list y), so only one of them starts,
    # although the routes alone would fit (x on B, y on A).
    hosts = [
        host("A", routes=("x", "y"), limit=1, runners={"claude": True, "codex": True}),
        host("B", routes=("x",), limit=1, runners={"codex": True}),
    ]
    runner = {"x": "claude", "y": "codex"}
    second = "y" if first == "x" else "x"
    cs = [
        cand("1", route=first, runner=runner[first], priority=90),
        cand("2", route=second, runner=runner[second], priority=80),
    ]
    got = run(cs, hosts)
    assert ids(got) == ["1"]
    # B is free and lists x (with another runner), but no host but A lists y.
    want = "no free machine for runner claude on route x" if second == "x" else "look-ahead full"
    assert got.waiting[ref("2")] == want


def _placeable(runs: list[tuple[str, str]], hosts: list[HostReport], lookahead: int) -> bool:
    """Brute force: every run gets a host that lists its route and has its runner logged in,
    or the look-ahead (one pool per group of routes sharing hosts; here all hosts share)."""
    free = [h.slots.limit - h.slots.used for h in hosts] + [lookahead]
    options = [
        [
            i
            for i, h in enumerate(hosts)
            if route in h.routes and h.runners.get(runner) and h.runners[runner].authenticated
        ]
        + [len(hosts)]
        for route, runner in runs
    ]
    for choice in itertools.product(*options):
        if all(choice.count(i) <= f for i, f in enumerate(free)):
            return True
    return False


@pytest.mark.parametrize("seed", range(60))
def test_selection_is_placeable_and_maximal(seed: int) -> None:
    rng = random.Random(seed)  # noqa: S311
    routes, runners = ["x", "y", "z"], ["claude", "codex"]
    hosts = [
        host(
            f"h{i}",
            routes=("x", *rng.sample(routes, 2)),  # all hosts share x: one look-ahead pool
            limit=rng.randrange(3),
            runners={r: rng.random() < 0.7 for r in runners},
        )
        for i in range(3)
    ]
    lookahead = rng.randrange(2)
    cs = [
        cand(str(i), route=rng.choice(routes), runner=rng.choice(runners), age_min=i)
        for i in range(6)
    ]
    got = run(cs, hosts, lookahead=lookahead)
    chosen = [(c.spec.route, c.spec.runner.name) for c in got.selected]
    assert _placeable(chosen, hosts, lookahead)
    for c in cs:
        why = got.waiting.get(c.item.ref, "")
        if why == "look-ahead full" or why.startswith("no free machine"):
            assert not _placeable([*chosen, (c.spec.route, c.spec.runner.name)], hosts, lookahead)
