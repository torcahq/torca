"""``plan()`` with ticket queues: queue priority, queue share, then project share
(``docs/ticket-queues.md``)."""

from __future__ import annotations

import random
from collections import Counter
from dataclasses import replace
from typing import Any

from tests.unit.test_plan import INTERVAL, NOW, cand, host, pause, ref
from torca.contracts.hostreport import HostReport
from torca.plan import Candidate, Plan, PlanInputs, PlanQueue, plan

PRODUCT = PlanQueue(id="q_prod01", name="product", priority="normal")
INTERNAL = PlanQueue(id="q_int001", name="internal", priority="low")


def tickets(
    project: str, n: int, queue: PlanQueue, *, start: int = 0, priority: int = 50
) -> list[Candidate]:
    """``n`` tickets of ``project`` in ``queue``, ids ``<project>-<i>``, ages ``start + i``."""
    return [
        replace(
            cand(f"{project}-{i}", project=project, age_min=start + i, priority=priority),
            queue=queue.id,
        )
        for i in range(n)
    ]


def run(
    candidates: list[Candidate],
    queues: list[PlanQueue],
    *,
    hosts: list[HostReport] | None = None,
    cap: int = 100,
    **more: Any,
) -> Plan:
    more.setdefault("queue_shares", True)
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=[],
            pauses=more.pop("pauses", []),
            unstarted_by_route={},
            host_reports=hosts if hosts is not None else [host("h1", limit=4), host("h2", limit=4)],
            now=NOW,
            lookahead=0,
            max_claims_per_pass=cap,
            report_interval_s=INTERVAL,
            queues={q.id: q for q in queues},
            **more,
        )
    )


def counts(p: Plan) -> Counter[str]:
    return Counter(c.spec.project for c in p.selected)


WEIGHTS = {"A": 2, "B": 1, "C": 1, "D": 1, "E": 1}


def example() -> list[Candidate]:
    """Ready: A 10, B 3, C 1 in "product"; D 5, E 2 in "internal"; older tickets in internal."""
    return [
        *tickets("D", 5, INTERNAL, start=0),
        *tickets("E", 2, INTERNAL, start=10),
        *tickets("A", 10, PRODUCT, start=100),
        *tickets("B", 3, PRODUCT, start=200),
        *tickets("C", 1, PRODUCT, start=300),
    ]


def test_example_eight_slots_go_to_the_normal_queue() -> None:
    p = run(example(), [PRODUCT, INTERNAL], weights=WEIGHTS)
    assert counts(p) == Counter({"A": 5, "B": 2, "C": 1})
    assert p.waiting[ref("D-0")] == "behind queue product"
    assert p.waiting[ref("E-0")] == "behind queue product"
    assert p.queue_of[ref("D-0")] == "internal"
    assert p.queue_of[ref("A-0")] == "product"


def test_example_queue_limit_leaves_two_slots_to_the_low_queue_at_all_times() -> None:
    product = replace(PRODUCT, max_running=6)
    candidates = example()
    p = run(candidates, [product, INTERNAL], weights=WEIGHTS)
    assert sum(1 for c in p.selected if c.queue == product.id) == 6
    assert counts(p)["D"] == 1
    assert counts(p)["E"] == 1
    assert p.waiting[ref("A-9")] == "queue product is at its limit of 6"

    # Pass after pass, as jobs finish one at a time, "internal" keeps its two slots.
    running: list[Candidate] = list(p.selected)
    ready = [c for c in candidates if c not in p.selected]
    rng = random.Random(7)  # noqa: S311 - a fixed seed, not a secret
    for _ in range(12):
        running.pop(rng.randrange(len(running)))
        by_project = Counter(c.spec.project for c in running)
        by_queue = Counter(c.queue for c in running)
        by_pair = Counter((c.queue, c.spec.project) for c in running)
        used = len(running)
        p = run(
            ready,
            [product, INTERNAL],
            hosts=[
                host("h1", limit=4, used=min(4, used)),
                host("h2", limit=4, used=max(0, used - 4)),
            ],
            weights=WEIGHTS,
            running_by_project=dict(by_project),
            running_by_queue=dict(by_queue),
            running_by_queue_project=dict(by_pair),
        )
        running += p.selected
        ready = [c for c in ready if c not in p.selected]
        internal = sum(1 for c in running if c.queue == INTERNAL.id)
        if any(c.queue == product.id for c in ready):
            # While "product" has work, it holds 6 and "internal" the other two.
            assert internal == 2
        assert sum(1 for c in running if c.queue == product.id) <= 6
        assert len(running) == 8


def test_urgent_ticket_first_even_over_share_and_caps_hold() -> None:
    urgent = replace(cand("C-urgent", project="C", age_min=900, priority=95), queue=PRODUCT.id)
    low = replace(cand("D-urgent", project="D", age_min=0, priority=95), queue=INTERNAL.id)
    p = run(
        [*example(), urgent, low],
        [PRODUCT, INTERNAL],
        weights=WEIGHTS,
        urgent_priority=90,
        running_by_project={"C": 4},
        running_by_queue={PRODUCT.id: 4},
        running_by_queue_project={(PRODUCT.id, "C"): 4},
        hosts=[host("h1", limit=4), host("h2", limit=4, used=4)],
    )
    ids = [c.item.ref.id for c in p.selected]
    # Urgent tickets of every queue by queue priority, then the line order.
    assert ids[:2] == ["C-urgent", "D-urgent"]
    # A project cap still holds for an urgent ticket.
    capped = run(
        [*example(), urgent],
        [PRODUCT, INTERNAL],
        weights=WEIGHTS,
        urgent_priority=90,
        max_running={"C": 1},
        running_by_project={"C": 1},
    )
    assert ref("C-urgent") not in {c.item.ref for c in capped.selected}
    assert capped.waiting[ref("C-urgent")] == "fair share: project C at max_running 1"
    # So does a queue limit.
    limited = run(
        [*example(), urgent],
        [replace(PRODUCT, max_running=2)],
        weights=WEIGHTS,
        urgent_priority=90,
        running_by_queue={PRODUCT.id: 2},
    )
    assert limited.waiting[ref("C-urgent")] == "queue product is at its limit of 2"


def test_many_tickets_of_one_project_do_not_hide_another() -> None:
    candidates = tickets("E", 300, INTERNAL) + tickets("D", 3, INTERNAL, start=1000)
    p = run(candidates, [INTERNAL], hosts=[host(limit=6)])
    assert [c.spec.project for c in p.selected] == ["E", "D", "E", "D", "E", "D"]


def test_same_priority_queues_share_by_weight() -> None:
    heavy = PlanQueue(id="q_heavy1", name="heavy", weight=2)
    light = PlanQueue(id="q_light1", name="light", weight=1)
    candidates = tickets("L", 20, light) + tickets("H", 20, heavy, start=100)
    p = run(candidates, [heavy, light], hosts=[host(limit=9)])
    assert counts(p) == Counter({"H": 6, "L": 3})
    passed_over = [r for r in p.waiting.values() if r.startswith("behind queue")]
    assert passed_over


def test_high_queue_goes_first_but_never_keeps_a_machine_idle() -> None:
    high = PlanQueue(id="q_high01", name="urgent-work", priority="high")
    gpu = [
        replace(cand(f"G-{i}", project="G", route="gpu", age_min=i), queue=high.id)
        for i in range(3)
    ]
    normal = tickets("N", 3, PRODUCT, start=100)
    p = run(
        gpu + normal,
        [high, PRODUCT],
        hosts=[host("h1", routes=("default",), limit=2)],
    )
    # The high queue cannot use this machine (no gpu host): the normal one does.
    assert counts(p) == Counter({"N": 2})
    assert p.waiting[ref("G-0")] == "no host online for route gpu"


def test_paused_queue_starts_nothing_and_others_go_on() -> None:
    p = run(
        example(),
        [PRODUCT, INTERNAL],
        weights=WEIGHTS,
        pauses=[pause(f"queue:{PRODUCT.id}")],
    )
    assert counts(p) == Counter({"D": 5, "E": 2})
    assert p.waiting[ref("A-0")] == "paused: queue product until resumed"
    # Renamed: the pause holds the id, so it stays paused and shows the new name.
    renamed = replace(PRODUCT, name="apps")
    p = run(example(), [renamed, INTERNAL], weights=WEIGHTS, pauses=[pause(f"queue:{PRODUCT.id}")])
    assert not any(c.queue == PRODUCT.id for c in p.selected)
    assert p.waiting[ref("A-0")] == "paused: queue apps until resumed"


def test_queue_pause_holds_without_queue_shares_too() -> None:
    p = run(
        example(), [PRODUCT, INTERNAL], pauses=[pause(f"queue:{INTERNAL.id}")], queue_shares=False
    )
    assert sum(counts(p).values()) == 8
    assert "D" not in counts(p)
    assert "E" not in counts(p)
    assert p.waiting[ref("D-0")].startswith("paused: queue internal")


# ------------------------------------------------------------------------------ the upgrade case


def test_upgrade_queues_choose_as_without_queues() -> None:
    """With the queues of an upgrade (one per route, normal, weight 1, no limit) and the rule
    before queues, every pass chooses what the planner without queues chooses."""
    rng = random.Random(3200)  # noqa: S311 - a fixed seed, not a secret
    routes = ("default", "gpu", "big-mem")
    upgrade = {r: PlanQueue(id=f"q_{r[:3]}000", name=r) for r in routes}
    projects = ("api", "web", "ml", "docs")
    for _ in range(200):
        candidates: list[Candidate] = []
        for i in range(rng.randrange(1, 40)):
            project = rng.choice(projects)
            route = rng.choice(routes)
            c = cand(
                f"t{i}",
                project=project,
                route=route,
                age_min=rng.randrange(500),
                priority=rng.choice((10, 50, 50, 50, 80, 95)),
            )
            candidates.append(c)
        hosts = [
            host(
                f"h{n}",
                routes=tuple(rng.sample(routes, rng.randrange(1, 4))),
                limit=rng.randrange(1, 5),
                used=rng.randrange(0, 2),
            )
            for n in range(rng.randrange(1, 4))
        ]
        running = {p: rng.randrange(0, 3) for p in projects}
        fair: dict[str, Any] = {
            "candidates": candidates,
            "unmatched": [],
            "pauses": [],
            "unstarted_by_route": {r: rng.randrange(0, 2) for r in routes},
            "host_reports": hosts,
            "now": NOW,
            "lookahead": rng.randrange(0, 3),
            "max_claims_per_pass": rng.randrange(1, 20),
            "report_interval_s": INTERVAL,
            "running_by_project": running,
            "weights": {p: rng.randrange(1, 4) for p in projects} if rng.random() < 0.8 else {},
            "max_running": {p: rng.choice((None, 1, 3)) for p in projects},
            "urgent_priority": rng.choice((None, 90)),
        }
        before = plan(PlanInputs(**fair))
        queued = [replace(c, queue=upgrade[c.spec.route].id) for c in candidates]
        after = plan(
            PlanInputs(
                **{**fair, "candidates": queued},
                queues={q.id: q for q in upgrade.values()},
                running_by_queue={q.id: rng.randrange(0, 4) for q in upgrade.values()},
                queue_shares=False,
            )
        )
        assert [c.item.ref for c in after.selected] == [c.item.ref for c in before.selected]
        assert [c.spec for c in after.selected] == [c.spec for c in before.selected]
        assert after.waiting == before.waiting
