"""``plan()``: priority order, capacity per route, pauses and reasons (SPEC §8.4)."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from torca.config.schema import LandingConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.landing import InflightItem
from torca.model import Pause, PauseReason, WorkItem
from torca.plan import Candidate, Plan, PlanInputs, plan
from torca.store import QuotaWindowRow

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
T0 = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
INTERVAL = 30.0


def item(id_: str, priority: int = 50, age_min: int = 0, project: str = "web") -> WorkItem:
    created = T0 + timedelta(minutes=age_min)
    return WorkItem(
        ref=ItemRef(tracker="tickets", id=id_),
        project=project,
        title=f"t {id_}",
        priority=priority,
        created_at=created,
        updated_at=created,
    )


def cand(
    id_: str,
    *,
    priority: int = 50,
    age_min: int = 0,
    route: str = "default",
    runner: str = "claude",
    project: str = "web",
    touches: tuple[str, ...] = (),
    repo: str = "example-org/app",
    base: str = "main",
) -> Candidate:
    spec = JobSpec.model_validate(
        {
            "installation": "inst",
            "job_key": f"torca:inst:tickets:{id_}:r1",
            "item": {"tracker": "tickets", "id": id_, "title": "t"},
            "run": 1,
            "project": project,
            "route": route,
            "repo": {
                "url": "https://example.invalid/r.git",
                "base_branch": base,
                "slug": repo,
            },
            "branch": f"torca/{id_}",
            "prompt": "p",
            "runner": {"name": runner, "type": "fake", "limits": {"timeout_s": 60}},
            "publish": {"publisher": "github"},
        }
    )
    it = item(id_, priority, age_min, project).model_copy(update={"touches": list(touches)})
    return Candidate(it, spec)


def host(
    name: str = "h1",
    *,
    routes: tuple[str, ...] = ("default",),
    limit: int = 2,
    used: int = 0,
    runners: dict[str, bool] | None = None,
    age_s: float = 0,
    accepting: bool = True,
) -> HostReport:
    runners = {"claude": True} if runners is None else runners
    return HostReport(
        host=name,
        ts=NOW - timedelta(seconds=age_s),
        accepting=accepting,
        routes=list(routes),
        slots=SlotInfo(limit=limit, used=used),
        runners={
            n: RunnerStatus(type="fake", available=True, authenticated=ok)
            for n, ok in runners.items()
        },
    )


def pause(scope: str, until: datetime | None = None) -> Pause:
    return Pause(
        scope=scope,
        reason=PauseReason.MANUAL,
        since=NOW - timedelta(hours=1),
        until=until,
        set_by="test",
    )


def run(
    candidates: list[Candidate],
    *,
    hosts: list[HostReport] | None = None,
    unmatched: list[WorkItem] | None = None,
    pauses: list[Pause] | None = None,
    unstarted: dict[str, int] | None = None,
    lookahead: int = 0,
    cap: int = 100,
    inflight: list[InflightItem] | None = None,
    landing: dict[str, LandingConfig] | None = None,
) -> Plan:
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=unmatched or [],
            pauses=pauses or [],
            unstarted_by_route=unstarted or {},
            host_reports=[host()] if hosts is None else hosts,
            now=NOW,
            lookahead=lookahead,
            max_claims_per_pass=cap,
            report_interval_s=INTERVAL,
            inflight=inflight or [],
            landing=landing or {},
        )
    )


def ref(id_: str) -> ItemRef:
    return ItemRef(tracker="tickets", id=id_)


UNTIL = NOW + timedelta(hours=2)

REASON_CASES: list[tuple[str, dict[str, Any], str | None]] = [
    ("selected", {}, None),
    ("paused all", {"pauses": [pause("all", UNTIL)]}, f"paused: all until {UNTIL.isoformat()}"),
    (
        "paused project",
        {"pauses": [pause("project:web", UNTIL)]},
        f"paused: project:web until {UNTIL.isoformat()}",
    ),
    (
        "paused runner",
        {"pauses": [pause("runner:claude", UNTIL)]},
        f"paused: runner:claude until {UNTIL.isoformat()}",
    ),
    ("paused until resumed", {"pauses": [pause("all")]}, "paused: all until resumed"),
    ("no host", {"hosts": []}, "no host online for route default"),
    (
        "other route only",
        {"hosts": [host(routes=("gpu",))]},
        "no host online for route default",
    ),
    (
        "logged out",
        {"hosts": [host(runners={"claude": False})]},
        "runner claude logged out on every host for route default",
    ),
    ("look-ahead full", {"hosts": [host(used=2)], "lookahead": 0}, "look-ahead full"),
    ("max claims", {"cap": 0}, "max claims per pass"),
]


@pytest.mark.parametrize(("name", "kw", "reason"), REASON_CASES, ids=[c[0] for c in REASON_CASES])
def test_plan_reasons(name: str, kw: dict[str, Any], reason: str | None) -> None:
    c = cand("a")
    result = run([c], **kw)
    if reason is None:
        assert result.selected == [c]
        assert result.waiting == {}
    else:
        assert result.selected == []
        assert result.waiting == {ref("a"): reason}


def test_plan_reason_no_project_matches() -> None:
    result = run([], unmatched=[item("u")])
    assert result.selected == []
    assert result.waiting == {ref("u"): "no project matches"}


def test_expired_and_inactive_pauses_do_not_apply() -> None:
    expired = pause("all", NOW - timedelta(minutes=1))
    other = pause("project:api", UNTIL)
    result = run([cand("a")], pauses=[expired, other, pause("host:h1", UNTIL)])
    assert [c.item.ref.id for c in result.selected] == ["a"]


def test_priority_then_created_then_id() -> None:
    cs = [
        cand("d", priority=50, age_min=5),
        cand("c", priority=50, age_min=1),
        cand("b", priority=50, age_min=1),
        cand("z", priority=90, age_min=9),
        cand("lo", priority=10, age_min=0),
    ]
    result = run(cs, hosts=[host(limit=10)])
    assert [c.item.ref.id for c in result.selected] == ["z", "b", "c", "d", "lo"]


# (limit, used, lookahead, unstarted, cap, n candidates, expected selected)
CAPACITY_CASES = [
    (2, 0, 0, 0, 100, 5, 2),
    (2, 1, 0, 0, 100, 5, 1),
    (2, 0, 3, 0, 100, 10, 5),
    (2, 0, 3, 4, 100, 10, 1),
    (2, 0, 1, 9, 100, 10, 0),
    (4, 0, 0, 0, 3, 10, 3),
    (4, 0, 2, 0, 1, 10, 1),
    (0, 0, 2, 0, 100, 5, 2),
]


@pytest.mark.parametrize(
    ("limit", "used", "look", "unstarted", "cap", "n", "expected"), CAPACITY_CASES
)
def test_capacity_and_claim_caps(
    limit: int, used: int, look: int, unstarted: int, cap: int, n: int, expected: int
) -> None:
    cs = [cand(f"t{i:02d}") for i in range(n)]
    paused = cand("paused", priority=100, project="api")
    result = run(
        [*cs, paused],
        hosts=[host(limit=limit, used=used)],
        unstarted={"default": unstarted},
        lookahead=look,
        cap=cap,
        pauses=[pause("project:api", UNTIL)],
    )
    assert len(result.selected) == expected
    assert paused not in result.selected
    assert result.waiting[ref("paused")].startswith("paused: project:api")


def test_capacity_is_per_route() -> None:
    # h1's one slot serves a or b, not both: 3 slots in all.
    hosts = [host(routes=("a", "b"), limit=1), host("h2", routes=("b",), limit=2)]
    cs = [cand(f"a{i}", route="a") for i in range(3)] + [cand(f"b{i}", route="b") for i in range(5)]
    result = run(cs, hosts=hosts)
    by_route = [c.spec.route for c in result.selected]
    assert by_route.count("a") == 1
    assert by_route.count("b") == 2


def test_stale_host_report_means_no_capacity() -> None:
    fresh = run([cand("a")], hosts=[host(age_s=3 * INTERVAL)])
    assert len(fresh.selected) == 1
    stale = run([cand("a")], hosts=[host(age_s=3 * INTERVAL + 1)], lookahead=5)
    assert stale.selected == []
    assert stale.waiting == {ref("a"): "no host online for route default"}
    not_accepting = run([cand("a")], hosts=[host(accepting=False)], lookahead=5)
    assert not_accepting.waiting == {ref("a"): "no host online for route default"}


def test_runner_must_be_authenticated_on_a_host_with_the_route() -> None:
    hosts = [host("h1", runners={"claude": False}), host("h2", routes=("gpu",))]
    assert run([cand("a")], hosts=hosts).waiting == {
        ref("a"): "runner claude logged out on every host for route default"
    }
    hosts = [host("h1", runners={"claude": False}), host("h2")]
    assert len(run([cand("a")], hosts=hosts).selected) == 1


def _random_inputs(seed: int) -> tuple[list[Candidate], dict[str, Any]]:
    rng = random.Random(seed)  # noqa: S311
    routes = ["default", "gpu", "mac"]
    cs = [
        cand(
            f"t{i:02d}",
            priority=rng.choice([10, 50, 90]),
            age_min=rng.randrange(5),
            route=rng.choice(routes),
            runner=rng.choice(["claude", "codex"]),
            project=rng.choice(["web", "api"]),
        )
        for i in range(rng.randrange(1, 15))
    ]
    hosts = [
        host(
            f"h{i}",
            routes=tuple(rng.sample(routes, rng.randrange(1, 3))),
            limit=rng.randrange(4),
            used=rng.randrange(3),
            runners={"claude": rng.random() < 0.7, "codex": rng.random() < 0.3},
            age_s=rng.choice([0, 10, 200]),
        )
        for i in range(rng.randrange(3))
    ]
    kw: dict[str, Any] = {
        "hosts": hosts,
        "pauses": [pause("project:api", UNTIL)] if rng.random() < 0.5 else [],
        "unstarted": {"default": rng.randrange(3)},
        "lookahead": rng.randrange(3),
        "cap": rng.randrange(1, 6),
    }
    return cs, kw


@pytest.mark.parametrize("seed", range(40))
def test_every_item_selected_or_one_reason(seed: int) -> None:
    cs, kw = _random_inputs(seed)
    unmatched = [item("u1"), item("u2")]
    result = run(cs, unmatched=unmatched, **kw)
    ids = {c.item.ref for c in cs} | {u.ref for u in unmatched}
    selected = {c.item.ref for c in result.selected}
    assert len(selected) == len(result.selected)
    assert selected | set(result.waiting) == ids
    assert not selected & set(result.waiting)
    assert all(result.waiting.values())
    assert len(result.selected) <= kw["cap"]
    assert all(c.spec.project != "api" for c in result.selected) or not kw["pauses"]


@pytest.mark.parametrize("seed", range(10))
def test_plan_deterministic(seed: int) -> None:
    cs, kw = _random_inputs(seed)
    first = run(cs, **kw)
    shuffled = list(cs)
    random.Random(seed + 1).shuffle(shuffled)  # noqa: S311
    for again in (run(cs, **kw), run(shuffled, **kw)):
        assert [c.item.ref for c in again.selected] == [c.item.ref for c in first.selected]
        assert again.waiting == first.waiting


# ---------------------------------------------------------------------------- quota reserve

RESETS = NOW + timedelta(hours=3)


def window(
    used: float, *, name: str = "five_hour", account: str = "claude", resets: datetime | None = None
) -> QuotaWindowRow:
    return QuotaWindowRow(
        account=account,
        window=name,
        utilization=used,
        resets_at=RESETS if resets is None else resets,
        seen_at=NOW - timedelta(minutes=10),
    )


def run_reserve(
    candidates: list[Candidate], reserve: float | None, windows: list[QuotaWindowRow]
) -> Plan:
    return plan(
        PlanInputs(
            candidates=candidates,
            unmatched=[],
            pauses=[],
            unstarted_by_route={},
            host_reports=[host(runners={"claude": True, "other": True})],
            now=NOW,
            lookahead=0,
            max_claims_per_pass=100,
            report_interval_s=INTERVAL,
            quota_reserve=reserve,
            quota_windows=windows,
        )
    )


def test_reserve_blocks_new_jobs() -> None:
    a, b = cand("a"), cand("b", runner="other")
    result = run_reserve([a, b], 0.8, [window(0.85), window(0.1, name="seven_day")])
    assert result.selected == [b]
    assert result.waiting[ref("a")].startswith("quota reserve: claude five_hour")

    # Below the reserve, nothing waits.
    assert run_reserve([a], 0.8, [window(0.79)]).selected == [a]


def test_reserve_lifts_after_reset() -> None:
    a = cand("a")
    passed = window(0.95, resets=NOW - timedelta(seconds=1))
    assert run_reserve([a], 0.8, [passed]).selected == [a]
    assert run_reserve([a], 0.8, [window(0.95, resets=NOW)]).selected == [a]


def test_reserve_off_by_default() -> None:
    a = cand("a")
    assert run_reserve([a], None, [window(1.0)]).selected == [a]
    assert run([a]).selected == [a]


def test_reserve_reason_text() -> None:
    later = NOW + timedelta(days=2)
    windows = [window(0.85), window(0.9, name="seven_day", resets=later)]
    result = run_reserve([cand("a")], 0.8, windows)
    assert result.waiting[ref("a")] == (
        f"quota reserve: claude seven_day 90% >= 80% until {later.isoformat()}"
    )
    one = run_reserve([cand("a")], 0.8, [window(0.85)])
    assert one.waiting[ref("a")] == (
        f"quota reserve: claude five_hour 85% >= 80% until {RESETS.isoformat()}"
    )


def test_pause_reason_wins_over_reserve() -> None:
    result = plan(
        PlanInputs(
            candidates=[cand("a")],
            unmatched=[],
            pauses=[pause("all", UNTIL)],
            unstarted_by_route={},
            host_reports=[host()],
            now=NOW,
            lookahead=0,
            max_claims_per_pass=100,
            report_interval_s=INTERVAL,
            quota_reserve=0.5,
            quota_windows=[window(0.9)],
        )
    )
    assert result.waiting[ref("a")].startswith("paused: all")


# ------------------------------------------------------------------------------- overlap holds


def test_overlap_with_running_ticket_waits() -> None:
    running = InflightItem("7", "example-org/app", ("docs/x.md", "src/app/"))
    p = run(
        [cand("a", touches=("src/app/x.py",)), cand("b", touches=("src/other.py",))],
        inflight=[running],
    )
    assert [c.item.ref.id for c in p.selected] == ["b"]
    assert p.waiting[ItemRef(tracker="tickets", id="a")] == "overlaps ticket 7: src/app/x.py"


def test_overlap_within_pass_takes_first() -> None:
    p = run(
        [
            cand("late", age_min=5, touches=("src/app/x.py",)),
            cand("first", age_min=0, touches=("src/app/",)),
        ]
    )
    assert [c.item.ref.id for c in p.selected] == ["first"]
    assert p.waiting[ItemRef(tracker="tickets", id="late")] == (
        "overlaps ticket first: src/app/x.py"
    )


def test_no_touches_never_held() -> None:
    running = InflightItem("7", "example-org/app", ("src/",))
    p = run([cand("a"), cand("b")], inflight=[running])
    assert [c.item.ref.id for c in p.selected] == ["a", "b"]
    assert p.waiting == {}


def test_other_repo_never_overlaps() -> None:
    running = InflightItem("7", "example-org/lib", ("src/app/x.py",))
    p = run(
        [
            cand("a", touches=("src/app/x.py",)),
            cand("b", age_min=1, touches=("src/app/x.py",), repo="example-org/other"),
        ],
        inflight=[running],
    )
    assert [c.item.ref.id for c in p.selected] == ["a", "b"]


def test_same_touches_on_different_bases_run_together() -> None:
    p = run(
        [
            cand("a", touches=("src/app/x.py",), base="main"),
            cand("b", age_min=1, touches=("src/app/x.py",), base="release/2"),
        ]
    )
    assert [c.item.ref.id for c in p.selected] == ["a", "b"]
    assert p.waiting == {}


def test_same_touches_on_the_same_base_do_not() -> None:
    p = run(
        [
            cand("a", touches=("src/app/x.py",), base="release/2"),
            cand("b", age_min=1, touches=("src/app/x.py",), base="release/2"),
        ]
    )
    assert [c.item.ref.id for c in p.selected] == ["a"]


def test_a_ticket_in_flight_holds_only_its_own_base() -> None:
    running = InflightItem("7", "example-org/app", ("src/app/x.py",), base="release/2")
    p = run(
        [
            cand("a", touches=("src/app/x.py",), base="main"),
            cand("b", age_min=1, touches=("src/app/x.py",), base="release/2"),
        ],
        inflight=[running],
    )
    assert [c.item.ref.id for c in p.selected] == ["a"]
    assert p.waiting[ItemRef(tracker="tickets", id="b")] == "overlaps ticket 7: src/app/x.py"


def test_hold_disabled_by_config() -> None:
    running = InflightItem("7", "example-org/app", ("src/app/x.py",))
    cands = [cand("a", touches=("src/app/x.py",)), cand("b", age_min=1, touches=("src/app/",))]
    off = run(cands, inflight=[running], landing={"web": LandingConfig(hold_on_overlap=False)})
    assert [c.item.ref.id for c in off.selected] == ["a", "b"]
    shared = run(cands, inflight=[running], landing={"web": LandingConfig(shared=["src/app/"])})
    assert [c.item.ref.id for c in shared.selected] == ["a", "b"]


def test_pause_reason_wins_over_overlap() -> None:
    running = InflightItem("7", "example-org/app", ("src/app/x.py",))
    p = run([cand("a", touches=("src/app/x.py",))], inflight=[running], pauses=[pause("all")])
    assert p.waiting[ItemRef(tracker="tickets", id="a")].startswith("paused: all")
