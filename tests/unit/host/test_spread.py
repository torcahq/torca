"""The share decision of SPREAD: which waiting runs a worker takes at one poll."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.host.spread import Peer, Waiting, choose, peer_loads, peers
from torca.prefect_io import RunInfo, StateInfo, StateType, host_tag

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
Q = "general@fake"


def report(
    host: str,
    *,
    limit: int = 16,
    used: int = 0,
    age_s: float = 5,
    accepting: bool = True,
    draining: bool = False,
    routes: Iterable[str] = ("general",),
    runners: Mapping[str, bool] | None = None,
    version: str = "1.2.0",
    busy: bool | None = None,
) -> HostReport:
    return HostReport(
        host=host,
        version=version,
        ts=NOW - timedelta(seconds=age_s),
        accepting=accepting,
        draining=draining,
        busy=busy,
        routes=list(routes),
        slots=SlotInfo(limit=limit, used=used),
        runners={
            name: RunnerStatus(type="fake", available=True, authenticated=ok)
            for name, ok in (runners or {"fake": True}).items()
        },
    )


def peer(name: str, limit: int = 16, used: int = 0) -> Peer:
    return Peer(name, limit, frozenset({"general"}), frozenset({"fake"}), used=used)


def waiting(n: int, queue: str = Q, overdue: bool = False) -> list[Waiting]:
    return [Waiting(f"run-{i}", queue, overdue) for i in range(n)]


def run(rid: str, state: StateType, *hosts: str, queue: str = Q) -> RunInfo:
    return RunInfo(
        id=rid,
        name=rid,
        state=StateInfo(state, state.value.title()),
        tags=("torca", *(host_tag(h) for h in hosts)),
        work_queue_name=queue,
    )


# ------------------------------------------------------------------------------- simulation


@dataclass
class Worker:
    """A worker in the simulation. ``old`` takes every run it sees, as before SPREAD."""

    name: str
    limit: int = 16
    load: int = 0
    old: bool = False
    alive: bool = True
    seen: dict[str, int] = field(default_factory=dict)
    busy: bool = False
    """Its machine is busy (LOAD-GATE): it takes one run only when it runs none."""
    step: int | None = None
    """The load gate's step: at most this many new runs per poll; ``None`` is no gate."""

    def take(self) -> int | None:
        if self.busy:
            return 1 if self.load == 0 else 0
        return self.step


def simulate(workers: list[Worker], runs: int, polls: Iterable[str], grace: int = 2) -> None:
    """Every worker in ``polls`` order asks for the waiting runs and takes its share. A run a
    worker has seen for ``grace`` of its own polls is overdue. Peers' loads are exact."""
    queue = [f"run-{i}" for i in range(runs)]
    by_name = {w.name: w for w in workers}
    for name in polls:
        w = by_name[name]
        if not w.alive or not queue:
            continue
        w.seen = {r: w.seen.get(r, 0) + 1 for r in queue}
        if w.old:
            taken = queue[: max(0, w.limit - w.load)]
        else:
            others = [o for o in workers if o is not w and o.alive and not o.busy]
            taken = choose(
                [Waiting(r, Q, overdue=w.seen[r] > grace) for r in queue],
                load=w.load,
                limit=w.limit,
                others=[peer(o.name, o.limit) for o in others],
                loads={o.name: o.load for o in others},
                take=w.take(),
            )
        w.load += len(taken)
        queue = [r for r in queue if r not in taken]


def loads(workers: list[Worker]) -> dict[str, int]:
    return {w.name: w.load for w in workers}


def test_two_idle_workers_split_a_batch() -> None:
    ws = [Worker("host-a"), Worker("host-b")]
    simulate(ws, 15, ["host-a", "host-b"])
    assert loads(ws) == {"host-a": 8, "host-b": 7}


def test_a_later_batch_goes_to_the_idle_worker() -> None:
    ws = [Worker("host-a", load=10), Worker("host-b")]
    simulate(ws, 10, ["host-a", "host-b"])
    assert loads(ws) == {"host-a": 10, "host-b": 10}


def test_the_busy_worker_still_levels_when_the_batch_is_larger() -> None:
    ws = [Worker("host-a", load=4), Worker("host-b")]
    simulate(ws, 10, ["host-a", "host-b"])
    assert loads(ws) == {"host-a": 7, "host-b": 7}


def test_a_smaller_worker_gets_an_equal_share_until_full() -> None:
    ws = [Worker("host-a", limit=4), Worker("host-b", limit=16)]
    simulate(ws, 15, ["host-a", "host-b"])
    assert loads(ws) == {"host-a": 4, "host-b": 11}
    ws = [Worker("host-a", limit=4), Worker("host-b", limit=16)]
    simulate(ws, 15, ["host-b", "host-a"])
    assert loads(ws) == {"host-a": 4, "host-b": 11}


def test_three_workers_level() -> None:
    ws = [Worker("host-a"), Worker("host-b", load=3), Worker("host-c")]
    simulate(ws, 12, ["host-c", "host-a", "host-b"])
    assert loads(ws) == {"host-a": 5, "host-b": 5, "host-c": 5}


def test_one_worker_alone_takes_everything_at_once() -> None:
    assert choose(waiting(15), load=0, limit=16, others=[], loads={}) == [
        f"run-{i}" for i in range(15)
    ]


def test_a_worker_never_takes_more_than_its_free_slots() -> None:
    assert len(choose(waiting(15), load=10, limit=16, others=[], loads={})) == 6
    assert choose(waiting(3), load=16, limit=16, others=[], loads={}) == []


def test_a_single_run_goes_to_the_first_idle_worker_that_asks() -> None:
    assert choose(waiting(1), load=0, limit=16, others=[peer("host-b")], loads={}) == ["run-0"]


def test_a_single_run_is_left_to_a_less_busy_worker_until_it_is_overdue() -> None:
    others = [peer("host-b")]
    assert choose(waiting(1), load=2, limit=16, others=others, loads={"host-b": 0}) == []
    overdue = waiting(1, overdue=True)
    assert choose(overdue, load=2, limit=16, others=others, loads={"host-b": 0}) == ["run-0"]


def test_a_dead_peer_with_a_fresh_report_strands_nothing() -> None:
    ws = [Worker("host-a"), Worker("host-b", alive=False)]
    simulate(ws, 10, ["host-a"] * 4)
    assert loads(ws) == {"host-a": 10, "host-b": 0}


def test_a_full_peer_counts_for_nothing() -> None:
    taken = choose(
        waiting(5), load=3, limit=16, others=[peer("host-b", limit=4)], loads={"host-b": 4}
    )
    assert len(taken) == 5


def test_an_old_worker_is_no_worse_than_before() -> None:
    # The old worker asks first: it takes the whole batch, as before SPREAD.
    ws = [Worker("host-a"), Worker("host-old", old=True)]
    simulate(ws, 8, ["host-old", "host-a"])
    assert loads(ws) == {"host-a": 0, "host-old": 8}
    # The new worker asks first: it takes its share and the old one the rest.
    ws = [Worker("host-a"), Worker("host-old", old=True)]
    simulate(ws, 8, ["host-a", "host-old"])
    assert loads(ws) == {"host-a": 4, "host-old": 4}
    # The old worker is full: the new one takes the rest once it is overdue.
    ws = [Worker("host-a"), Worker("host-old", limit=2, load=2, old=True)]
    simulate(ws, 8, ["host-a", "host-old"] * 3)
    assert loads(ws) == {"host-a": 8, "host-old": 2}


# ------------------------------------------------------------------------------------ peers


def test_peers_are_fresh_accepting_other_hosts() -> None:
    found = peers(
        [
            report("host-a"),
            report("host-b"),
            report("host-stale", age_s=120),
            report("host-off", accepting=False),
            report("host-drain", draining=True),
            report("host-skew", age_s=-20),
            report("host-old", version="1.0.0"),
        ],
        "host-a",
        NOW,
    )
    assert [p.name for p in found] == ["host-b", "host-skew", "host-old"]


def test_no_reports_means_no_peers() -> None:
    assert peers([], "host-a", NOW) == []


def test_a_peer_serves_its_routes_with_logged_in_runners() -> None:
    (p,) = peers(
        [report("host-b", routes=["general"], runners={"fake": True, "claude": False})],
        "host-a",
        NOW,
    )
    assert p.serves("general@fake")
    assert p.serves("general")  # a bare queue of Release 1
    assert not p.serves("general@claude")  # logged out
    assert not p.serves("gpu@fake")
    assert not p.serves(None)


def test_a_peer_on_other_routes_does_not_count() -> None:
    gpu = Peer("host-b", 16, frozenset({"gpu"}), frozenset({"fake"}))
    assert len(choose(waiting(6), load=0, limit=16, others=[gpu], loads={})) == 6
    mixed = waiting(4, "gpu@fake") + [Waiting(f"g-{i}", Q) for i in range(4)]
    taken = choose(mixed, load=0, limit=16, others=[gpu], loads={})
    assert taken == ["run-0", "run-2", "g-0", "g-1", "g-2", "g-3"]


# ------------------------------------------------------------------------------------ loads


def test_peer_loads_count_tagged_running_runs() -> None:
    others = [peer("host-b"), peer("host-c")]
    active = [
        run("r1", StateType.RUNNING, "host-b"),
        run("r2", StateType.RUNNING, "host-b"),
        run("r3", StateType.RUNNING, "host-a"),  # mine
        run("r4", StateType.RUNNING, "host-gone"),  # no fresh report
    ]
    assert peer_loads(others, active, mine=()) == {"host-b": 2, "host-c": 0}


def test_untagged_runs_that_are_not_mine_go_to_the_least_busy_peer() -> None:
    others = [peer("host-b"), peer("host-c")]
    active = [
        run("r1", StateType.RUNNING, "host-b"),
        run("p1", StateType.PENDING),
        run("p2", StateType.PENDING),
        run("p3", StateType.PENDING),  # taken by me
        run("p4", StateType.PENDING, queue="gpu@fake"),  # nobody here serves it
        run("x1", StateType.RUNNING, "host-b", "host-c"),  # restarted: host unknown
    ]
    assert peer_loads(others, active, mine={"p3"}) == {"host-b": 2, "host-c": 2}


def test_a_peer_has_at_least_the_busy_slots_of_its_report() -> None:
    others = [peer("host-b", used=5)]
    active = [run("r1", StateType.RUNNING, "host-b")]
    assert peer_loads(others, active, mine=()) == {"host-b": 5}


def test_a_draining_or_paused_peer_takes_no_share() -> None:
    found = peers(
        [report("host-b", draining=True), report("host-c", accepting=False)], "host-a", NOW
    )
    assert choose(waiting(4), load=0, limit=16, others=found, loads={}) == [
        "run-0",
        "run-1",
        "run-2",
        "run-3",
    ]


def test_a_run_this_worker_lost_counts_for_the_host_that_runs_it() -> None:
    # Both workers asked at once; host-b won the run this worker also wanted.
    active = [run("r1", StateType.RUNNING, "host-b"), run("p1", StateType.PENDING)]
    assert peer_loads([peer("host-b")], active, mine={"r1", "p1"}) == {"host-b": 1}


# -------------------------------------------------------------------------------- load gate


def test_two_idle_workers_with_steps_still_split_evenly() -> None:
    ws = [Worker("host-a", step=2), Worker("host-b", step=2)]
    simulate(ws, 8, ["host-a", "host-b"] * 4)
    assert loads(ws) == {"host-a": 4, "host-b": 4}


def test_take_limits_one_poll_to_the_step() -> None:
    assert choose(waiting(8), load=0, limit=16, others=[], loads={}, take=2) == ["run-0", "run-1"]
    taken = choose(waiting(8), load=0, limit=16, others=[peer("host-b")], loads={}, take=2)
    assert taken == ["run-0", "run-2"]


def test_a_busy_worker_takes_nothing() -> None:
    assert choose(waiting(5), load=3, limit=16, others=[], loads={}, take=0) == []


def test_an_overdue_run_is_left_alone_while_busy() -> None:
    overdue = waiting(3, overdue=True)
    assert choose(overdue, load=1, limit=16, others=[peer("host-b")], loads={}, take=0) == []
    assert choose(overdue, load=1, limit=16, others=[], loads={}, take=0) == []


def test_a_busy_peer_gets_no_share() -> None:
    found = peers([report("host-b", busy=True), report("host-c", busy=False)], "host-a", NOW)
    assert [p.name for p in found] == ["host-c"]
    assert peers([report("host-b", busy=True)], "host-a", NOW) == []
    # Its waiting runs are not held back for it: this worker takes them all at once.
    assert len(choose(waiting(6), load=0, limit=16, others=[], loads={})) == 6


def test_all_runs_go_to_the_free_worker_when_the_other_is_busy() -> None:
    ws = [Worker("host-a", step=2), Worker("host-b", busy=True, load=1)]
    simulate(ws, 6, ["host-b", "host-a"] * 3)
    assert loads(ws) == {"host-a": 6, "host-b": 1}


def test_a_busy_idle_worker_takes_one() -> None:
    ws = [Worker("host-a", busy=True), Worker("host-b", busy=True)]
    simulate(ws, 5, ["host-a", "host-b"] * 3)
    assert loads(ws) == {"host-a": 1, "host-b": 1}
