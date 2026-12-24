"""QUEUES-MACHINES: which machines a queue may use, host labels, and where it is enforced."""

from __future__ import annotations

import dataclasses
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from tests.unit.test_plan import INTERVAL, NOW, cand, host
from torca import machine_store, machines, queue_store
from torca.contracts.hostreport import HostReport
from torca.control import machines as machines_control
from torca.forecast import ForecastInputs, Job, forecast
from torca.host import spread
from torca.machines import BOUND_TAG, MachinesEnvelope, MachinesError, allowed
from torca.plan import Candidate, Plan, PlanInputs, PlanQueue, plan
from torca.store import Store

BOUND = PlanQueue(id="q_bound1", name="gpu-only", machines=("host:worker-1",))
LABELED = PlanQueue(id="q_label1", name="big", machines=("label:big",))
FREE = PlanQueue(id="q_free1", name="general")
QUEUES = {q.id: q for q in (BOUND, LABELED, FREE)}


def in_queue(c: Candidate, q: PlanQueue) -> Candidate:
    return dataclasses.replace(c, queue=q.id)


def run(candidates: list[Candidate], hosts: list[HostReport], **kw: Any) -> Plan:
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
            queues=kw.pop("queues", QUEUES),
            **kw,
        )
    )


# Rules ------------------------------------------------------------------------------------------


def test_selectors_and_labels() -> None:
    assert machines.parse_machines("any") is None
    assert machines.parse_machines("host:worker-1,label:gpu,host:worker-1") == (
        "host:worker-1",
        "label:gpu",
    )
    for bad in ("", "worker-1", "label:GPU", "label:a--b", "label:-a", "host:", "zone:x", ","):
        with pytest.raises(MachinesError):
            machines.parse_machines(bad)
    assert machines.check_label("gpu-2") == "gpu-2"
    assert machines.matches(None, "worker-2")
    assert machines.matches(("label:gpu",), "worker-2", ["gpu"])
    assert not machines.matches(("host:worker-1",), "worker-2", ["gpu"])


def test_a_worker_takes_only_runs_it_matches() -> None:
    env = MachinesEnvelope(
        queues={"q_bound1": ["host:worker-1"], "q_free1": None}, labels={"worker-2": ["big"]}
    )
    marked = {"torca", "torca-queue:q_bound1", BOUND_TAG}
    assert allowed(marked, "worker-1", env)
    assert not allowed(marked, "worker-2", env)
    # Submitted before the queue was bound: unmarked, but it follows the new binding.
    assert not allowed({"torca-queue:q_bound1"}, "worker-2", env)
    # Marked, but the queue is any machine again.
    assert allowed({"torca-queue:q_free1", BOUND_TAG}, "worker-2", env)


def test_bindings_unreadable_leave_marked_runs_and_take_the_others() -> None:
    assert not allowed({"torca-queue:q_bound1", BOUND_TAG}, "worker-1", None)
    assert allowed({"torca-queue:q_free1"}, "worker-1", None)
    assert allowed({"torca"}, "worker-1", None)


def test_a_marked_run_of_a_queue_the_bindings_do_not_list_is_left_alone() -> None:
    """The queue was bound after the variable was written (its publish failed): "not published
    yet" is not "no longer bound", so no worker takes the marked run; an unmarked one is taken."""
    env = MachinesEnvelope(queues={"q_free1": None})
    assert not allowed({"torca-queue:q_new", BOUND_TAG}, "worker-1", env)
    assert allowed({"torca-queue:q_new"}, "worker-1", env)
    assert allowed({"torca-queue:q_free1", BOUND_TAG}, "worker-1", env)


def test_a_missing_variable_counts_as_unreadable(monkeypatch: pytest.MonkeyPatch) -> None:
    """No variable can be a publish that failed at bind time: the worker leaves marked runs."""
    from torca import prefect_io
    from torca.host import worker_child

    monkeypatch.setattr(prefect_io, "read_variable", lambda name: None)
    envelope = worker_child._read_machines()
    assert envelope is None
    assert not allowed({"torca-queue:q_bound1", BOUND_TAG}, "worker-1", envelope)
    assert allowed({"torca-queue:q_bound1"}, "worker-1", envelope)


def test_a_peer_that_does_not_match_is_not_waited_for() -> None:
    other = spread.Peer("worker-1", 4, frozenset({"default"}), frozenset({"claude"}))
    waiting = [spread.Waiting("r1", "default@claude", only=frozenset())]
    # worker-1 is idle and this worker busy: without ``only`` the run would be left to worker-1.
    assert spread.choose(waiting, load=3, limit=4, others=[other], loads={}) == ["r1"]
    plain = [spread.Waiting("r1", "default@claude")]
    assert spread.choose(plain, load=3, limit=4, others=[other], loads={}) == []


# Store ------------------------------------------------------------------------------------------


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path / "torca.db", clock=lambda: NOW)


def _queue(store: Store, name: str = "gpu-only", **kw: Any) -> queue_store.Queue:
    return queue_store.add_queue(store, name, actor="cli:me", **kw).queue


def test_binding_a_queue_is_one_event_and_the_same_value_writes_nothing(store: Store) -> None:
    q = _queue(store)
    assert q.machines is None
    change = queue_store.set_queue(store, q.id, machines=["host:worker-1"], actor="cli:me")
    assert change.changed
    assert change.detail == {"old": {"machines": None}, "new": {"machines": ["host:worker-1"]}}
    again = queue_store.set_queue(store, q.id, machines=["host:worker-1"], actor="cli:me")
    assert not again.changed
    back = queue_store.set_queue(store, q.id, machines=None, actor="cli:me")
    assert back.queue.machines is None
    sets = [e for e in queue_store.queue_events(store, q.id) if e.what == "set"]
    assert len(sets) == 2
    with pytest.raises(MachinesError):
        queue_store.set_queue(store, q.id, machines=[], actor="cli:me")


def test_machines_alone_do_not_switch_on_the_queue_order(store: Store) -> None:
    from torca.config.schema import TorcaConfig

    queue_store.ensure_route_queues(store, TorcaConfig.model_validate({}))
    [q] = queue_store.list_queues(store)
    queue_store.set_queue(store, q.id, machines=["label:big"], actor="cli:me")
    assert not queue_store.queue_shares_in_effect(store)


def test_labels_add_remove_and_kept_for_an_unknown_host(store: Store) -> None:
    a = machine_store.set_host_labels(store, "worker-9", add=["big", "gpu"], actor="cli:me")
    assert (a.old, a.new, a.changed) == ((), ("big", "gpu"), True)
    same = machine_store.set_host_labels(store, "worker-9", add=["gpu"], actor="cli:me")
    assert not same.changed
    gone = machine_store.set_host_labels(store, "worker-9", remove=["big"], actor="cli:me")
    assert gone.new == ("gpu",)
    assert [e["new"] for e in machine_store.label_events(store, "worker-9")] == [
        ["big", "gpu"],
        ["gpu"],
    ]
    with pytest.raises(MachinesError):
        machine_store.set_host_labels(store, "worker-9", add=["Big"], actor="cli:me")
    q = _queue(store, machines=["label:gpu"])
    env = machine_store.envelope(store)
    assert env.queues == {q.id: ["label:gpu"]}
    assert env.labels == {"worker-9": ["gpu"]}


# Planner ----------------------------------------------------------------------------------------


def test_a_bound_queue_waits_for_its_machine_and_never_takes_another() -> None:
    hosts = [host("worker-1", limit=1, used=1), host("worker-2", limit=4)]
    plan_ = run([in_queue(cand("1"), BOUND)], hosts)
    assert plan_.selected == []
    assert plan_.reasons[cand("1").item.ref].code == "full"
    free = run([in_queue(cand("1"), FREE)], hosts)
    assert [c.item.ref.id for c in free.selected] == ["1"]


def test_two_bound_queues_and_one_unbound_use_every_slot_once() -> None:
    hosts = [
        host("worker-1", limit=2),
        host("worker-2", limit=2),
        host("worker-3", limit=2),
    ]
    labels = {"worker-2": ["big"]}
    cands = [
        *(in_queue(cand(f"f{i}", age_min=i), FREE) for i in range(3)),
        *(in_queue(cand(f"b{i}", age_min=10 + i), BOUND) for i in range(3)),
        *(in_queue(cand(f"l{i}", age_min=20 + i), LABELED) for i in range(3)),
    ]
    got = run(cands, hosts, host_labels=labels)
    ids = sorted(c.item.ref.id for c in got.selected)
    # 6 slots, in line order: the three unbound tickets are counted where the bound ones leave
    # room (worker-3 first), so worker-1 takes two of its queue and worker-2 one of the label's.
    assert ids == ["b0", "b1", "f0", "f1", "f2", "l0"]
    assert got.reasons[cand("b2").item.ref].code == "full"
    assert got.reasons[cand("l1").item.ref].code == "full"


def test_a_bound_queue_has_a_look_ahead_of_its_own() -> None:
    hosts = [host("worker-1", limit=1), host("worker-2", limit=1)]
    cands = [
        *(in_queue(cand(f"b{i}", age_min=i), BOUND) for i in range(4)),
        *(in_queue(cand(f"f{i}", age_min=10 + i), FREE) for i in range(4)),
    ]
    got = run(cands, hosts, lookahead=1)
    ids = sorted(c.item.ref.id for c in got.selected)
    # worker-1's slot and one look-ahead for the bound queue; worker-2's slot and one look-ahead
    # for the others: neither uses up the other's.
    assert ids == ["b0", "b1", "f0", "f1"]


def test_unstarted_runs_of_a_bound_queue_hold_a_slot_on_its_machine() -> None:
    hosts = [host("worker-1", limit=1), host("worker-2", limit=1)]
    got = run(
        [in_queue(cand("1"), BOUND), in_queue(cand("2", age_min=1), FREE)],
        hosts,
        unstarted_by_route={"default": 1},
        unstarted_by_queue={("default", "claude"): 1},
        unstarted_bound={("default", "claude", BOUND.id): 1},
    )
    assert [c.item.ref.id for c in got.selected] == ["2"]


def test_no_machine_names_the_queue_and_why() -> None:
    offline = host("worker-1", age_s=3600)
    paused = host("worker-3", accepting=False)
    queues = {**QUEUES, "q_two": PlanQueue(id="q_two", name="two", machines=("label:big",))}
    got = run(
        [in_queue(cand("1"), BOUND), in_queue(cand("2"), queues["q_two"])],
        [offline, paused, host("worker-2")],
        queues=queues,
        host_labels={"worker-3": ["big"]},
    )
    one = got.reasons[cand("1").item.ref]
    assert one.code == "machines"
    assert one.text == "queue gpu-only: no machine of host:worker-1 takes work (worker-1 offline)"
    two = got.reasons[cand("2").item.ref]
    assert two.args["hosts"] == {"worker-3": "paused"}
    nobody = run([in_queue(cand("3"), LABELED)], [host("worker-2")])
    why = nobody.reasons[cand("3").item.ref]
    assert why.code == "machines"
    assert "no machine matches label:big" in why.text
    # One comes back: the ticket starts there.
    back = run([in_queue(cand("1"), BOUND)], [host("worker-1"), host("worker-2")])
    assert [c.item.ref.id for c in back.selected] == ["1"]


def test_without_bound_queues_the_plan_is_as_before() -> None:
    hosts = [host("worker-1", limit=1), host("worker-2", limit=2)]
    cands = [in_queue(cand(str(i), age_min=i), FREE) for i in range(5)]
    with_labels = run(cands, hosts, lookahead=1, host_labels={"worker-1": ["big"]})
    plain = run(cands, hosts, lookahead=1, queues={})
    assert [c.item.ref for c in with_labels.selected] == [c.item.ref for c in plain.selected]
    assert with_labels.waiting == plain.waiting


def test_the_forecast_places_a_bound_queue_on_a_matching_host() -> None:
    base = PlanInputs(
        candidates=[in_queue(cand("1"), BOUND)],
        unmatched=[],
        pauses=[],
        unstarted_by_route={},
        host_reports=[host("worker-2", limit=4), host("worker-1", limit=1, used=1)],
        now=NOW,
        lookahead=0,
        max_claims_per_pass=100,
        report_interval_s=INTERVAL,
        queues=QUEUES,
    )
    running = [
        Job("web", "default", "claude", host="worker-1", started_at=NOW - timedelta(minutes=5))
    ]
    out = forecast(
        ForecastInputs(
            plan=base,
            running=running,
            unstarted=[],
            durations={"web": [600.0] * 5},
            pool_durations=[600.0] * 5,
        )
    )
    assert [p.host for p in out.placed] == ["worker-1"]


# Old workers ------------------------------------------------------------------------------------


class Port:
    def __init__(self, reports: list[HostReport]) -> None:
        self.reports = {r.host: r for r in reports}
        self.vars: dict[str, Any] = {}

    def read_host_reports(self) -> dict[str, HostReport]:
        return self.reports

    def read_variable(self, name: str) -> Any:
        return self.vars.get(name)

    def write_variable(self, name: str, value: object) -> None:
        self.vars[name] = value


def test_binding_is_refused_while_an_old_worker_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    old = host("worker-2").model_copy(update={"version": "1.5.9"})
    new = host("worker-1").model_copy(update={"version": "1.6.0"})
    stale = host("worker-3", age_s=3600).model_copy(update={"version": "1.4.0"})
    monkeypatch.setattr(machines_control, "_port", Port([old, new, stale]))
    with pytest.raises(machines_control.MachinesRefused, match=r"worker-2 \(1\.5\.9\)"):
        machines_control.check_workers(None, None, now=NOW)  # type: ignore[arg-type]
    monkeypatch.setattr(machines_control, "_port", Port([new, stale]))
    machines_control.check_workers(None, None, now=NOW)  # type: ignore[arg-type]


@pytest.mark.parametrize(("version", "refused"), [("1.5.11", True), ("1.5.12", False)])
def test_a_released_1_5_11_worker_is_refused(
    monkeypatch: pytest.MonkeyPatch, version: str, refused: bool
) -> None:
    """1.5.11 was released without bindings; the first version that has them is 1.5.12."""
    worker = host("worker-1").model_copy(update={"version": version})
    monkeypatch.setattr(machines_control, "_port", Port([worker]))
    if refused:
        with pytest.raises(machines_control.MachinesRefused, match=r"worker-1 \(1\.5\.11\)"):
            machines_control.check_workers(None, None, now=NOW)  # type: ignore[arg-type]
    else:
        machines_control.check_workers(None, None, now=NOW)  # type: ignore[arg-type]


def test_is_bound_decides_the_marker_of_every_submission(store: Store) -> None:
    q = _queue(store, machines=["host:worker-1"])
    assert machine_store.is_bound(store, q.id)
    assert not machine_store.is_bound(store, None)
    assert not machine_store.is_bound(store, "q_unknown")
    queue_store.set_queue(store, q.id, machines=None, actor="cli:me")
    assert not machine_store.is_bound(store, q.id)


def test_publish_writes_only_what_changed(store: Store) -> None:
    port = Port([])
    assert machines_control.publish_to(port, store)
    assert port.vars == {}  # nothing bound and no label: no variable
    q = _queue(store, machines=["host:worker-1"])
    machines_control.publish_to(port, store)
    assert port.vars["torca_machines"]["queues"] == {q.id: ["host:worker-1"]}


# Upgrade ----------------------------------------------------------------------------------------


def test_a_store_of_the_previous_version_plans_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A store of the previous schema version (before QUEUES-MACHINES) gets the new column and
    tables, every queue takes any machine, nothing is published, and the intake pass gives the
    planner the same inputs as before (no labels, no bound runs), so tickets start as before."""
    import torca.store as store_module
    from torca.config.schema import TorcaConfig
    from torca.core import intake

    path = tmp_path / "torca.db"
    with monkeypatch.context() as m:
        m.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:-1])
        old = Store(path, clock=lambda: NOW)
        queue_store.ensure_route_queues(old, TorcaConfig.model_validate({}))
        queue_store.add_queue(old, "nightly", priority="low", actor="cli:me")
        before = [q.settings() for q in queue_store.list_queues(old)]
    new = Store(path, clock=lambda: NOW)
    queues = queue_store.list_queues(new)
    assert [q.settings() for q in queues] == before
    assert all(q.machines is None for q in queues)
    published = machine_store.envelope(new)
    assert published.bound() == {}
    assert published.labels == {}
    assert set(published.queues) == {q.id for q in queues}  # each listed, on any machine
    port = Port([])
    machines_control.publish_to(port, new)
    assert port.vars == {}

    class Deps:
        store = new

    lookup = {q.id: PlanQueue(id=q.id, name=q.name) for q in queues}
    passed = intake._Queues(lookup, {}, {}, shares=True)
    assert intake._machine_inputs(Deps(), passed, []) == {}  # type: ignore[arg-type]


# The worker child -------------------------------------------------------------------------------


def _responses(*tag_sets: tuple[str, ...]) -> list[Any]:
    from types import SimpleNamespace

    return [
        SimpleNamespace(flow_run=SimpleNamespace(id=f"r{i}", tags=list(tags)))
        for i, tags in enumerate(tag_sets)
    ]


@pytest.mark.parametrize(
    ("envelope", "kept"),
    [
        (MachinesEnvelope(queues={"q_b": ["host:worker-1"]}), ["r0", "r1", "r2"]),
        (MachinesEnvelope(queues={"q_b": ["host:worker-2"]}), ["r2"]),
        (MachinesEnvelope(queues={"q_b": ["label:big"]}, labels={"worker-1": ["big"]}), None),
        (None, ["r1", "r2"]),  # unreadable: the marked run stays, the others are taken
    ],
)
def test_the_worker_child_drops_runs_it_does_not_match(
    monkeypatch: pytest.MonkeyPatch, envelope: MachinesEnvelope | None, kept: list[str] | None
) -> None:
    from types import SimpleNamespace

    import anyio

    from torca.host import worker_child

    monkeypatch.setattr(worker_child, "_read_machines", lambda: envelope)
    me = SimpleNamespace(name="worker-1", _torca_machines=None)
    responses = _responses(
        ("torca-queue:q_b", BOUND_TAG), ("torca-queue:q_b",), ("torca-queue:q_free",)
    )

    async def bind() -> list[Any]:
        return await worker_child.TorcaProcessWorker._torca_bind(me, responses)  # type: ignore[arg-type]

    got = [r.flow_run.id for r in anyio.run(bind)]
    assert got == (kept if kept is not None else ["r0", "r1", "r2"])
    assert me._torca_machines is envelope
