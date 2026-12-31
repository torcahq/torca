"""The reconcile pass (SPEC §3.4, §4.7 J3/J10/J11, §4.6 T9, §9.1-§9.3, F15): real tickets store,
fake Prefect, a scripted publisher and an injected clock."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from torca_testing.fake_notifier import FakeNotifier
from torca_testing.fake_prefect_io import FakePrefectIO, FakeRun

from torca import queue_store
from torca.config.resolve import resolve_job
from torca.config.schema import TorcaConfig
from torca.contracts.cause import Cause
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.contracts.jobresult import JobResult
from torca.contracts.jobspec import RepoRef
from torca.contracts.pauses import PausesEnvelope
from torca.core import pull_snapshots
from torca.core.reconcile import (
    REPORT_MISSING_DETAIL,
    ReconcileDeps,
    ReconcileOutcome,
    RepairKind,
    reconcile_pass,
)
from torca.core.report import INTAKE_DEPLOYMENT, ReportDeps, report_pass
from torca.core.steps import landing_act
from torca.core.steps.landing_detect import LANDED_CHECKED
from torca.machines import MACHINES_VARIABLE, MachinesEnvelope
from torca.model import ItemState, Outcome, Pause, PauseReason, PauseScope, WorkItem, job_key
from torca.plugins import (
    ItemRef,
    Notification,
    OpenPulls,
    Publisher,
    PublisherError,
    PullRequestState,
    TrackerUnavailable,
)
from torca.policy import HOST_LOST_DETAIL
from torca.prefect_io import POOL, PrefectUnavailable, StateType, TerminalState, host_tag
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

INST = "ut01"
T0 = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
PR = "https://example.com/example-org/api/pull/7"
LEASE = 300  # The [reconcile] defaults, named for the tests.
REPORT_GRACE = 120
CLAIM_GRACE = 120
PENDING_TIMEOUT = 600


def _config(**extra: Any) -> TorcaConfig:
    data: dict[str, Any] = {
        "bridge": {"installation": INST},
        "projects": {
            "api": {"repo": "https://example.com/example-org/api.git", "publisher": "github"}
        },
        "publishers": {"github": {"type": "github"}},
        # Most tests have no live host: keep route starvation out of them.
        "reconcile": {"route_starved_after_s": 10**9},
    }
    data.update(extra)
    return TorcaConfig.model_validate(data)


@dataclass
class ScriptedPublisher:
    """``pr_state`` answers from a dict keyed by head branch; ``fail`` makes it raise."""

    states: dict[str, PullRequestState] = field(default_factory=dict)
    fail: bool = False
    calls: list[tuple[str, str]] = field(default_factory=list)

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        self.calls.append((str(repo.url), head))
        if self.fail:
            raise PublisherError("GitHub is unreachable: ConnectError")
        return self.states.get(head, "none")


@dataclass
class Env:
    store: Store
    tracker: TicketsTracker
    io: FakePrefectIO
    notifier: FakeNotifier
    publisher: ScriptedPublisher
    config: TorcaConfig
    clock: list[datetime]

    # ---------------------------------------------------------------------------- the pass

    def deps(self) -> ReconcileDeps:
        return ReconcileDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=self.io,
            clock=lambda: self.clock[0],
            notifiers={"fake": self.notifier},
            publisher=lambda name: cast("Publisher", self.publisher) if name == "github" else None,
        )

    def reconcile(self) -> ReconcileOutcome:
        return reconcile_pass(self.deps())

    def report_deps(self) -> ReportDeps:
        return ReportDeps(
            config=self.config,
            tracker=self.tracker,
            store=self.store,
            prefect=self.io,
            clock=lambda: self.clock[0],
            notifiers={"fake": self.notifier},
        )

    def advance(self, seconds: float) -> None:
        self.clock[0] += timedelta(seconds=seconds)

    # ---------------------------------------------------------------------------- tickets

    def add(self, title: str = "Fix login") -> int:
        ticket, _ = self.store.add_ticket(project="api", title=title, created_by="cli:tester")
        return ticket.id

    def item(self, ticket_id: int = 1) -> WorkItem:
        found = self.tracker.get(ItemRef(tracker="tickets", id=str(ticket_id)))
        assert found is not None
        return found

    def claim(self, ticket_id: int = 1, run: int = 1) -> str:
        """What intake does before it submits: claim run ``run``."""
        assert self.tracker.claim(self.item(ticket_id), f"intake-{ticket_id}-{run}", run).ok
        return job_key(INST, "tickets", str(ticket_id), run)

    def submit(self, ticket_id: int = 1, run: int = 1) -> FakeRun:
        """Claim and submit, as intake does."""
        key = self.claim(ticket_id, run)
        self.io.submit_job(resolve_job(self.item(ticket_id), "api", self.config, run, INST))
        found = self.io.run_by_key(key)
        assert found is not None
        return found

    def start(self, run: FakeRun, host: str) -> None:
        """A worker on ``host`` picks the run up and the flow tags itself (V5)."""
        self.io.set_run_state(run.id, StateType.PENDING)
        with self.io.inside_run(run.id):
            self.io.add_tags_self([host_tag(host)])
        self.io.set_run_state(run.id, StateType.RUNNING)

    def in_review(self, ticket_id: int, branch: str, pr_url: str = PR) -> None:
        """What a successful run's report leaves: ``in_review``, a branch and a pull request."""
        claim = f"intake-{ticket_id}-1"
        assert self.tracker.claim(self.item(ticket_id), claim, 1).ok
        ref = self.item(ticket_id).ref
        self.tracker.set_state(ref, ItemState.RUNNING)
        self.tracker.set_state(ref, ItemState.IN_REVIEW)
        self.tracker.release(ref, claim, "ready", "run r1: success", "attempt")
        self.store.set_result(ticket_id, dedup_key=f"r1-{ticket_id}", branch=branch, cost_usd=None)
        self.tracker.link_pr(ref, pr_url)

    # ---------------------------------------------------------------------------- hosts

    def host(self, name: str, heartbeat_age: float | None, report_age: float | None) -> None:
        now = self.clock[0]
        hb = None if heartbeat_age is None else now - timedelta(seconds=heartbeat_age)
        self.io.set_worker(POOL, name, hb)
        if report_age is not None:
            self.io.publish_host_report(
                HostReport(
                    host=name,
                    ts=now - timedelta(seconds=report_age),
                    accepting=True,
                    slots=SlotInfo(limit=2, used=1),
                )
            )

    # ---------------------------------------------------------------------------- reading

    def report_run(self, key: str) -> JobResult | None:
        run = self.io.run_by_key(f"report:{key}", flow="report")
        return None if run is None else JobResult.model_validate(run.parameters["result"])

    def events(self, prefix: str = "reconcile.") -> list[str]:
        """Event types under ``prefix``, without the ``queue_idle`` mark of a Bridge start."""
        return [
            e.type
            for e in self.store.list_events()
            if e.type.startswith(prefix) and e.data.get("why") != "bridge_start"
        ]


@pytest.fixture
def env(tmp_path: Path) -> Env:
    clock = [T0]
    store = Store(tmp_path / DB_NAME, clock=lambda: clock[0])
    io = FakePrefectIO(installation=INST, clock=lambda: clock[0])
    io.add_deployment(INTAKE_DEPLOYMENT)
    io.workers[POOL] = {}
    return Env(
        store=store,
        tracker=TicketsTracker(store=store),
        io=io,
        notifier=FakeNotifier(tmp_path / "notices.json"),
        publisher=ScriptedPublisher(),
        config=_config(),
        clock=clock,
    )


def _key(ticket_id: int = 1, run: int = 1) -> str:
    return job_key(INST, "tickets", str(ticket_id), run)


# ------------------------------------------------------------------------------- criterion 1


def _lease(env: Env) -> Callable[[], None]:
    env.add()
    run = env.submit()
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.start(run, "host-a")
    env.advance(LEASE + 1)  # host-a goes silent

    def check() -> None:
        assert run.state.type is StateType.CRASHED
        result = env.report_run(_key())
        assert result is not None
        assert result.outcome is Outcome.INFRA_FAILURE
        assert result.detail.startswith(HOST_LOST_DETAIL)
        assert result.cause is Cause.HOST_LOST
        assert result.host == "host-a"
        assert [n.kind for n in env.notifier.sent()] == ["host_offline"]

    return check


def _report_missing(env: Env) -> Callable[[], None]:
    env.add()
    run = env.submit()
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.start(run, "host-a")
    env.io.set_run_state(run.id, TerminalState(StateType.FAILED, "Failed"))  # no report run
    env.advance(REPORT_GRACE + 1)
    env.host("host-a", heartbeat_age=0, report_age=0)  # the host itself is fine

    def check() -> None:
        result = env.report_run(_key())
        assert result is not None
        assert result.outcome is Outcome.INFRA_FAILURE
        assert result.detail.startswith(REPORT_MISSING_DETAIL)
        assert result.run_ref == run.id

    return check


def _pending(env: Env) -> Callable[[], None]:
    env.add()
    run = env.submit()
    env.io.set_run_state(run.id, StateType.PENDING)  # a worker took it and never started it
    env.advance(PENDING_TIMEOUT + 1)

    def check() -> None:
        assert run.state.type is StateType.SCHEDULED
        assert env.report_run(_key()) is None  # the same run goes on; no report

    return check


def _orphan(env: Env) -> Callable[[], None]:
    env.add()
    env.claim()  # intake crashed between claim and submit
    env.advance(CLAIM_GRACE + 1)

    def check() -> None:
        run = env.io.run_by_key(_key())
        assert run is not None
        assert run.state.type is StateType.SCHEDULED
        assert env.item().state is ItemState.CLAIMED

    return check


REPAIRS: list[tuple[str, Callable[[Env], Callable[[], None]], list[str]]] = [
    ("a-lease", _lease, [RepairKind.LEASE, RepairKind.HOST_OFFLINE]),
    ("c-report-missing", _report_missing, [RepairKind.REPORT_MISSING]),
    ("d-pending", _pending, [RepairKind.PENDING]),
    ("e-orphan-claim", _orphan, [RepairKind.ORPHAN_CLAIM]),
    # (b) is not built: V11 was confirmed (docs/prefect-notes.md), so there is no row for it.
]


@pytest.mark.parametrize(("setup", "kinds"), [r[1:] for r in REPAIRS], ids=[r[0] for r in REPAIRS])
def test_repairs(env: Env, setup: Callable[[Env], Callable[[], None]], kinds: list[str]) -> None:
    check = setup(env)

    out = env.reconcile()

    assert out.kinds() == kinds
    assert out.skipped == []
    check()
    assert env.events() == [f"reconcile.{k}" for k in kinds]  # each repair appends an event


@pytest.mark.parametrize(("setup", "kinds"), [r[1:] for r in REPAIRS], ids=[r[0] for r in REPAIRS])
def test_nothing_before_the_grace_period(
    env: Env, setup: Callable[[Env], Callable[[], None]], kinds: list[str]
) -> None:
    del kinds
    setup(env)
    env.advance(-2)  # one second short of every limit

    assert env.reconcile().kinds() == []
    assert env.events() == []


def test_crashed_run_without_report_reads_as_host_lost(env: Env) -> None:
    """A fenced run (M1-E7-S5) ends Crashed and reports nothing: infra_failure, host lost."""
    env.add()
    run = env.submit()
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.start(run, "host-a")
    env.io.set_run_state(run.id, TerminalState(StateType.CRASHED, "Crashed"))
    env.advance(REPORT_GRACE + 1)
    env.host("host-a", heartbeat_age=0, report_age=0)

    assert env.reconcile().kinds() == [RepairKind.REPORT_MISSING]

    result = env.report_run(_key())
    assert result is not None
    assert result.outcome is Outcome.INFRA_FAILURE
    assert result.detail.startswith(HOST_LOST_DETAIL)
    assert result.cause is Cause.HOST_LOST
    assert result.host == "host-a"


def test_lost_run_is_requeued_by_the_report_flow(env: Env) -> None:
    """The reconciler only creates the report; the report pass claims run 2 at once."""
    _lease(env)
    env.reconcile()
    result = env.report_run(_key())
    assert result is not None

    done = report_pass(result, env.report_deps())

    assert done.next_job_key == _key(run=2)
    assert env.item().state is ItemState.CLAIMED
    assert env.item().runs == 2
    run2 = env.io.run_by_key(_key(run=2))
    assert run2 is not None
    assert run2.expected_start_time == env.clock[0]  # first host-lost retry is immediate
    # The report flow's own host_offline notice is held back: the reconciler sent it.
    assert [n.kind for n in env.notifier.sent()] == ["host_offline"]


def test_pending_too_often_gives_up_as_infra_failure(env: Env) -> None:
    env.config = _config(retry={"max_declines": 2})
    env.add()
    run = env.submit()
    for _ in range(2):
        env.io.set_run_state(run.id, StateType.PENDING)
        env.advance(PENDING_TIMEOUT + 1)
        assert env.reconcile().kinds() == [RepairKind.PENDING]

    env.io.set_run_state(run.id, StateType.PENDING)
    env.advance(PENDING_TIMEOUT + 1)
    assert env.reconcile().kinds() == [RepairKind.PENDING_GAVE_UP]

    assert run.state.type is StateType.CRASHED
    result = env.report_run(_key())
    assert result is not None
    assert result.outcome is Outcome.INFRA_FAILURE
    assert "3 times" in result.detail


def test_resubmitted_orphan_has_the_tag_of_its_tickets_queue(env: Env) -> None:
    queue_store.ensure_route_queues(env.store, env.config)
    nightly = queue_store.add_queue(env.store, "nightly", actor="cli:octo").queue.id
    queue_store.assign_queue(env.store, "nightly", projects=["api"], actor="cli:octo")
    _orphan(env)
    assert env.reconcile().kinds() == [RepairKind.ORPHAN_CLAIM]
    run = env.io.run_by_key(_key())
    assert run is not None
    assert [t for t in run.tags if t.startswith("torca-queue:")] == [f"torca-queue:{nightly}"]


def test_resubmitted_orphan_of_a_bound_queue_is_marked(env: Env) -> None:
    """QUEUES-MACHINES: a worker that cannot read the bindings leaves the repaired run alone."""
    queue_store.ensure_route_queues(env.store, env.config)
    queue_store.add_queue(env.store, "gpu", actor="cli:octo", machines=["host:worker-1"])
    queue_store.assign_queue(env.store, "gpu", projects=["api"], actor="cli:octo")
    _orphan(env)
    # The workers still have the bindings from before: the queue on any machine.
    q, _ = queue_store.find_queue(env.store, "gpu")
    old = MachinesEnvelope(queues={q.id: None})
    env.io.write_variable(MACHINES_VARIABLE, old.model_dump(mode="json", by_alias=True))
    assert env.reconcile().kinds() == [RepairKind.ORPHAN_CLAIM]
    run = env.io.run_by_key(_key())
    assert run is not None
    assert "torca-machines" in run.tags
    published = MachinesEnvelope.model_validate(env.io.read_variable(MACHINES_VARIABLE))
    assert published.bound() == {q.id: ["host:worker-1"]}


def test_orphan_of_a_requeue_is_resubmitted_as_the_next_run(env: Env) -> None:
    """A report flow that claimed run 2 and died before submitting leaves an orphan claim."""
    env.add()
    run1 = env.submit()
    env.io.set_run_state(run1.id, TerminalState(StateType.FAILED, "Failed"))
    env.io.submit_report(JobResult(job_key=_key(), outcome=Outcome.INFRA_FAILURE))
    ref = env.item().ref
    env.tracker.set_state(ref, ItemState.RUNNING)
    env.tracker.release(ref, "intake-1-1", "retry", "run r1: infra_failure", "infra")
    assert env.tracker.claim(env.item(), "requeue:x", 2).ok
    env.advance(CLAIM_GRACE + 1)

    assert env.reconcile().kinds() == [RepairKind.ORPHAN_CLAIM]
    assert env.io.run_by_key(_key(run=2)) is not None


# ------------------------------------------------------------------------------- criterion 2


def test_reconcile_idempotent(env: Env) -> None:
    for title in ("lease", "report", "pending", "orphan", "merged", "closed"):
        env.add(title)
    lost = env.submit(1)
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.start(lost, "host-a")
    ended = env.submit(2)
    env.io.set_run_state(ended.id, TerminalState(StateType.CRASHED, "Crashed"))
    waiting = env.submit(3)
    env.io.set_run_state(waiting.id, StateType.PENDING)
    env.claim(4)
    env.in_review(5, "torca/5-merged/r1", PR)
    env.in_review(6, "torca/6-closed/r1", PR.replace("/7", "/8"))
    env.publisher.states = {"torca/5-merged/r1": "merged", "torca/6-closed/r1": "closed"}
    env.advance(PENDING_TIMEOUT + 1)

    first = env.reconcile()
    events = env.events()
    sent = env.notifier.attempts
    runs = len(env.io.runs)

    assert sorted(first.kinds()) == sorted(
        [
            RepairKind.LEASE,
            RepairKind.HOST_OFFLINE,
            RepairKind.REPORT_MISSING,
            RepairKind.PENDING,
            RepairKind.ORPHAN_CLAIM,
            RepairKind.PR_MERGED,
            RepairKind.PR_CLOSED,
        ]
    )

    second = env.reconcile()

    assert second.kinds() == []
    assert second.skipped == []
    assert env.events() == events
    assert env.notifier.attempts == sent
    assert len(env.io.runs) == runs


# ------------------------------------------------------------------------------- criterion 3

LEASE_CASES = [
    # heartbeat age, host report age (None = never seen), lost?
    (LEASE + 60, LEASE + 60, True),
    (LEASE + 60, 10, False),
    (10, LEASE + 60, False),
    (None, LEASE + 60, True),
    (LEASE + 60, None, True),
    (None, None, True),
    (None, 10, False),
    (10, None, False),
]


@pytest.mark.parametrize(("heartbeat", "report", "lost"), LEASE_CASES)
def test_lease_requires_both_signals_stale(
    env: Env, heartbeat: float | None, report: float | None, lost: bool
) -> None:
    env.add()
    run = env.submit()
    env.start(run, "host-a")
    env.io.workers[POOL].clear()
    env.io.variables.clear()
    env.host("host-a", heartbeat, report)
    if heartbeat is None:
        env.io.workers[POOL].clear()

    out = env.reconcile()

    assert (RepairKind.LEASE in out.kinds()) is lost
    assert run.state.type is (StateType.CRASHED if lost else StateType.RUNNING)
    assert (env.report_run(_key()) is not None) is lost


def test_lease_reads_the_workers_of_the_configured_pool(env: Env) -> None:
    """A pool not named ``torca``: the heartbeat there keeps the run alive (chaos C1 found it)."""
    env.config = _config(prefect={"pool": "edge"})
    env.io.workers["edge"] = {}
    env.add()
    run = env.submit()
    env.start(run, "host-a")
    env.host("host-a", heartbeat_age=None, report_age=LEASE + 60)  # stale report, nothing in POOL
    env.io.set_worker("edge", "host-a", env.clock[0] - timedelta(seconds=5))

    out = env.reconcile()

    assert RepairKind.LEASE not in out.kinds()
    assert run.state.type is StateType.RUNNING


def test_lease_of_one_host_leaves_other_hosts_alone(env: Env) -> None:
    env.add()
    env.add()
    run_a, run_b = env.submit(1), env.submit(2)
    env.start(run_a, "host-a")
    env.start(run_b, "host-b")
    env.host("host-a", heartbeat_age=LEASE + 1, report_age=LEASE + 1)
    env.host("host-b", heartbeat_age=5, report_age=5)

    env.reconcile()

    assert run_a.state.type is StateType.CRASHED
    assert run_b.state.type is StateType.RUNNING


# ------------------------------------------------------------------------------- criterion 4


def test_host_offline_notified_once(env: Env) -> None:
    for _ in range(3):
        env.add()
    runs = [env.submit(1), env.submit(2), env.submit(3)]
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.host("host-b", heartbeat_age=0, report_age=0)
    env.start(runs[0], "host-a")
    env.start(runs[1], "host-a")
    env.start(runs[2], "host-b")
    env.advance(LEASE + 1)
    env.host("host-b", heartbeat_age=0, report_age=0)  # host-b stays alive

    first = env.reconcile()
    assert first.kinds().count(RepairKind.LEASE) == 2
    assert first.kinds().count(RepairKind.HOST_OFFLINE) == 1

    # A run that host-a had not tagged yet shows up later, still in the same outage.
    late = runs[2]
    with env.io.inside_run(late.id):
        env.io.add_tags_self([host_tag("host-a")])
    env.advance(60)
    env.host("host-b", heartbeat_age=0, report_age=0)
    second = env.reconcile()

    sent = env.notifier.sent()
    assert [n.kind for n in sent] == ["host_offline"]
    assert sent[0].facts["host"] == "host-a"
    assert RepairKind.HOST_OFFLINE not in second.kinds()


# ------------------------------------------------------------------------------- criterion 5

PR_CASES: list[tuple[PullRequestState, ItemState, list[str]]] = [
    ("merged", ItemState.DONE, [RepairKind.PR_MERGED]),
    ("closed", ItemState.BLOCKED, [RepairKind.PR_CLOSED]),
    ("open", ItemState.IN_REVIEW, []),
    ("none", ItemState.IN_REVIEW, []),
]


@pytest.mark.parametrize(("pr", "state", "kinds"), PR_CASES, ids=[c[0] for c in PR_CASES])
def test_pr_state_moves_ticket(
    env: Env, pr: PullRequestState, state: ItemState, kinds: list[str]
) -> None:
    env.add()
    env.in_review(1, "torca/1-fix-login/r1")
    env.publisher.states["torca/1-fix-login/r1"] = pr

    out = env.reconcile()

    assert out.kinds() == kinds
    assert env.item().state is state
    assert env.publisher.calls == [
        ("https://example.com/example-org/api.git", "torca/1-fix-login/r1")
    ]
    comments = [e.body for e in env.store.ticket_events(1) if e.kind == "comment"]
    if pr == "closed":
        assert len(comments) == 1
        assert "closed without a merge" in comments[0]
        assert "torca ticket requeue 1" in comments[0]
    else:
        assert comments == []


def test_a_person_merging_the_pull_request_frees_the_ticket_that_waited(env: Env) -> None:
    """The landing watch stays when the merger leaves: a pull request merged by a person (not by
    torca) marks its ticket done, and the ticket that waited for it is ready."""
    env.add()
    waiting, _ = env.store.add_ticket(
        project="api", title="after it", created_by="cli:tester", after=[1]
    )
    env.in_review(1, "torca/1-fix-login/r1")
    assert str(waiting.id) not in [i.ref.id for i in env.tracker.list_ready(10)]
    env.publisher.states["torca/1-fix-login/r1"] = "merged"

    out = env.reconcile()

    assert out.kinds() == [RepairKind.PR_MERGED]
    assert env.item().state is ItemState.DONE
    assert str(waiting.id) in [i.ref.id for i in env.tracker.list_ready(10)]


def test_ticket_without_pull_request_is_not_checked(env: Env) -> None:
    env.add()
    env.in_review(1, "torca/1-fix-login/r1", pr_url="")

    assert env.reconcile().kinds() == []
    assert env.publisher.calls == []


# ------------------------------------------------------------------------------- criterion 6


def test_api_blip_is_not_evidence(env: Env) -> None:
    env.add()
    env.add()
    env.add()
    lost = env.submit(1)
    env.host("host-a", heartbeat_age=0, report_age=0)
    env.start(lost, "host-a")
    env.claim(2)
    env.in_review(3, "torca/3-fix-login/r1")
    env.publisher.states["torca/3-fix-login/r1"] = "merged"
    env.advance(LEASE + 1)

    # Prefect and GitHub both fail: nothing is read as "the job ended" or "no run exists".
    env.io.unavailable = True
    env.publisher.fail = True
    out = env.reconcile()

    assert out.kinds() == []
    # pauses, leases, claims and reports, the pull request, login and route notices
    assert len(out.skipped) == 5
    assert lost.state.type is StateType.RUNNING
    assert env.io.run_by_key(_key(2)) is None
    assert env.item(3).state is ItemState.IN_REVIEW
    assert env.events() == []
    assert env.notifier.sent() == []

    # Once the calls work again, the next pass repairs everything.
    env.io.unavailable = False
    env.publisher.fail = False
    again = env.reconcile()
    assert sorted(again.kinds()) == sorted(
        [
            RepairKind.LEASE,
            RepairKind.HOST_OFFLINE,
            RepairKind.ORPHAN_CLAIM,
            RepairKind.PR_MERGED,
        ]
    )


def test_worker_list_failure_skips_only_leases(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    env.add()
    run = env.submit()
    env.start(run, "host-a")
    env.host("host-a", heartbeat_age=LEASE + 1, report_age=LEASE + 1)

    def down(pool: str) -> list[Any]:
        raise PrefectUnavailable("worker list timed out")

    monkeypatch.setattr(env.io, "list_workers", down)
    out = env.reconcile()

    assert out.kinds() == []
    assert out.skipped == ["leases: worker list timed out"]
    assert run.state.type is StateType.RUNNING


def test_tracker_unavailable_skips_ticket_checks(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    env.add()
    env.claim()
    env.advance(CLAIM_GRACE + 1)

    def busy() -> list[WorkItem]:
        raise TrackerUnavailable("ticket store is busy")

    monkeypatch.setattr(env.tracker, "list_claimed", busy)
    out = env.reconcile()

    assert out.kinds() == []
    assert out.skipped == ["tickets: ticket store is busy"]
    assert env.io.runs == {}


def test_run_that_ends_before_the_lease_repair_is_left_alone(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The state is read again just before forcing Crashed: a run that reported meanwhile wins."""
    env.add()
    run = env.submit()
    env.start(run, "host-a")
    env.host("host-a", heartbeat_age=LEASE + 1, report_age=LEASE + 1)
    real_get = env.io.get_run

    def finished_meanwhile(run_id: str) -> Any:
        env.io.set_run_state(run_id, TerminalState(StateType.COMPLETED, "Completed"))
        return real_get(run_id)

    monkeypatch.setattr(env.io, "get_run", finished_meanwhile)

    assert env.reconcile().kinds() == []
    assert run.state.type is StateType.COMPLETED


# ------------------------------------------------------------------------------------ the flow


def test_flow_runs_the_pass(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.flows import reconcile as flow_module

    env.add()
    env.claim()
    env.advance(CLAIM_GRACE + 1)
    monkeypatch.setattr(flow_module, "deps_factory", env.deps)

    done = flow_module.reconcile.fn()

    assert done["skipped"] == []
    assert [r["kind"] for r in done["repairs"]] == [RepairKind.ORPHAN_CLAIM]
    assert flow_module.reconcile.name == "reconcile"


# ------------------------------------------------------------------- pauses (M1-E7-S8)


def _pause(scope: str, reason: PauseReason, *, auto_resume: bool, for_s: int | None) -> Pause:
    return Pause(
        scope=PauseScope.parse(scope),
        reason=reason,
        since=T0,
        until=None if for_s is None else T0 + timedelta(seconds=for_s),
        set_by="report",
        auto_resume=auto_resume,
    )


def _set_pauses(env: Env, *pauses: Pause) -> None:
    env.io.update_pauses(lambda e: e.model_copy(update={"pauses": list(pauses)}))


def _scopes(env: Env) -> list[str]:
    return [str(p.scope) for p in env.io.read_pauses().pauses]


def _notices(env: Env, kind: str) -> list[Notification]:
    return [n for n in env.notifier.sent() if n.kind == kind]


def test_quota_pause_expires_and_notifies_resumed_once(env: Env) -> None:
    _set_pauses(env, _pause("runner:claude", PauseReason.QUOTA, auto_resume=True, for_s=600))

    env.advance(599)
    assert env.reconcile().kinds() == []
    assert _scopes(env) == ["runner:claude"]

    env.advance(1)
    assert env.reconcile().kinds() == [RepairKind.PAUSE_EXPIRED]
    assert env.reconcile().kinds() == []

    assert _scopes(env) == []
    assert len(_notices(env, "resumed")) == 1


def test_manual_pause_untouched(env: Env) -> None:
    _set_pauses(
        env,
        _pause("all", PauseReason.MANUAL, auto_resume=False, for_s=60),
        _pause("repo:api", PauseReason.AUTH, auto_resume=False, for_s=None),
        _pause("runner:claude", PauseReason.QUOTA, auto_resume=True, for_s=7200),
    )
    env.advance(3600)

    assert env.reconcile().kinds() == []
    assert _scopes(env) == ["all", "repo:api", "runner:claude"]
    assert env.notifier.sent() == []


def test_pause_extended_before_the_write_is_kept(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    _set_pauses(env, _pause("runner:claude", PauseReason.QUOTA, auto_resume=True, for_s=60))
    env.advance(61)
    stale = env.io.read_pauses()
    _set_pauses(env, _pause("runner:claude", PauseReason.QUOTA, auto_resume=True, for_s=7200))
    reads: list[PausesEnvelope] = [stale]
    read = env.io.read_pauses
    monkeypatch.setattr(env.io, "read_pauses", lambda: reads.pop() if reads else read())

    assert env.reconcile().kinds() == []
    assert _scopes(env) == ["runner:claude"]


# --------------------------------------------------------------------- cancelled tickets


@pytest.mark.parametrize("started", [False, True], ids=["scheduled", "running"])
def test_cancelled_ticket_run_cancelled_once(env: Env, started: bool) -> None:
    env.add()
    run = env.submit()
    if started:
        env.host("host-a", heartbeat_age=0, report_age=0)
        env.start(run, "host-a")
    env.tracker.cancel(env.item().ref, "not wanted")

    assert env.reconcile().kinds() == [RepairKind.RUN_CANCELLED]
    assert env.reconcile().kinds() == []

    assert run.state.type is (StateType.CANCELLING if started else StateType.CANCELLED)
    assert env.item().state is ItemState.CANCELLED


def test_run_of_a_ticket_gone_from_the_tracker_is_cancelled(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    env.add()
    run = env.submit()
    monkeypatch.setattr(env.tracker, "get", lambda ref: None)

    assert env.reconcile().kinds() == [RepairKind.RUN_CANCELLED]
    assert run.state.type is StateType.CANCELLED


def test_tracker_failure_cancels_nothing(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    env.add()
    run = env.submit()

    def fail(ref: ItemRef) -> WorkItem | None:
        raise TrackerUnavailable("locked")

    monkeypatch.setattr(env.tracker, "get", fail)
    out = env.reconcile()

    assert out.kinds() == []
    assert out.skipped == [f"ticket of {_key()}: locked"]
    assert run.state.type is StateType.SCHEDULED


def test_run_of_another_installation_is_left_alone(env: Env) -> None:
    env.add()
    run = env.submit()
    env.config = _config(bridge={"installation": "other1"})

    assert env.reconcile().kinds() == []
    assert run.state.type is StateType.SCHEDULED


# ----------------------------------------------------------------------- logins and routes


def _report(
    env: Env,
    host: str,
    *,
    failed_at: datetime | None = None,
    routes: tuple[str, ...] = ("default",),
    accepting: bool = True,
) -> None:
    runner = RunnerStatus(
        type="claude_agent",
        available=True,
        authenticated=failed_at is None,
        auth_failed_at=failed_at,
    )
    env.io.publish_host_report(
        HostReport(
            host=host,
            ts=env.clock[0],
            accepting=accepting,
            routes=list(routes),
            slots=SlotInfo(limit=2, used=0),
            runners={"claude": runner},
        )
    )


def test_auth_expired_notice_once_per_host_runner(env: Env) -> None:
    _report(env, "host-a", failed_at=T0)
    _report(env, "host-b", failed_at=T0)

    assert env.reconcile().kinds() == [RepairKind.AUTH_EXPIRED] * 2
    env.advance(7200)  # well past the notice cooldown
    _report(env, "host-a", failed_at=T0 + timedelta(seconds=5))  # flagged again, same outage
    assert env.reconcile().kinds() == []

    sent = _notices(env, "auth_expired")
    assert [n.facts["host"] for n in sent] == ["host-a", "host-b"]
    assert all("torca worker check --probe" in n.body_md for n in sent)

    _report(env, "host-a")  # logged in again
    assert env.reconcile().kinds() == []
    env.advance(60)
    _report(env, "host-a", failed_at=env.clock[0])
    assert env.reconcile().kinds() == [RepairKind.AUTH_EXPIRED]
    assert len(_notices(env, "auth_expired")) == 3


def test_auth_notice_of_the_report_flow_is_not_repeated(env: Env) -> None:
    env.advance(30)
    env.store.mark_notified("auth_expired:host-a:claude", env.clock[0])
    _report(env, "host-a", failed_at=T0)
    env.advance(7200)

    assert env.reconcile().kinds() == []
    assert env.notifier.sent() == []


def _gpu_config() -> TorcaConfig:
    """Project ``api`` runs on route ``gpu``, which host-a does not serve."""
    return _config(
        reconcile={"route_starved_after_s": 900},
        routes={"gpu": {}},
        projects={
            "api": {
                "repo": "https://example.com/example-org/api.git",
                "publisher": "github",
                "route": "gpu",
            }
        },
    )


def test_route_starved_once(env: Env) -> None:
    env.config = _gpu_config()
    env.add()  # a ready ticket waits for "gpu"
    _report(env, "host-a")  # serves "default" only

    assert env.reconcile().kinds() == []
    env.advance(900)
    _report(env, "host-a")
    assert env.reconcile().kinds() == []
    env.advance(1)
    _report(env, "host-a")
    assert env.reconcile().repairs[0].subject == "gpu"
    env.advance(7200)
    _report(env, "host-a")
    assert env.reconcile().kinds() == []
    assert len(_notices(env, "route_starved")) == 1

    _report(env, "host-b", routes=("gpu",))  # served again, then lost again
    assert env.reconcile().kinds() == []
    env.advance(3600)
    _report(env, "host-a")
    assert env.reconcile().kinds() == []
    env.advance(901)
    _report(env, "host-a")
    assert env.reconcile().kinds() == [RepairKind.ROUTE_STARVED]
    assert len(_notices(env, "route_starved")) == 2


def test_route_no_ticket_waits_for_is_not_starved(env: Env) -> None:
    """SPEC §8.4 step 3: the notice is about a ticket that cannot run, not an idle route."""
    env.config = _gpu_config()
    _report(env, "host-a")  # serves "default" only; no ticket at all
    env.reconcile()
    env.advance(3600)
    _report(env, "host-a")

    assert env.reconcile().kinds() == []
    assert _notices(env, "route_starved") == []


def test_route_of_a_project_behind_a_busy_one_is_starved(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """More ready ``api`` tickets than the window, all above ``ml``'s: ``ml`` still counts."""
    monkeypatch.setattr("torca.core.reconcile.READY_LIMIT", 5)
    env.config = _config(
        reconcile={"route_starved_after_s": 900},
        routes={"gpu": {}},
        projects={
            "api": {"repo": "https://example.com/example-org/api.git", "publisher": "github"},
            "ml": {
                "repo": "https://example.com/example-org/ml.git",
                "publisher": "github",
                "route": "gpu",
            },
        },
    )
    for n in range(8):
        env.store.add_ticket(project="api", title=f"api {n}", created_by="cli:tester", priority=60)
    env.store.add_ticket(project="ml", title="train", created_by="cli:tester")
    _report(env, "host-a")  # serves "default" only

    env.reconcile()
    env.advance(901)
    _report(env, "host-a")

    assert env.reconcile().repairs[0].subject == "gpu"


@pytest.mark.parametrize("accepting", [True, False], ids=["stale", "not-accepting"])
def test_route_of_a_stale_or_unhealthy_host_is_starved(env: Env, accepting: bool) -> None:
    env.config = _config(reconcile={"route_starved_after_s": 900})
    env.add()  # a ready ticket waits for "default"
    _report(env, "host-a", accepting=accepting)
    env.advance(91)  # a report is fresh for three intervals of 30 s

    env.reconcile()
    env.advance(901)

    assert env.reconcile().kinds() == [RepairKind.ROUTE_STARVED]


# ------------------------------------------------------------------------- forge outages


BRANCH = "torca/1-fix-login/r1"


def _superseded(env: Env, ticket_id: int = 1, pr_url: str = PR) -> None:
    """A rebuild of ticket ``ticket_id`` replaced the pull request ``pr_url``."""
    env.store.append_event(
        landing_act.SUPERSEDED,
        dedup_key=f"{landing_act.SUPERSEDED}:{ticket_id}:{BRANCH}",
        ticket_id=ticket_id,
        data={"branch": BRANCH, "pr_url": pr_url},
    )


def _rebuild(env: Env, run: int, ticket_id: int = 1) -> None:
    env.store.append_event(
        landing_act.REBUILD,
        dedup_key=f"{landing_act.REBUILD}:{ticket_id}:{run}",
        ticket_id=ticket_id,
        data={"run": run},
    )


def _landed_checked(env: Env, run: int, ticket_id: int = 1) -> None:
    env.store.append_event(
        LANDED_CHECKED,
        dedup_key=f"{LANDED_CHECKED}:{ticket_id}:{run}",
        ticket_id=ticket_id,
        data={"run": run},
    )


def _blocked_by_closed_superseded(env: Env, ticket_id: int = 1) -> None:
    out = env.reconcile()
    assert RepairKind.PR_CLOSED in out.kinds()
    assert env.item(ticket_id).state is ItemState.BLOCKED
    note = " ".join(e.body or "" for e in env.store.ticket_events(ticket_id))
    assert "closed after a rebuild replaced it" in note
    assert f"torca ticket requeue {ticket_id}" in note
    assert f"torca ticket cancel {ticket_id}" in note


def test_superseded_pr_close_blocks_a_ticket_with_nothing_pending(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    env.publisher.states[BRANCH] = "closed"

    _blocked_by_closed_superseded(env)


@pytest.mark.parametrize("pending", ["queued", "ended-unchecked"])
def test_superseded_pr_close_with_own_rebuild_pending_not_blocked(env: Env, pending: str) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    _rebuild(env, 2 if pending == "queued" else 1)  # run 2 is not claimed yet; run 1 just ended
    env.publisher.states[BRANCH] = "closed"

    out = env.reconcile()

    assert RepairKind.PR_CLOSED not in out.kinds()
    assert env.item().state is ItemState.IN_REVIEW


def test_superseded_pr_close_with_merge_run_queued_not_blocked(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    env.store.append_event(
        landing_act.MERGE_QUEUED,
        dedup_key=f"{landing_act.MERGE_QUEUED}:1:2",
        ticket_id=1,
        data={"run": 2},
    )
    env.publisher.states[BRANCH] = "closed"

    env.reconcile()

    assert env.item().state is ItemState.IN_REVIEW


def test_fix_ticket_on_a_superseded_pr_is_blocked_when_it_closes(env: Env) -> None:
    """Ticket 1 opened the pull request and was rebuilt; fix ticket 2 pushes to it."""
    env.add()
    env.add("Fix the fix")
    env.in_review(2, BRANCH)
    _superseded(env, ticket_id=1)
    _rebuild(env, 2, ticket_id=1)  # the rebuild belongs to ticket 1, not to ticket 2
    env.publisher.states[BRANCH] = "closed"

    _blocked_by_closed_superseded(env, ticket_id=2)


def test_own_earlier_rebuild_that_superseded_the_pr_does_not_keep_the_ticket(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    _rebuild(env, 1)
    _landed_checked(env, 1)
    env.publisher.states[BRANCH] = "closed"

    _blocked_by_closed_superseded(env)


@dataclass
class SnapshotPublisher(ScriptedPublisher):
    """A publisher that reads the open pull requests at once (none are open)."""

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        return OpenPulls()


def test_settled_pr_does_not_hide_a_stuck_ticket(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    env.store.append_event(
        pull_snapshots.SETTLED,
        dedup_key=f"{pull_snapshots.SETTLED}:{PR}:0",
        ticket_id=1,
        data={"pr_url": PR, "why": "closed and superseded"},
    )
    env.publisher = SnapshotPublisher(states={BRANCH: "closed"})

    _blocked_by_closed_superseded(env)


def test_settled_pr_with_a_pending_rebuild_costs_no_call(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    _rebuild(env, 2)
    env.publisher = SnapshotPublisher(states={BRANCH: "closed"})

    env.reconcile()  # asks once and settles
    first = len(env.publisher.calls)
    env.reconcile()
    env.reconcile()

    assert env.item().state is ItemState.IN_REVIEW
    assert len(env.publisher.calls) == first


def test_superseded_pr_that_was_merged_is_done(env: Env) -> None:
    env.add()
    env.in_review(1, BRANCH)
    _superseded(env)
    env.publisher.states[BRANCH] = "merged"

    env.reconcile()

    assert env.item().state is ItemState.DONE


@pytest.mark.parametrize("state", ["merged", "closed"])
def test_cancelled_in_review_ticket_stays_cancelled(env: Env, state: PullRequestState) -> None:
    env.add()
    env.in_review(1, BRANCH)
    env.tracker.cancel(env.item().ref, "cancelled by torca ticket cancel")
    env.publisher.states[BRANCH] = state

    out = env.reconcile()

    assert env.item().state is ItemState.CANCELLED
    assert out.kinds() == []
    assert env.item().extra.get("pr_url") == PR


@pytest.mark.parametrize("state", ["open", "merged", "closed"])
def test_cancelled_blocked_ticket_with_a_pull_request_stays_cancelled(
    env: Env, state: PullRequestState
) -> None:
    env.add()
    env.in_review(1, BRANCH)
    env.tracker.set_state(env.item().ref, ItemState.BLOCKED, "gate failed")
    env.tracker.cancel(env.item().ref, "cancelled by torca ticket cancel")
    env.publisher.states[BRANCH] = state

    env.reconcile()
    env.reconcile()

    assert env.item().state is ItemState.CANCELLED
    assert env.item().extra.get("pr_url") == PR
