"""One intake pass on the real torca tickets tracker and the Prefect double (SPEC §3.3, §3.6)."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

from torca import faults, queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.contracts.jobspec import JobSpec
from torca.contracts.parts import ItemRef
from torca.core.intake import IntakeDeps, intake_pass
from torca.faults import ENV_VAR, FaultInjected
from torca.model import ItemState, Pause, PauseReason
from torca.plugins import ClaimResult, TrackerUnavailable, WorkItem
from torca.prefect_io import JOB_DEPLOYMENT, RunInfo, StateType
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
INSTALLATION = "inst01"


def _config(**intake: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
            },
            "intake": intake,
        }
    )


class LoggedTracker(TicketsTracker):
    """torca tickets that records the calls intake makes."""

    def __init__(self, store: Store, log: list[str]) -> None:
        super().__init__(store=store)
        self.log = log
        self.lose_confirm = False
        self.unavailable = False

    def list_ready(self, limit: int) -> list[WorkItem]:
        if self.unavailable:
            raise TrackerUnavailable("ticket store is busy: FAKE")
        return super().list_ready(limit)

    def claim(self, item: WorkItem, claim_id: str, run: int) -> ClaimResult:
        self.log.append(f"claim {item.ref.id} r{run}")
        return super().claim(item, claim_id, run)

    def confirm_claim(self, ref: ItemRef, claim_id: str) -> bool:
        self.log.append(f"confirm_claim {ref.id}")
        return False if self.lose_confirm else super().confirm_claim(ref, claim_id)

    def release(
        self,
        ref: ItemRef,
        claim_id: str,
        to: Literal["ready", "blocked", "retry"],
        reason_md: str,
        counted: Literal["attempt", "infra", "none"],
    ) -> None:
        self.log.append(f"release {ref.id} to={to} counted={counted}")
        super().release(ref, claim_id, to, reason_md, counted)


class LoggedPrefect(FakePrefectIO):
    def __init__(self, log: list[str]) -> None:
        super().__init__(installation=INSTALLATION, clock=lambda: NOW)
        self.log = log

    def submit_job(
        self,
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo:
        self.log.append(f"submit_job {spec.job_key}")
        return super().submit_job(spec, scheduled_time, queue=queue, machines=machines)


class Env:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.log: list[str] = []
        self.store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
        self.tracker = LoggedTracker(self.store, self.log)
        self.prefect = LoggedPrefect(self.log)
        self.config = _config()
        original = self.store.append_event

        def append_event(type: str, **kwargs: Any) -> bool:
            self.log.append(f"event {type}")
            return original(type, **kwargs)

        monkeypatch.setattr(self.store, "append_event", append_event)
        real_hit = faults.hit

        def hit(point: str) -> None:
            self.log.append(f"fault {point}")
            real_hit(point)

        monkeypatch.setattr(faults, "hit", hit)
        monkeypatch.delenv(ENV_VAR, raising=False)

    def deps(self) -> IntakeDeps:
        return IntakeDeps(
            config=self.config,
            tracker=self.tracker,
            prefect=self.prefect,
            store=self.store,
            clock=lambda: NOW,
        )

    def add(self, title: str = "Fix the login", project: str = "api", **kw: Any) -> ItemRef:
        ticket = self.store.add_ticket(
            project=project, title=title, created_by="cli:octo-maintainer", **kw
        )[0]
        return ItemRef(tracker="tickets", id=str(ticket.id))

    def host(self, name: str = "host-a", routes: tuple[str, ...] = ("default",), limit: int = 1):
        self.prefect.publish_host_report(
            HostReport(
                host=name,
                ts=NOW - timedelta(seconds=5),
                accepting=True,
                routes=list(routes),
                slots=SlotInfo(limit=limit, used=0),
                runners={
                    "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
                },
            )
        )

    def item(self, ref: ItemRef) -> WorkItem:
        found = self.tracker.get(ref)
        assert found is not None
        return found


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Env:
    return Env(tmp_path, monkeypatch)


# --------------------------------------------------------------------- acceptance criteria


def test_claim_confirm_submit_order(env: Env) -> None:
    env.host()
    ref = env.add()
    key = f"torca:{INSTALLATION}:tickets:{ref.id}:r1"

    done = intake_pass(env.deps())

    assert [c.spec.job_key for c in done.selected] == [key]
    assert env.log == [
        f"claim {ref.id} r1",
        f"confirm_claim {ref.id}",
        "fault intake.after_claim",
        f"submit_job {key}",
        "event item.claimed",
        "event job.submitted",
    ]
    item = env.item(ref)
    assert item.state is ItemState.CLAIMED
    assert item.runs == 1
    run = env.prefect.run_by_key(key)
    assert run is not None
    assert run.work_queue_name == "default@claude"
    events = [e for e in env.store.list_events(int(ref.id)) if e.type != "ticket.added"]
    assert [e.type for e in events] == ["item.claimed", "job.submitted"]
    assert all(e.job_key == key for e in events)
    assert events[1].data["flow_run_id"] == run.id


def test_lost_confirm_skips_submit(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    env.host()
    ref = env.add()
    env.tracker.lose_confirm = True

    with caplog.at_level(logging.INFO, logger="torca.core.intake"):
        done = intake_pass(env.deps())

    assert done.selected == []
    assert done.waiting[ref].startswith("lost claim")
    assert "lost claim" in caplog.text
    assert env.log == [f"claim {ref.id} r1", f"confirm_claim {ref.id}"]
    assert env.prefect.runs == {}
    assert [e for e in env.store.list_events() if e.type != "ticket.added"] == []


def test_tracker_unavailable_skips_pass(env: Env, caplog: pytest.LogCaptureFixture) -> None:
    env.host()
    env.add()
    env.tracker.unavailable = True

    with caplog.at_level(logging.WARNING, logger="torca.core.intake"):
        done = intake_pass(env.deps())

    assert done.selected == []
    assert done.waiting == {}
    assert "intake pass skipped" in caplog.text
    assert env.log == []
    assert env.prefect.runs == {}


def test_dry_run_writes_nothing_and_returns_reasons(env: Env) -> None:
    env.host(limit=1)
    env.config = _config(lookahead=1)
    first = env.add("first", priority=90)
    second = env.add("second", priority=50)
    third = env.add("third", priority=10)
    stray = env.add("no project", project="other")
    db_before = (
        env.store.path.read_bytes(),
        [env.store.ticket_events(int(r.id)) for r in (first, second, third, stray)],
    )

    done = intake_pass(env.deps(), dry_run=True)

    # One free slot plus a look-ahead of one: two tickets would start.
    assert [c.item.ref for c in done.selected] == [first, second]
    assert done.waiting == {third: "look-ahead full", stray: "no project matches"}
    assert env.log == []
    assert env.prefect.runs == {}
    assert [e for e in env.store.list_events() if e.type != "ticket.added"] == []
    for ref in (first, second, third, stray):
        item = env.item(ref)
        assert (item.state, item.runs) == (ItemState.READY, 0)
    after = [env.store.ticket_events(int(r.id)) for r in (first, second, third, stray)]
    assert after == db_before[1]


def test_run_number_from_ticket(env: Env) -> None:
    env.host()
    ref = env.add()
    for run, claim_id in ((1, "c1"), (2, "c2")):
        assert env.tracker.claim(env.item(ref), claim_id, run).ok
        env.tracker.release(ref, claim_id, to="ready", reason_md="FAKE", counted="none")
    assert env.item(ref).runs == 2
    env.log.clear()

    done = intake_pass(env.deps())

    (chosen,) = done.selected
    assert chosen.spec.job_key == f"torca:{INSTALLATION}:tickets:{ref.id}:r3"
    assert chosen.spec.run == 3
    assert chosen.spec.branch.endswith("/r3")
    assert env.item(ref).runs == 3
    assert env.prefect.run_by_key(chosen.spec.job_key) is not None


# ------------------------------------------------------------------------- other behaviour


def test_permanent_submit_error_releases_to_ready(env: Env) -> None:
    env.host()
    ref = env.add()
    env.prefect.deployments.discard(JOB_DEPLOYMENT)

    done = intake_pass(env.deps())

    assert done.selected == []
    assert done.waiting[ref].startswith("submit failed:")
    assert env.log[-2:] == [f"release {ref.id} to=ready counted=none", "event item.released"]
    item = env.item(ref)
    assert (item.state, item.runs, item.attempts, item.infra_failures) == (
        ItemState.READY,
        1,
        0,
        0,
    )
    assert item.extra["claim_id"] is None
    # The next pass uses the next run number.
    env.prefect.add_deployment(JOB_DEPLOYMENT)
    (chosen,) = intake_pass(env.deps()).selected
    assert chosen.spec.run == 2


def test_prefect_unavailable_keeps_claim_and_stops_pass(env: Env) -> None:
    env.host(limit=2)
    first = env.add("first", priority=90)
    second = env.add("second", priority=10)
    real_submit = env.prefect.submit_job

    def down(
        spec: JobSpec,
        scheduled_time: datetime | None = None,
        *,
        queue: str | None = None,
        machines: bool = False,
    ) -> RunInfo:
        env.prefect.unavailable = True
        return real_submit(spec, scheduled_time, queue=queue, machines=machines)

    env.prefect.submit_job = down  # type: ignore[method-assign]

    done = intake_pass(env.deps())

    assert done.selected == []
    assert done.waiting[first] == "claimed, submit pending: Prefect unavailable"
    assert done.waiting[second] == "not tried: claimed, submit pending: Prefect unavailable"
    # The claim stays for the reconciler, which resubmits with the same key.
    assert env.item(first).state is ItemState.CLAIMED
    assert env.item(second).state is ItemState.READY
    assert [e for e in env.store.list_events() if e.type != "ticket.added"] == []


def test_crash_after_claim_leaves_claim_for_reconciler(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    env.host()
    ref = env.add()
    monkeypatch.setenv(ENV_VAR, '{"intake.after_claim": "raise"}')

    with pytest.raises(FaultInjected):
        intake_pass(env.deps())

    item = env.item(ref)
    assert item.state is ItemState.CLAIMED
    assert item.runs == 1
    assert env.prefect.runs == {}
    # The ticket is no longer ready, so a second pass does not claim it again.
    monkeypatch.delenv(ENV_VAR)
    assert intake_pass(env.deps()).selected == []
    assert env.item(ref).runs == 1


def test_paused_and_unstarted_runs_limit_the_pass(env: Env) -> None:
    env.host(limit=0)
    env.config = _config(lookahead=2)
    a = env.add("a", priority=90)
    b = env.add("b", priority=50)
    (first,) = intake_pass(env.deps()).selected[:1]
    assert first.item.ref == a
    # Both runs are still Scheduled, so the look-ahead of 2 is used up.
    c = env.add("c", priority=99)
    assert intake_pass(env.deps(), dry_run=True).waiting[c] == "look-ahead full"
    assert env.item(b).state is ItemState.CLAIMED

    pause = Pause.model_validate(
        {"scope": "repo:api", "reason": PauseReason.MANUAL, "since": NOW, "set_by": "cli:FAKE"}
    )
    env.prefect.update_pauses(lambda e: e.model_copy(update={"pauses": [pause]}))
    assert intake_pass(env.deps(), dry_run=True).waiting[c].startswith("paused: repo:api")


def test_resolve_failure_is_a_reason(env: Env) -> None:
    env.host()
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {
                    "repo": "https://example.org/acme/api.git",
                    "publisher": "github",
                    "route": "missing",
                },
            },
        }
    )
    ref = env.add()

    done = intake_pass(env.deps(), dry_run=True)

    assert done.selected == []
    assert done.waiting[ref].startswith("cannot resolve:")


def test_dry_run_shows_quota_reserve_reason(env: Env) -> None:
    env.host()
    ref = env.add("near the limit")
    resets = NOW + timedelta(hours=2)
    env.store.upsert_quota_windows("anthropic/main", [("five_hour", 0.85, resets)], seen_at=NOW)

    # Off by default: the stored window changes nothing.
    assert [c.item.ref for c in intake_pass(env.deps(), dry_run=True).selected] == [ref]

    env.config = env.config.model_copy(
        update={"quota": env.config.quota.model_copy(update={"reserve": 0.8})}
    )
    done = intake_pass(env.deps(), dry_run=True)
    assert done.selected == []
    assert done.waiting[ref] == (
        f"quota reserve: anthropic/main five_hour 85% >= 80% until {resets.isoformat()}"
    )


def test_ticket_overlapping_an_inflight_one_waits(env: Env) -> None:
    env.host(limit=3)
    running = env.add("running", touches=["src/app/"])
    assert env.tracker.claim(env.item(running), "c1", 1).ok
    reviewed = env.add("in review")
    with env.store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ? WHERE id = ?", (ItemState.IN_REVIEW.value, reviewed.id)
        )
    env.store.append_event(
        "job.finished",
        job_key=f"torca:{INSTALLATION}:tickets:{reviewed.id}:r1",
        ticket_id=int(reviewed.id),
        data={"changed_files": ["docs/guide.md"]},
    )
    by_touches = env.add("by touches", touches=["src/app/x.py"])
    by_changed = env.add("by changed files", touches=["docs/*.md"])
    free = env.add("free", touches=["src/lib/y.py"])
    untouched = env.add("no touches")

    done = intake_pass(env.deps(), dry_run=True)

    assert [c.item.ref for c in done.selected] == [free, untouched]
    assert done.waiting == {
        by_touches: f"overlaps ticket {running.id}: src/app/x.py",
        by_changed: f"overlaps ticket {reviewed.id}: docs/*.md",
    }


def test_queue_limit_counts_unfinished_runs_per_queue(env: Env) -> None:
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
            },
        }
    )
    queue_store.ensure_route_queues(env.store, env.config)
    queue_store.add_queue(env.store, "web-q", max_running=1, actor="cli:test")
    queue_store.assign_queue(env.store, "web-q", projects=["web"], actor="cli:test")
    env.host(limit=5)
    web_old = env.add(project="web")
    assert [c.item.ref for c in intake_pass(env.deps()).selected] == [web_old]
    run = env.prefect.run_by_key(f"torca:{INSTALLATION}:tickets:{web_old.id}:r1")
    assert run is not None
    env.prefect.set_run_state(run.id, StateType.RUNNING)

    web_new = env.add(project="web")
    api = env.add(project="api")
    done = intake_pass(env.deps(), dry_run=True)

    assert [c.item.ref for c in done.selected] == [api]
    assert done.waiting[web_new] == "queue web-q is at its limit of 1"


def test_busy_project_does_not_hide_others_from_the_window(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    # More ready api tickets than the window holds, all above web's priority: without a
    # per-project window web is never read, so its fair share cannot give it a turn.
    monkeypatch.setattr("torca.core.intake.READY_LIMIT", 10)
    env.config = TorcaConfig.model_validate(
        {
            "bridge": {"installation": INSTALLATION},
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
            },
        }
    )
    queue_store.ensure_route_queues(env.store, env.config)
    queue_store.add_queue(env.store, "web-q", actor="cli:test")
    queue_store.assign_queue(env.store, "web-q", projects=["web"], actor="cli:test")
    env.host(limit=2)  # with the default lookahead: four starts
    busy = [env.add(f"api {n}", project="api", priority=60) for n in range(12)]
    web = [env.add(f"web {n}", project="web", priority=50) for n in range(3)]

    done = intake_pass(env.deps(), dry_run=True)

    assert [c.item.ref for c in done.selected] == [busy[0], web[0], busy[1], web[1]]
