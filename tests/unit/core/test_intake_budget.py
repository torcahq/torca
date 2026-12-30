"""Intake turns a reached budget (``[budget]`` or a queue's) into a ``budget`` pause and one
``budget_reached`` notice."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from torca import queue_store
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import BUDGET_SET_BY, EVENT_BUDGET_PAUSED, IntakeDeps, intake_pass
from torca.core.report import FINISHED_EVENT
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.plugins import CheckResult, Notification
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
MIDNIGHT = datetime(2026, 6, 2, tzinfo=UTC)
INSTALLATION = "inst01"


class Recorder:
    """A notification channel that keeps what it was sent."""

    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def send(self, n: Notification) -> bool:
        self.sent.append(n)
        return True

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True)


class Env:
    def __init__(self, tmp_path: Path, budget: dict[str, Any], queue_budget: dict[str, Any]):
        self.now = NOW
        self.store = Store(tmp_path / DB_NAME, clock=lambda: self.now)
        self.tracker = TicketsTracker(store=self.store)
        self.prefect = FakePrefectIO(installation=INSTALLATION, clock=lambda: self.now)
        self.channel = Recorder()
        self.config = TorcaConfig.model_validate(
            {
                "bridge": {"installation": INSTALLATION},
                "publishers": {"github": {"type": "github"}},
                "budget": budget,
                "projects": {
                    "api": {
                        "repo": "https://example.org/acme/api.git",
                        "publisher": "github",
                    },
                    "web": {"repo": "https://example.org/acme/web.git", "publisher": "github"},
                },
            }
        )
        # The project `api` has its own queue (with the budget windows given); `web` is in the
        # default queue. An anchor ticket per project (held: never started) carries the finished
        # jobs, so that a queue counts the jobs of the tickets it holds.
        queue_store.ensure_route_queues(self.store, self.config)
        self.queue = queue_store.add_queue(
            self.store, "gold", projects=["api"], config=self.config, actor="cli:octo"
        ).queue
        if queue_budget:
            queue_store.set_queue(self.store, "gold", budget=queue_budget, actor="cli:octo")
        self.anchor = {
            p: self.store.add_ticket(
                project=p, title="Anchor", created_by="cli:octo", state=ItemState.HELD
            )[0].id
            for p in ("api", "web")
        }
        self.prefect.publish_host_report(
            HostReport(
                host="host-a",
                ts=NOW - timedelta(seconds=5),
                accepting=True,
                routes=["default"],
                slots=SlotInfo(limit=10, used=0),
                runners={
                    "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
                },
            )
        )

    def deps(self) -> IntakeDeps:
        return IntakeDeps(
            config=self.config,
            tracker=self.tracker,
            prefect=self.prefect,
            store=self.store,
            clock=lambda: self.now,
            notifiers={"test": self.channel},
        )

    def finished(self, project: str = "api", n: int = 1, cost_usd: float | None = None) -> None:
        for _ in range(n):
            data: dict[str, Any] = {"project": project, "outcome": "success"}
            if cost_usd is not None:
                data["cost_usd"] = cost_usd
            self.store.append_event(FINISHED_EVENT, ticket_id=self.anchor[project], data=data)

    def add(self, project: str = "api") -> None:
        self.store.add_ticket(project=project, title="Fix the login", created_by="cli:octo")

    def budget_pauses(self) -> list[Any]:
        return [p for p in self.prefect.read_pauses().pauses if p.reason is PauseReason.BUDGET]


def _env(tmp_path: Path, budget: dict[str, Any] | None = None, **queue: Any) -> Env:
    return Env(tmp_path, budget or {}, queue)


def test_reached_adds_pause_once(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=3)
    env.finished(n=3)
    env.add()

    first = intake_pass(env.deps())
    second = intake_pass(env.deps())

    pauses = env.budget_pauses()
    assert len(pauses) == 1
    pause = pauses[0]
    assert pause.scope == PauseScope("queue", env.queue.id)
    assert pause.until == MIDNIGHT
    assert pause.set_by == BUDGET_SET_BY
    assert pause.auto_resume
    assert pause.note.startswith("queue gold is over its day budget; set at 3 jobs")
    for done in (first, second):
        assert done.selected == []
        (reason,) = done.waiting.values()
        assert reason.startswith("queue gold is over its day budget; paused: queue gold")
    assert [e.data["jobs"] for e in env.store.list_events() if e.type == EVENT_BUDGET_PAUSED] == [3]


def test_under_budget_submits(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=3)
    env.finished(n=2)
    env.add()

    assert len(intake_pass(env.deps()).selected) == 1
    assert env.budget_pauses() == []
    assert env.channel.sent == []


def test_notice_once_per_window(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_usd=1.0)
    env.finished(cost_usd=0.6)
    env.finished(cost_usd=0.6)

    intake_pass(env.deps())
    env.finished(cost_usd=0.6)  # a running job finishes while paused
    intake_pass(env.deps())

    assert [n.kind for n in env.channel.sent] == ["budget_reached"]
    notice = env.channel.sent[0]
    assert notice.dedup_key == f"budget:queue:{env.queue.id}:day:2026-06-01T00:00:00+00:00"
    assert "queue gold is over its day budget" in notice.title
    assert (notice.facts["jobs"], notice.facts["usd"]) == ("2", "1.20")

    # The next day the window is fresh; reaching it again sends a new notice.
    env.now = MIDNIGHT + timedelta(hours=1)
    intake_pass(env.deps())
    assert len(env.channel.sent) == 1
    env.finished(n=2, cost_usd=0.6)
    intake_pass(env.deps())
    assert len(env.channel.sent) == 2
    assert env.channel.sent[1].dedup_key.endswith("2026-06-02T00:00:00+00:00")


def test_manual_resume_respected(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=2)
    env.finished(n=2)
    env.add()
    intake_pass(env.deps())
    assert len(env.budget_pauses()) == 1

    # `torca resume queue:gold` removes the pause.
    env.prefect.update_pauses(lambda e: e.model_copy(update={"pauses": []}))
    done = intake_pass(env.deps())
    assert len(done.selected) == 1
    assert env.budget_pauses() == []

    # Usage grows: the scope is paused again, without a second notice.
    env.finished()
    env.add()
    done = intake_pass(env.deps())
    assert done.selected == []
    (pause,) = env.budget_pauses()
    assert pause.note.startswith("queue gold is over its day budget; set at 3 jobs")
    assert len(env.channel.sent) == 1


def test_all_scope(tmp_path: Path) -> None:
    env = _env(tmp_path, {"month": {"max_jobs": 4}})
    env.finished("api", 2)
    env.finished("web", 2)
    env.add("api")
    env.add("web")

    done = intake_pass(env.deps())

    assert done.selected == []
    assert all(r.startswith("budget: all 4/4 jobs this month") for r in done.waiting.values())
    (pause,) = env.budget_pauses()
    assert pause.scope == PauseScope("all")
    assert pause.until == datetime(2026, 7, 1, tzinfo=UTC)
    assert env.channel.sent[0].facts["scope"] == "all"


def test_other_pause_left_alone(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=1)
    env.finished()
    manual = env_pause(PauseScope("queue", env.queue.id))
    env.prefect.update_pauses(lambda e: e.model_copy(update={"pauses": [*e.pauses, manual]}))

    intake_pass(env.deps())

    assert env.budget_pauses() == []
    assert env.channel.sent == []


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=1)
    env.finished()
    env.add()

    done = intake_pass(env.deps(), dry_run=True)

    assert done.selected == []
    (reason,) = done.waiting.values()
    assert reason.startswith("queue gold is over its day budget")
    assert env.budget_pauses() == []
    assert env.channel.sent == []


def test_window_tz(tmp_path: Path) -> None:
    env = _env(tmp_path, {"window_tz": "America/New_York"}, budget_day_jobs=1)
    env.finished()
    env.add()

    intake_pass(env.deps())

    (pause,) = env.budget_pauses()
    assert pause.until == datetime(2026, 6, 2, 4, 0, tzinfo=UTC)


def env_pause(scope: PauseScope) -> Pause:
    return Pause(scope=scope, reason=PauseReason.MANUAL, since=NOW, set_by="cli:octo")


@pytest.mark.parametrize("bad", [{"window_tz": "Mars/Base"}, {"day": {"max_jobs": 0}}])
def test_config_refuses(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError, match="budget"):
        TorcaConfig.model_validate({"budget": bad})


def test_a_queue_over_its_budget_stops_and_the_others_go_on(tmp_path: Path) -> None:
    env = _env(tmp_path, budget_day_jobs=2)
    env.finished("api", 2)
    env.add("api")
    env.add("web")

    done = intake_pass(env.deps())

    # `api` is in the queue `gold` that is over its budget; `web`, in the default queue, starts.
    assert [c.item.project for c in done.selected] == ["web"]
    (pause,) = env.budget_pauses()
    assert pause.scope == PauseScope("queue", env.queue.id)

    # It starts again at the end of the window: the pause ends then, and by itself.
    assert pause.until == MIDNIGHT
    assert pause.auto_resume
    assert not pause.active_at(MIDNIGHT)
