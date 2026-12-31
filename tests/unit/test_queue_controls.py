"""LEAN-QUEUE-CONTROLS: the line, the budget windows and the pause scopes of a queue."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

import torca.store as store_module
from torca import queue_store
from torca import queues as rules
from torca.config.schema import TorcaConfig
from torca.contracts.pauses import PausesEnvelope
from torca.model import Pause, PauseReason, PauseScope
from torca.store import DB_NAME, Store

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
STAMP = "%Y-%m-%dT%H:%M:%S.%fZ"
ME = "cli:octo@host"


def _config(**project_budget: dict[str, object]) -> TorcaConfig:
    projects = {
        name: {
            "repo": f"https://example.org/acme/{name}.git",
            "publisher": "github",
            **({"budget": project_budget[name]} if name in project_budget else {}),
        }
        for name in ("api", "web", "docs", "solo")
    }
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "projects": projects,
        }
    )


def _store_of_schema_26(path: Path) -> Store:
    """A store as migration 26 left it, written in SQL: today's code does not read an old store."""
    original = store_module.MIGRATIONS
    store_module.MIGRATIONS = original[:26]
    try:
        old = Store(path, clock=lambda: NOW)
    finally:
        store_module.MIGRATIONS = original
    stamp = NOW.strftime(STAMP)
    with old.transaction() as db:
        for queue_id, name, default, route in (
            ("q_route1", "default", 1, "default"),
            ("q_gold", "gold", 0, None),
            ("q_solo", "solo", 0, None),
        ):
            db.execute(
                "INSERT INTO queues (id, name, priority, weight, max_running, route, is_default,"
                " created_at, created_by, changed_at, changed_by)"
                " VALUES (?, ?, 'normal', 1, NULL, ?, ?, ?, ?, ?, ?)",
                (queue_id, name, route, default, stamp, ME, stamp, ME),
            )
        for project, queue_id in (("api", "q_gold"), ("web", "q_gold"), ("solo", "q_solo")):
            db.execute(
                "INSERT INTO project_queues (project, queue_id) VALUES (?, ?)", (project, queue_id)
            )
        # (project, priority, place stored per project, age in seconds): places of `api` and `web`
        # were numbered each in its own project's line.
        rows = [
            ("api", 50, -2, 90), ("api", 50, -1, 80), ("api", 50, 0, 10),
            ("web", 50, -1, 70), ("web", 50, 0, 60), ("web", 50, 0, 5),
            ("api", 80, 0, 20), ("docs", 50, 0, 40), ("docs", 50, -1, 30), ("solo", 50, 0, 1),
        ]  # fmt: skip
        for project, priority, place, age in rows:
            moment = datetime.fromtimestamp(NOW.timestamp() - age, UTC).strftime(STAMP)
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, place, state,"
                " created_by, created_at, updated_at, after_json, overrides_json)"
                " VALUES (?, 't', '', '[]', ?, ?, 'ready', ?, ?, ?, '[]', '{}')",
                (project, priority, place, ME, moment, moment),
            )
    return old


def _planner_order(store: Store, config: TorcaConfig) -> dict[str, list[int]]:
    """The line of each queue as the planner took it before this change: by priority, place, age
    and id of the rows themselves, queue by queue."""
    lookup = queue_store.queue_map(store, config)
    out: dict[str, list[int]] = {}
    rows = store.list_tickets()
    for t in sorted(rows, key=lambda t: (-t.priority, t.place, t.created_at, t.id)):
        out.setdefault(lookup.of(t).name, []).append(t.id)
    return out


def test_the_order_of_every_queue_is_the_same_after_the_migration(tmp_path: Path) -> None:
    config = _config()
    old = _store_of_schema_26(tmp_path / DB_NAME)
    with old.read() as db:
        before = [
            (r["project"], r["id"])
            for r in db.execute(
                "SELECT id, project FROM tickets ORDER BY priority DESC, place, created_at, id"
            )
        ]
    del old

    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)  # the migration to the newest schema runs
    with store.read() as db:
        assert [r["name"] for r in db.execute("PRAGMA table_info(queues)")][-5:-1] == list(
            rules.BUDGET_KEYS
        )
        assert db.execute("SELECT budget_done_at FROM queue_upgrade").fetchone()[0] is None
    expected = _planner_order(store, config)
    assert set(expected) == {"default", "gold", "solo"}
    assert len(expected["gold"]) == 7  # two repositories in one line

    for name, ids in expected.items():
        first = store.get_ticket(ids[0])
        assert first is not None
        line = [t.id for t in queue_store.line_in_store(store, config, first)]
        assert line == ids, name
    # The tickets in the order they had before are the tickets of the lines, queue by queue.
    in_order = {i for _, i in before}
    assert in_order == {i for ids in expected.values() for i in ids}
    gold = [i for p, i in before if p in ("api", "web")]
    assert gold == expected["gold"]


def test_project_windows_are_copied_to_a_queue_that_holds_only_that_project(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    config = _config(
        solo={"month": {"max_usd": 20}, "day": {"max_jobs": 3}},
        api={"day": {"max_jobs": 5}},  # its queue holds web too: not copied
        docs={"day": {"max_jobs": 1}},  # alone in the default queue: copied
    )
    _store_of_schema_26(tmp_path / DB_NAME)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)

    assert queue_store.fold_budgets(store, config) == []  # the fold of the projects is not done
    with store.transaction() as db:
        db.execute("UPDATE queue_upgrade SET done_at = '2026-06-01T00:00:00.000000Z'")
    changed = queue_store.fold_budgets(store, config)

    assert sorted(q.name for q in changed) == ["default", "solo"]
    solo = next(q for q in changed if q.name == "solo")
    assert next(q for q in changed if q.name == "default").budget_day_jobs == 1
    (lost,) = [r.getMessage() for r in caplog.records if "no longer applies" in r.getMessage()]
    assert lost.startswith("the budget of api no longer applies: its queue gold")
    assert "torca queue set gold --budget-day-usd" in lost
    assert (solo.budget_day_jobs, solo.budget_month_usd) == (3, 20.0)
    assert (solo.budget_day_usd, solo.budget_month_jobs) == (None, None)
    gold = queue_store.find_queue(store, "gold")[0]
    assert gold.budget_day_jobs is None
    (event,) = [e for e in queue_store.queue_events(store, solo.id) if e.what == "set"]
    assert event.actor == queue_store.UPGRADE_ACTOR
    assert event.new == {"budget_day_jobs": 3, "budget_month_usd": 20.0}
    assert queue_store.fold_budgets(store, config) == []  # once
    assert queue_store.find_queue(store, "solo")[0].budget_day_jobs == 3


@pytest.fixture
def store(tmp_path: Path) -> Store:
    s = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(s, _config())
    return s


def test_a_budget_change_is_one_event_and_the_same_value_writes_nothing(store: Store) -> None:
    queue_store.add_queue(store, "gold", actor=ME)

    change = queue_store.set_queue(
        store, "gold", budget={"budget_day_usd": 10, "budget_day_jobs": None}, actor=ME
    )
    assert change.changed
    assert change.detail == {"old": {"budget_day_usd": None}, "new": {"budget_day_usd": 10.0}}
    events = [e for e in queue_store.queue_events(store, change.queue.id) if e.what == "set"]
    assert [(e.actor, e.old, e.new) for e in events] == [
        (ME, {"budget_day_usd": None}, {"budget_day_usd": 10.0})
    ]

    again = queue_store.set_queue(store, "gold", budget={"budget_day_usd": 10.0}, actor=ME)
    assert not again.changed
    assert len([e for e in queue_store.queue_events(store, again.queue.id) if e.what == "set"]) == 1

    removed = queue_store.set_queue(store, "gold", budget={"budget_day_usd": None}, actor=ME)
    assert removed.changed
    assert removed.queue.budget_day_usd is None


@pytest.mark.parametrize(
    ("key", "value"),
    [("budget_day_usd", 0), ("budget_day_usd", -1), ("budget_month_jobs", 0),
     ("budget_month_jobs", 1.5), ("budget_day_jobs", float("nan")), ("budget_x", 1)],
)  # fmt: skip
def test_a_bad_budget_is_refused(store: Store, key: str, value: float) -> None:
    queue_store.add_queue(store, "gold", actor=ME)
    with pytest.raises(rules.QueueRuleError):
        queue_store.set_queue(store, "gold", budget={key: value}, actor=ME)


# ----------------------------------------------------------------------- pause scopes


def test_the_old_scope_is_read_as_repo_and_shown_as_repo() -> None:
    scope = PauseScope.parse("project:x")
    assert scope == PauseScope("repo", "x") == PauseScope("project", "x")  # type: ignore[arg-type]
    assert str(scope) == "repo:x"
    assert PauseScope.parse("repo:x") == scope


def test_workers_of_the_previous_version_still_see_a_repository_pause() -> None:
    """The envelope is what a worker reads (``torca_pauses``): its repository scope is written as
    ``project:<name>``, the form every worker knows (``torca.contracts.pauses.WIRE_REPO_KIND``),
    and a worker that knows only the old kinds reads it. No test runs a released worker against a
    pause; the old kinds are written out below."""
    pauses = [
        Pause(scope="repo:api", reason=PauseReason.MANUAL, since=NOW, set_by=ME),
        Pause(scope="host:worker-1", reason=PauseReason.MANUAL, since=NOW, set_by=ME),
        Pause(scope="queue:q_gold", reason=PauseReason.BUDGET, since=NOW, set_by="budget"),
    ]
    wire = PausesEnvelope(installation="inst01", pauses=pauses).model_dump(
        mode="json", by_alias=True
    )

    old_kinds = {"all", "project", "host", "runner", "account"}  # what the previous worker parses
    seen = [p["scope"] for p in wire["pauses"]]
    assert seen == ["project:api", "host:worker-1"]
    assert {s.partition(":")[0] for s in seen} <= old_kinds
    assert [p["scope"] for p in wire["queue_pauses"]] == ["queue:q_gold"]

    # And back: the Bridge reads its own envelope, and one an older Bridge wrote.
    back = PausesEnvelope.model_validate(wire)
    assert [str(p.scope) for p in back.pauses] == ["repo:api", "host:worker-1", "queue:q_gold"]
