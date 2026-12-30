"""One rule chooses what starts (LEAN-ONE-RULE, ``docs/ticket-queues.md``): the upgrade changes
no order, and the share between queues."""

# ruff: noqa: S311 - seeded random numbers make the tickets repeatable

from __future__ import annotations

import random
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

import torca.store as store_module
from torca import queue_store
from torca.cli.main import app
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import Pause, PauseReason, PauseScope, queue_key
from torca.prefect_io import JOB_DEPLOYMENT
from torca.store import DB_NAME, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
STAMP = "%Y-%m-%dT%H:%M:%S.%fZ"
ME = "cli:octo@host"

#: The five projects: weight and max running in the file; ``None`` is no limit.
FILE: dict[str, tuple[int, int | None]] = {
    "p1": (1, None),
    "p2": (2, None),
    "p3": (3, 3),
    "p4": (1, 2),
    "p5": (4, None),
}
#: What a person stored with `torca project set` before: weight of p2, no limit for p4.
STORED: dict[str, dict[str, int | None]] = {"p2": {"weight": 3}, "p4": {"max_running": None}}
RUNNING = {"p1": 2, "p3": 1, "p4": 1, "p5": 2}


def _fold(
    store: Store, config: TorcaConfig, pauses: list[Pause] | None = None
) -> tuple[list[queue_store.Queue], list[Pause]]:
    """The routes' queues, then the fold as the intake pass runs it; the pauses it copies."""
    copied: list[Pause] = []
    queue_store.ensure_route_queues(store, config)
    made = queue_store.fold_projects(store, config, pauses=pauses or [], copy_pauses=copied.extend)
    return made, copied


def _config() -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "intake": {"lookahead": 1, "max_claims_per_pass": 100},
            "projects": {
                name: {
                    "repo": f"https://example.org/acme/{name}.git",
                    "publisher": "github",
                    "weight": weight,
                    **({"max_running": cap} if cap else {}),
                }
                for name, (weight, cap) in FILE.items()
            },
        }
    )


def _stamp(minutes: int) -> str:
    return (NOW - timedelta(minutes=minutes)).strftime(STAMP)


def _tickets() -> list[tuple[str, int, str, int]]:
    """``(project, priority, state, age in minutes)``: 40 ready ones and the running ones."""
    rng = random.Random(6607)
    ready = [
        (f"p{1 + i % 5}", rng.choice((10, 50, 50, 50, 80)), "ready", rng.randrange(1, 900))
        for i in range(40)
    ]
    running = [(p, 50, "running", 1000 + i) for p, n in RUNNING.items() for i in range(n)]
    return [*running, *ready]


def _old_store(path: Path, *, queues_in_use: bool) -> tuple[Store, dict[str, str]]:
    """A store of the previous version (before migration 26), written in SQL: today's code does
    not read it. Returns it and the queue id of each project's tickets, as the version before had
    them."""
    import sqlite3

    previous = 25  # the schema before migration 26 (later migrations run on top of it)
    old = Store.__new__(Store)  # open it with the migrations of the version before only
    original = store_module.MIGRATIONS
    store_module.MIGRATIONS = original[:previous]
    try:
        old = Store(path, clock=lambda: NOW)
    finally:
        store_module.MIGRATIONS = original
    stamp = _stamp(0)
    queue_of: dict[str, str] = {}
    with old.transaction() as db:
        db.execute(
            "INSERT INTO queues (id, name, priority, weight, max_running, route, is_default,"
            " created_at, created_by, changed_at, changed_by)"
            " VALUES ('q_route1', 'default', 'normal', 1, NULL, 'default', 1, ?, 'torca:config',"
            " ?, 'torca:config')",
            (stamp, stamp),
        )
        db.execute(
            "INSERT INTO queue_events (queue_id, ts, actor, what, old_json, new_json)"
            " VALUES ('q_route1', ?, 'torca:config', 'add', '{}', '{}')",
            (stamp,),
        )
        for project in FILE:
            queue_of[project] = "q_route1"
        if queues_in_use:  # a person made one queue per project, with its weight and limit
            for i, (project, (weight, cap)) in enumerate(FILE.items()):
                queue_id = f"q_own{i}00"
                db.execute(
                    "INSERT INTO queues (id, name, priority, weight, max_running, is_default,"
                    " created_at, created_by, changed_at, changed_by)"
                    " VALUES (?, ?, 'normal', ?, ?, 0, ?, ?, ?, ?)",
                    (queue_id, project, weight, cap, stamp, ME, stamp, ME),
                )
                db.execute(
                    "INSERT INTO queue_events (queue_id, ts, actor, what, old_json, new_json)"
                    " VALUES (?, ?, ?, 'add', '{}', ?)",
                    (queue_id, stamp, ME, f'{{"weight": {weight}}}'),
                )
                db.execute(
                    "INSERT INTO project_queues (project, queue_id) VALUES (?, ?)",
                    (project, queue_id),
                )
                queue_of[project] = queue_id
        else:
            for project, values in STORED.items():
                for name, value in values.items():
                    db.execute(
                        "INSERT INTO project_settings (project, name, value, set_by, set_at)"
                        " VALUES (?, ?, ?, ?, ?)",
                        (project, name, value, ME, stamp),
                    )
        for project, priority, state, age in _tickets():
            db.execute(
                "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                " created_by, created_at, updated_at, after_json, overrides_json)"
                " VALUES (?, 't', '', '[]', ?, ?, ?, ?, ?, '[]', '{}')",
                (project, priority, state, ME, _stamp(age), _stamp(age)),
            )
    assert sqlite3.sqlite_version
    return old, queue_of


def _old_plan(
    ready: list[tuple[int, str, int, int]],
    weights: dict[str, int],
    caps: dict[str, int | None],
    running: dict[str, int],
    free: int,
) -> list[int]:
    """A copy of the planner before this change: the fair share over projects (one queue per
    project makes the queue rule the same). ``ready`` is ``(id, project, priority, age)``."""
    order = sorted(ready, key=lambda t: queue_key(t[2], 0, NOW - timedelta(minutes=t[3]), t[0]))
    rank = {t[0]: i for i, t in enumerate(order)}
    lines: dict[str, deque[tuple[int, str, int, int]]] = {}
    for t in order:
        lines.setdefault(t[1], deque()).append(t)
    taken = dict(running)
    started: list[int] = []
    while lines and len(started) < free:
        key = min(
            lines,
            key=lambda p: (taken.get(p, 0) / weights[p], -weights[p], rank[lines[p][0][0]]),
        )
        t = lines[key].popleft()
        if not lines[key]:
            del lines[key]
        cap = caps[key]
        if cap is not None and taken.get(key, 0) >= cap:
            continue
        taken[key] = taken.get(key, 0) + 1
        started.append(t[0])
    return started


def _new_starts(
    store: Store, config: TorcaConfig, free: int, run_queue: dict[str, str]
) -> list[int]:
    """The tickets the intake pass starts, in order, with ``free`` free slots; the running tickets
    have their runs, tagged with the queue they had before the upgrade."""
    deps = _deps(store, config, free, run_queue)
    return [int(c.item.ref.id) for c in intake_pass(deps, dry_run=True).selected]


def _deps(store: Store, config: TorcaConfig, free: int, run_queue: dict[str, str]) -> IntakeDeps:
    prefect = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    used = sum(RUNNING.values())
    prefect.publish_host_report(
        HostReport(
            host="worker-1",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=used + free, used=used),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    with store.read() as db:
        running = db.execute("SELECT id, project FROM tickets WHERE state = 'running'").fetchall()
    for row in running:
        created = prefect._create(
            JOB_DEPLOYMENT,
            parameters={},
            idempotency_key=f"old-{row['id']}",
            name=f"old-{row['id']}",
            tags=[
                "torca",
                f"torca-project:{row['project']}",
                f"torca-ticket:tickets/{row['id']}",
                "torca-route:default",
                "torca-runner:claude",
                f"torca-queue:{run_queue[row['project']]}",
            ],
            work_queue_name=None,
            scheduled_time=None,
        )
        from torca.prefect_io import StateType

        prefect.set_run_state(created.id, StateType.RUNNING)
    return IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: NOW,
    )


def _expected(
    store: Store, config: TorcaConfig, weights: dict[str, int], caps: Any, free: int
) -> list[int]:
    with store.read() as db:
        ready = [
            (
                r["id"],
                r["project"],
                r["priority"],
                round((NOW - _parse(r["created_at"])).total_seconds() / 60),
            )
            for r in db.execute("SELECT * FROM tickets WHERE state = 'ready'")
        ]
    return _old_plan(ready, weights, caps, RUNNING, free + 1)  # and one of look-ahead


def _stored(store: Store, project: str) -> str | None:
    with store.read() as db:
        return queue_store.stored_project_queue_in(db, project)


def _parse(text: str) -> datetime:
    return datetime.strptime(text, STAMP).replace(tzinfo=UTC)


@pytest.mark.parametrize("queues_in_use", [False, True], ids=["project rule", "queue rule"])
def test_the_upgrade_starts_the_same_tickets_in_the_same_order(
    tmp_path: Path, queues_in_use: bool
) -> None:
    config = _config()
    old, run_queue = _old_store(tmp_path / DB_NAME, queues_in_use=queues_in_use)
    weights = {p: w for p, (w, _) in FILE.items()}
    caps: dict[str, int | None] = {p: c for p, (_, c) in FILE.items()}
    if not queues_in_use:  # a value a person stored wins over the file
        weights["p2"] = 3
        caps["p4"] = None
    del old

    # Before the upgrade the old function chose; here its copy, from the same rows.
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    _fold(store, config)
    for free in range(1, 13):
        want = _expected(store, config, weights, caps, free)
        assert len(want) >= free
        assert _new_starts(store, config, free, run_queue) == want, f"free slots: {free}"


def test_a_project_rule_store_gets_one_queue_per_project_with_a_ticket(tmp_path: Path) -> None:
    config = _config()
    _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    made, _ = _fold(store, config)
    assert sorted(q.name for q in made) == ["p1", "p2", "p3", "p4", "p5"]
    by_name = {q.name: q for q in queue_store.list_queues(store)}
    assert by_name["p2"].weight == 3  # the stored weight, not the file's 2
    assert by_name["p3"].max_running == 3
    assert by_name["p4"].max_running is None  # the stored "no limit"
    assert {q.priority for q in made} == {"normal"}
    assert {q.origin for q in made} == {"person"}
    for name in ("p1", "p5"):
        assert _stored(store, name) == by_name[name].id
    assert by_name["default"].is_default
    assert by_name["default"].closed_at is None  # the default queue stays
    # The stored values stay in the store, unused.
    with store.read() as db:
        assert db.execute("SELECT count(*) FROM project_settings").fetchone()[0] == 2
    # Once only: a second pass makes and changes nothing.
    assert _fold(store, config)[0] == []
    with store.read() as db:
        before = db.execute("SELECT count(*) FROM queue_events").fetchone()[0]
    _fold(store, config)
    with store.read() as db:
        assert db.execute("SELECT count(*) FROM queue_events").fetchone()[0] == before


def test_a_queue_rule_store_keeps_its_queues(tmp_path: Path) -> None:
    config = _config()
    _old_store(tmp_path / DB_NAME, queues_in_use=True)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    before = [q.settings() for q in queue_store.list_queues(store)]
    assert _fold(store, config)[0] == []
    assert [q.settings() for q in queue_store.list_queues(store)] == before
    assert all(q.closed_at is None for q in queue_store.list_queues(store))


def test_empty_queues_of_the_old_rule_are_closed_not_deleted(tmp_path: Path) -> None:
    config = _config()
    old, _ = _old_store(tmp_path / DB_NAME, queues_in_use=False)
    stamp = _stamp(0)
    with old.transaction() as db:  # a queue of a route with no project and no ticket
        db.execute(
            "INSERT INTO queues (id, name, priority, weight, route, is_default, created_at,"
            " created_by, changed_at, changed_by) VALUES ('q_gpu001', 'gpu', 'normal', 1, 'gpu',"
            " 0, ?, 'torca:config', ?, 'torca:config')",
            (stamp, stamp),
        )
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    _fold(store, config)
    by_name = {q.name: q for q in queue_store.list_queues(store)}
    assert by_name["gpu"].closed_at is not None
    assert by_name["gpu"].deleted_at is None
    assert by_name["default"].closed_at is None
    events = queue_store.queue_events(store, "q_gpu001")
    assert [(e.what, e.actor) for e in events][-1] == ("close", "torca:upgrade")


def test_a_new_store_makes_no_queue_and_closes_none(tmp_path: Path) -> None:
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    config = _config()
    _fold(store, config)
    assert [q.name for q in queue_store.list_queues(store)] == ["default"]
    with store.read() as db:
        row = db.execute("SELECT in_use, done_at FROM queue_upgrade").fetchone()
    assert row["in_use"] == 0
    assert row["done_at"] is not None


def test_backup_and_restore_keep_the_upgrade(tmp_path: Path) -> None:
    from torca import backup
    from torca import restore as restore_module

    config = _config()
    _old_store(tmp_path / "data" / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / "data" / DB_NAME, clock=lambda: NOW)
    _fold(store, config)
    data = store.path.parent
    (tmp_path / "config").mkdir()
    folder, _ = backup.create_backup(data, tmp_path / "config", target=tmp_path / "backups")
    with store.transaction() as db:
        db.execute("DELETE FROM project_queues")
    restore_module.restore(restore_module.check(folder, data))
    restored = Store(store.path, clock=lambda: NOW)
    assert _stored(restored, "p1") is not None
    with restored.read() as db:
        assert db.execute("SELECT done_at FROM queue_upgrade").fetchone()[0] is not None


def _hold(store: Store, **columns: str) -> None:
    """What a person set with ``torca queue set`` on the route queue of the old store."""
    with store.transaction() as db:
        for name, value in columns.items():
            db.execute(f"UPDATE queues SET {name} = ? WHERE id = 'q_route1'", (value,))  # noqa: S608
            db.execute(
                "INSERT INTO queue_events (queue_id, ts, actor, what, old_json, new_json)"
                " VALUES ('q_route1', ?, ?, 'set', '{}', ?)",
                (_stamp(0), ME, f'{{"{name}": "x"}}'),
            )


def test_the_new_queues_take_the_machines_and_base_of_the_queue_they_came_from(
    tmp_path: Path,
) -> None:
    config = _config()
    _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    _hold(store, machines='["worker-1"]', base="develop")
    with store.transaction() as db:  # tickets a person moved: to a twin queue, to a different one
        for qid, name, machines in (
            ("q_twin01", "twin", '["worker-1"]'),
            ("q_other1", "other", '["worker-2"]'),
        ):
            db.execute(
                "INSERT INTO queues (id, name, priority, weight, is_default, created_at,"
                " created_by, changed_at, changed_by, machines, base) VALUES (?, ?, 'normal', 1,"
                " 0, ?, ?, ?, ?, ?, 'develop')",
                (qid, name, _stamp(0), ME, _stamp(0), ME, machines),
            )
        ids = [r[0] for r in db.execute("SELECT id FROM tickets WHERE project = 'p1' ORDER BY id")]
        db.execute(
            "INSERT INTO ticket_queues (ticket_id, queue_id) VALUES (?, 'q_twin01')", (ids[0],)
        )
        db.execute(
            "INSERT INTO ticket_queues (ticket_id, queue_id) VALUES (?, 'q_other1')", (ids[1],)
        )
    made, _ = _fold(store, config)
    assert made
    assert {(q.machines, q.base) for q in made} == {(("worker-1",), "develop")}
    p1 = next(q for q in made if q.name == "p1")
    with store.read() as db:
        moved = dict(db.execute("SELECT ticket_id, queue_id FROM ticket_queues").fetchall())
    assert ids[0] not in moved  # the twin has the same machines and base: the project's queue
    assert moved[ids[1]] == "q_other1"  # other machines: the person's choice stays
    assert p1.id not in moved.values()


@pytest.mark.parametrize("held_by", ["pause", "machines", "nothing"])
def test_a_ticket_keeps_the_queue_of_its_own_route_when_that_one_holds_it(
    tmp_path: Path, held_by: str
) -> None:
    config = TorcaConfig.model_validate(
        {**_config().model_dump(exclude_unset=True), "routes": {"slow": {}}}
    )
    _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(store, config)
    slow = next(q for q in queue_store.list_queues(store) if q.route == "slow")
    with store.transaction() as db:
        ids = [r[0] for r in db.execute("SELECT id FROM tickets WHERE project = 'p1' ORDER BY id")]
        db.execute(
            'UPDATE tickets SET overrides_json = \'{"route": "slow"}\' WHERE id = ?', (ids[0],)
        )
        if held_by == "machines":
            db.execute("UPDATE queues SET machines = '[\"worker-1\"]' WHERE id = ?", (slow.id,))
    pause = Pause(
        scope=PauseScope("queue", slow.id),
        reason=PauseReason.MANUAL,
        since=NOW - timedelta(hours=1),
        until=None,
        set_by=ME,
        note="hold",
    )
    made, _ = _fold(store, config, [pause] if held_by == "pause" else [])
    p1 = next(q for q in made if q.name == "p1")
    lookup = queue_store.queue_map(store, config)
    first, second = (store.get_ticket(i) for i in ids[:2])
    assert first is not None
    assert second is not None
    assert lookup.of(first).id == (p1.id if held_by == "nothing" else slow.id)
    assert lookup.of(second).id == p1.id
    assert (queue_store.find_queue(store, slow.id)[0].closed_at is None) == (held_by != "nothing")


def test_the_active_pauses_of_a_queue_go_to_the_queues_made_out_of_it(tmp_path: Path) -> None:
    config = _config()
    _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)

    def pause(scope: str, until: datetime | None) -> Pause:
        return Pause(
            scope=PauseScope.parse(scope),
            reason=PauseReason.MANUAL,
            since=NOW - timedelta(hours=1),
            until=until,
            set_by=ME,
            note="hold",
        )

    live = pause("queue:q_route1", None)
    over = pause("queue:q_route1", NOW - timedelta(minutes=1))
    other = pause("repo:p1", None)
    made, copied = _fold(store, config, [live, over, other])
    assert sorted(str(p.scope) for p in copied) == sorted(f"queue:{q.id}" for q in made)
    assert {(p.reason, p.set_by, p.until, p.note) for p in copied} == {
        (live.reason, live.set_by, None, "hold")
    }


def test_a_pause_that_cannot_be_copied_leaves_the_fold_undone(tmp_path: Path) -> None:
    config = _config()
    _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(store, config)
    held = Pause(
        scope=PauseScope("queue", "q_route1"), reason=PauseReason.MANUAL, since=NOW, set_by=ME
    )

    def fail(_: list[Pause]) -> None:
        raise OSError("prefect is down")

    with pytest.raises(OSError, match="prefect is down"):
        queue_store.fold_projects(store, config, pauses=[held], copy_pauses=fail)
    assert queue_store.fold_pending(store)
    assert [q.name for q in queue_store.list_queues(store)] == ["default"]


def test_the_intake_pass_folds_and_a_paused_queue_keeps_its_tickets_held(tmp_path: Path) -> None:
    config = _config()
    _, run_queue = _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(store, config)
    deps = _deps(store, config, 12, run_queue)
    # Only the running tickets are in the old queue's runs; pause the old queue.
    deps.prefect.update_pauses(
        lambda env: env.model_copy(
            update={
                "pauses": [
                    Pause(
                        scope=PauseScope("queue", "q_route1"),
                        reason=PauseReason.MANUAL,
                        since=NOW - timedelta(hours=1),
                        set_by=ME,
                    )
                ]
            }
        )
    )
    plan = intake_pass(deps)
    assert plan.selected == []
    assert not queue_store.fold_pending(store)
    new = {q.id for q in queue_store.list_queues(store) if q.id != "q_route1" and q.name[0] == "p"}
    scopes = {str(p.scope) for p in deps.prefect.read_pauses().pauses}
    assert scopes == {"queue:q_route1", *(f"queue:{i}" for i in new)}


def test_a_failing_fold_starts_nothing_and_is_logged_as_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    config = _config()
    _, run_queue = _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(store, config)
    deps = _deps(store, config, 12, run_queue)

    def boom(*_: object, **__: object) -> None:
        raise queue_store.QueueConflict("no")

    monkeypatch.setattr(queue_store, "fold_projects", boom)
    with caplog.at_level("ERROR"):
        assert intake_pass(deps).selected == []
    assert any(r.levelname == "ERROR" and "one rule" in r.message for r in caplog.records)
    assert queue_store.fold_pending(store)  # the next pass tries again


def test_a_dry_run_and_the_queue_commands_do_not_fold(tmp_path: Path) -> None:
    config = _config()
    _, run_queue = _old_store(tmp_path / DB_NAME, queues_in_use=False)
    store = Store(tmp_path / DB_NAME, clock=lambda: NOW)
    queue_store.ensure_route_queues(store, config)  # what `torca queue list` runs
    intake_pass(_deps(store, config, 12, run_queue), dry_run=True)
    assert queue_store.fold_pending(store)
    assert [q.name for q in queue_store.list_queues(store)] == ["default"]


# ---------------------------------------------------------------------------- project weight


def test_project_set_weight_is_refused_with_the_pointer_to_the_queue_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_file = tmp_path / "torca.toml"
    config_file.write_text(
        "[bridge]\ninstallation = 'inst01'\ndata_dir = '%s'\n"
        "[publishers.github]\ntype = 'github'\n"
        "[projects.api]\nrepo = 'https://example.org/acme/api.git'\npublisher = 'github'\n"
        % (tmp_path / "data")
    )
    runner = CliRunner()
    for args in (["--weight", "3"], ["--max-running", "2"], ["--reset", "weight"]):
        result = runner.invoke(app, ["--config", str(config_file), "project", "set", "api", *args])
        assert result.exit_code != 0, args
        assert "torca queue set" in (result.output + (result.stderr or "")), args
    with Store(tmp_path / "data" / DB_NAME).read() as db:
        assert db.execute("SELECT count(*) FROM project_settings").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM project_events").fetchone()[0] == 0


def test_config_validate_warns_about_weight_and_max_running(tmp_path: Path) -> None:
    config_file = tmp_path / "torca.toml"
    config_file.write_text(
        "[bridge]\ninstallation = 'inst01'\n"
        "[publishers.github]\ntype = 'github'\n"
        "[projects.api]\nrepo = 'https://example.org/acme/api.git'\npublisher = 'github'\n"
        "weight = 2\nmax_running = 3\n"
        "[projects.web]\nrepo = 'https://example.org/acme/web.git'\npublisher = 'github'\n"
    )
    host_file = tmp_path / "host.toml"
    host_file.write_text("")
    result = CliRunner().invoke(
        app,
        [
            "--config",
            str(config_file),
            "--host-config",
            str(host_file),
            "--json",
            "config",
            "validate",
        ],
    )
    assert result.exit_code == 0, result.output
    import json

    view = json.loads(result.stdout)
    assert view["ok"] is True
    assert sorted(w["key"] for w in view["warnings"]) == [
        "projects.api.max_running",
        "projects.api.weight",
    ]
