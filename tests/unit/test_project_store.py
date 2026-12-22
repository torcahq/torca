"""A project's queue, share and limit set by a person (QUEUES-PROJECT-SET)."""

# ruff: noqa: S311 - seeded random numbers make the drawn names repeatable

from __future__ import annotations

import random
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

import torca.store as store_module
from torca import backup, project_store, queue_store
from torca import restore as restore_module
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, intake_pass
from torca.prefect_io import JOB_DEPLOYMENT
from torca.project_store import FILE, ProjectNotFound, ProjectSettingError
from torca.store import DB_NAME, MIGRATIONS, Store
from torca.testing.fake_prefect_io import FakePrefectIO
from torca.trackers.tickets import TicketsTracker

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
ME = "cli:octo@host"


def _config(api: dict[str, Any] | None = None, *, web: bool = True) -> TorcaConfig:
    projects: dict[str, Any] = {
        "api": {"repo": "https://example.org/acme/api.git", "publisher": "github", **(api or {})}
    }
    if web:
        projects["web"] = {"repo": "https://example.org/acme/web.git", "publisher": "github"}
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "publishers": {"github": {"type": "github"}},
            "projects": projects,
            "runners": {"claude": {"type": "fake"}},
            "defaults": {"runner": "claude"},
        }
    )


class Clock:
    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(tmp_path: Path, clock: Clock) -> Store:
    store = Store(tmp_path / DB_NAME, clock=clock)
    queue_store.ensure_route_queues(store, _config(), rng=random.Random(1))
    return store


def values(store: Store, config: TorcaConfig, project: str = "api") -> tuple[int, int | None]:
    v = project_store.projects_in_effect(store, config)[project]
    return v.weight, v.max_running


def events(store: Store, project: str = "api") -> list[tuple[dict[str, Any], dict[str, Any]]]:
    return [(e.old, e.new) for e in project_store.project_events(store, project)]


# ---------------------------------------------------------------------- which value wins


def test_file_only(store: Store) -> None:
    assert values(store, _config({"weight": 2, "max_running": 4})) == (2, 4)


def test_store_only(store: Store) -> None:
    config = _config()
    project_store.set_project(store, config, "api", weight=5, max_running=2, actor=ME)
    assert values(store, config) == (5, 2)
    assert values(store, config, "web") == (1, None)


def test_store_wins_over_file_until_reset(store: Store, clock: Clock) -> None:
    config = _config({"weight": 2, "max_running": 4})
    project_store.set_project(store, config, "api", weight=7, actor=ME)
    assert values(store, config) == (7, 4)
    clock.now += timedelta(minutes=1)
    project_store.set_project(store, config, "api", max_running=1, actor="cloud:mem_1")
    v = project_store.projects_in_effect(store, config)["api"]
    assert (v.weight, v.max_running, v.file_weight, v.file_max_running) == (7, 1, 2, 4)
    latest = v.latest()
    assert latest is not None
    assert (latest.set_by, latest.set_at) == ("cloud:mem_1", NOW + timedelta(minutes=1))

    change = project_store.set_project(store, config, "api", reset=["weight"], actor=ME)
    assert change.changed
    assert change.old == {"weight": 7}
    assert values(store, config) == (2, 1)
    project_store.set_project(store, config, "api", reset=["max_running"], actor=ME)
    assert values(store, config) == (2, 4)
    assert project_store.projects_in_effect(store, config)["api"].stored == {}


def test_no_limit_set_by_a_person_wins_over_a_file_limit(store: Store) -> None:
    config = _config({"max_running": 3})
    change = project_store.set_project(store, config, "api", max_running=None, actor=ME)
    assert change.changed
    assert change.old_unset == ["max_running"]
    assert values(store, config) == (1, None)
    stored = project_store.projects_in_effect(store, config)["api"].stored
    assert stored["max_running"].value is None
    # "No limit" is a stored value: reset brings the file's limit back.
    project_store.set_project(store, config, "api", reset=["max_running"], actor=ME)
    assert values(store, config) == (1, 3)


def test_a_project_that_leaves_the_config_and_comes_back(store: Store) -> None:
    project_store.set_project(store, _config(), "web", weight=4, actor=ME)
    gone = _config(web=False)
    assert "web" not in project_store.projects_in_effect(store, gone)
    assert project_store.stored_settings(store)["web"]["weight"].value == 4  # kept
    with pytest.raises(ProjectNotFound):
        project_store.set_project(store, gone, "web", weight=2, actor=ME)
    assert values(store, _config(), "web") == (4, None)  # works again


# --------------------------------------------------------------------------------- events


def test_every_change_is_one_event_and_the_same_value_writes_nothing(store: Store) -> None:
    config = _config({"max_running": 2})
    project_store.set_project(store, config, "api", weight=3, max_running=None, actor=ME)
    assert events(store) == [
        ({"weight": FILE, "max_running": FILE}, {"weight": 3, "max_running": None})
    ]
    again = project_store.set_project(store, config, "api", weight=3, max_running=None, actor=ME)
    assert not again.changed
    assert not project_store.set_project(store, config, "web", reset=["weight"], actor=ME).changed
    assert len(events(store)) == 1
    assert events(store, "web") == []
    (event,) = project_store.project_events(store, "api")
    assert (event.actor, event.ts) == (ME, NOW)


@pytest.mark.parametrize("bad", [0, -1, True, 1.5, "2"])
def test_weight_and_limit_must_be_whole_numbers_of_1_or_more(store: Store, bad: Any) -> None:
    config = _config()
    with pytest.raises(ProjectSettingError) as weight:
        project_store.set_project(store, config, "api", weight=bad, actor=ME)
    with pytest.raises(ProjectSettingError):
        project_store.set_project(store, config, "api", max_running=bad, actor=ME)
    if bad in (0, -1):
        assert "pause" in str(weight.value)
    assert events(store) == []


def test_set_and_reset_of_the_same_value_is_refused(store: Store) -> None:
    with pytest.raises(ProjectSettingError, match="set and reset"):
        project_store.set_project(store, _config(), "api", weight=2, reset=["weight"], actor=ME)
    with pytest.raises(ProjectSettingError, match="cannot reset"):
        project_store.set_project(store, _config(), "api", reset=["priority"], actor=ME)


def test_parse_max_running() -> None:
    assert project_store.parse_max_running("none") is None
    assert project_store.parse_max_running("4") == 4
    with pytest.raises(ProjectSettingError, match="pause"):
        project_store.parse_max_running("0")
    with pytest.raises(ProjectSettingError):
        project_store.parse_max_running("lots")


# ---------------------------------------------------------------------------------- queue


def test_queue_is_the_same_change_as_queue_assign(store: Store) -> None:
    config = _config()
    fast = queue_store.add_queue(store, "fast", actor=ME).queue
    default = queue_store.queue_map(store, config).project_queue("api")
    change = project_store.set_project(store, config, "api", queue="fast", weight=2, actor=ME)
    assert change.queue == fast.id
    assert change.old_unset == ["weight", "queue"]
    assert [e.what for e in queue_store.queue_events(store, fast.id)] == ["add", "assign"]
    # The same as ``torca queue assign``: a second time writes nothing.
    assert not queue_store.assign_queue(store, fast.id, projects=["api"], actor=ME).changed
    assert not project_store.set_project(store, config, "api", queue=fast.id, actor=ME).changed

    back = project_store.set_project(store, config, "api", reset=["queue"], actor=ME)
    assert back.old == {"queue": fast.id}
    assert back.queue == default.id
    assert queue_store.queue_events(store, fast.id)[-1].what == "unassign"


def test_an_unknown_queue_changes_nothing(store: Store) -> None:
    with pytest.raises(queue_store.QueueNotFound):
        project_store.set_project(store, _config(), "api", queue="nope", weight=3, actor=ME)
    assert values(store, _config()) == (1, None)


# ------------------------------------------------------------------------------ intake


def _host(name: str, limit: int) -> HostReport:
    return HostReport(
        host=name,
        ts=NOW - timedelta(seconds=5),
        accepting=True,
        routes=["default"],
        slots=SlotInfo(limit=limit, used=0),
        runners={"claude": RunnerStatus(type="fake", available=True, authenticated=True)},
    )


def _deps(store: Store, config: TorcaConfig, hosts: int = 2) -> tuple[IntakeDeps, FakePrefectIO]:
    io = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    io.add_deployment(JOB_DEPLOYMENT)
    for n in range(hosts):
        io.publish_host_report(_host(f"host-{n}", 10))
    deps = IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=io,
        store=store,
        clock=lambda: NOW,
    )
    return deps, io


def _runs(io: FakePrefectIO, project: str) -> int:
    return len([r for r in io.find_runs(["torca"]) if f"torca-project:{project}" in r.tags])


@pytest.mark.parametrize("where", ["file", "store"])
def test_a_limit_of_3_holds_over_two_workers_and_passes(store: Store, where: str) -> None:
    config = _config({"max_running": 3} if where == "file" else {})
    if where == "store":
        project_store.set_project(store, config, "api", max_running=3, actor=ME)
    for n in range(10):
        store.add_ticket(project="api", title=f"t{n}", created_by=ME)
    deps, io = _deps(store, config)
    for _ in range(3):
        intake_pass(deps)
        assert _runs(io, "api") == 3
    plan = intake_pass(deps, dry_run=True)
    assert "project api at max_running 3" in next(iter(plan.waiting.values()))


def test_a_change_between_two_passes_applies_in_the_second(store: Store) -> None:
    config = _config({"max_running": 1})
    for n in range(6):
        store.add_ticket(project="api", title=f"t{n}", created_by=ME)
    deps, io = _deps(store, config)
    intake_pass(deps)
    assert _runs(io, "api") == 1
    project_store.set_project(store, config, "api", max_running=4, actor=ME)
    intake_pass(deps)
    assert _runs(io, "api") == 4
    # Lowering the limit stops no job: nothing new starts, the 4 keep running.
    project_store.set_project(store, config, "api", max_running=2, actor=ME)
    intake_pass(deps)
    assert _runs(io, "api") == 4


def _order(store: Store, config: TorcaConfig) -> list[str]:
    deps, io = _deps(store, config, hosts=1)
    io.publish_host_report(_host("host-0", 1))  # one slot: the share decides
    plan = intake_pass(deps, dry_run=True)
    return [c.spec.project for c in plan.selected]


def test_a_stored_weight_orders_as_the_same_weight_in_the_file(tmp_path: Path) -> None:
    def fresh(name: str) -> Store:
        s = Store(tmp_path / name / DB_NAME, clock=lambda: NOW)
        queue_store.ensure_route_queues(s, _config())
        for project in ("api", "web", "api", "web"):
            s.add_ticket(project=project, title="t", created_by=ME)
        return s

    in_file = fresh("file")
    in_store = fresh("store")
    project_store.set_project(in_store, _config(), "web", weight=9, actor=ME)
    plain = fresh("plain")
    assert _order(in_file, _config()) == _order(plain, _config())
    file_config = _config()
    file_config.projects["web"] = file_config.projects["web"].model_copy(update={"weight": 9})
    assert _order(in_file, file_config) == _order(in_store, _config())
    assert _order(in_store, _config()) != _order(plain, _config())
    assert _order(in_store, _config())[0] == "web"


def test_an_empty_store_plans_exactly_as_the_file_alone(store: Store) -> None:
    config = _config({"weight": 2, "max_running": 2})
    for project in ("api", "web") * 4:
        store.add_ticket(project=project, title="t", created_by=ME)
    deps, _ = _deps(store, config)
    before = intake_pass(deps, dry_run=True)
    assert project_store.stored_settings(store) == {}
    assert values(store, config) == (2, 2)
    project_store.set_project(store, config, "api", weight=2, max_running=2, actor=ME)
    project_store.set_project(store, config, "api", reset=["weight", "max_running"], actor=ME)
    after = intake_pass(deps, dry_run=True)
    assert [c.spec.job_key for c in after.selected] == [c.spec.job_key for c in before.selected]
    assert after.waiting == before.waiting


# ------------------------------------------------------------------ migration and backup


def test_the_previous_store_migrates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.store_migrations import m0015_project_settings

    path = tmp_path / DB_NAME
    previous = MIGRATIONS.index(m0015_project_settings.STATEMENTS)
    assert previous == len(MIGRATIONS) - 1
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        old = Store(path, clock=lambda: NOW)
        queue_store.ensure_route_queues(old, _config())
        with old.read() as db:
            assert Store._version(db) == previous
            with pytest.raises(sqlite3.OperationalError):
                db.execute("SELECT * FROM project_settings")
    new = Store(path, clock=lambda: NOW)
    assert path.with_name(f"{DB_NAME}.bak-{previous}").is_file()
    with new.read() as db:
        assert Store._version(db) == len(MIGRATIONS)
    assert project_store.stored_settings(new) == {}
    assert values(new, _config({"max_running": 2})) == (1, 2)
    project_store.set_project(new, _config(), "api", weight=3, actor=ME)
    assert values(new, _config()) == (3, None)


def test_backup_and_restore_keep_the_values(store: Store, tmp_path: Path) -> None:
    config = _config()
    project_store.set_project(store, config, "api", weight=5, max_running=None, actor=ME)
    data = store.path.parent
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    folder, _ = backup.create_backup(data, config_dir, target=tmp_path / "backups")
    project_store.set_project(store, config, "api", reset=["weight", "max_running"], actor=ME)
    restore_module.restore(restore_module.check(folder, data))
    restored = Store(store.path, clock=store.clock)
    assert values(restored, _config({"max_running": 3})) == (5, None)
    assert len(project_store.project_events(restored, "api")) == 1
