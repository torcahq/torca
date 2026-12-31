"""Ticket queues in the Bridge store (docs/ticket-queues.md, QUEUES-STORE)."""

# ruff: noqa: S311 - seeded random numbers make the drawn names repeatable

from __future__ import annotations

import random
import re
import sqlite3
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO

import torca.store as store_module
from torca import backup, queue_store
from torca import queues as rules
from torca import restore as restore_module
from torca.config.schema import TorcaConfig
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import ItemState
from torca.queue_store import QueueConflict, QueueNotFound
from torca.store import DB_NAME, MIGRATIONS, Store
from torca.trackers.tickets import TicketsTracker

START = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
ME = "cli:octo@host"


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def _config(routes: dict[str, Any] | None = None, **defaults: Any) -> TorcaConfig:
    return TorcaConfig.model_validate(
        {
            "bridge": {"installation": "inst01"},
            "defaults": defaults,
            "publishers": {"github": {"type": "github"}},
            "projects": {
                "api": {"repo": "https://example.org/acme/api.git", "publisher": "github"},
                "web": {
                    "repo": "https://example.org/acme/web.git",
                    "publisher": "github",
                    "route": "gpu",
                },
            },
            "routes": routes if routes is not None else {"gpu": {}},
        }
    )


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(tmp_path: Path, clock: Clock) -> Store:
    store = Store(tmp_path / DB_NAME, clock=clock)
    queue_store.ensure_route_queues(store, _config(), rng=random.Random(1))
    return store


def events(store: Store, ref: str) -> list[str]:
    queue, _ = queue_store.find_queue(store, ref, deleted=True)
    return [e.what for e in queue_store.queue_events(store, queue.id)]


def all_events(store: Store) -> int:
    with store.read() as db:
        return int(db.execute("SELECT count(*) FROM queue_events").fetchone()[0])


def names(store: Store) -> list[str]:
    return [q.name for q in queue_store.list_queues(store)]


# ------------------------------------------------------------------------------------ rules


@pytest.mark.parametrize("name", ["a", "gpu", "big-mem", "q1-2-x", "a" * 32])
def test_valid_names(name: str) -> None:
    assert rules.check_name(name) == name


@pytest.mark.parametrize(
    "name", ["", "Gpu", "1gpu", "-a", "a-", "a--b", "a_b", "a b", "a" * 33, "ä"]
)
def test_invalid_names(name: str) -> None:
    with pytest.raises(rules.QueueRuleError):
        rules.check_name(name)


@pytest.mark.parametrize("name", sorted(rules.RESERVED))
def test_reserved_names(name: str) -> None:
    with pytest.raises(rules.QueueRuleError, match="reserved"):
        rules.check_name(name)
    with pytest.raises(rules.QueueRuleError, match="reserved"):
        rules.check_name(name, default=True)


def test_default_name_only_for_the_default_queue() -> None:
    assert rules.check_name("default", default=True) == "default"
    with pytest.raises(rules.QueueRuleError, match="default queue only"):
        rules.check_name("default")


#: The lists of the ticket, word for word.
TICKET_ADJECTIVES = (
    "amber blue breezy bright brisk calm clear cloudy cool copper coral cosmic crisp dusty gentle "
    "golden green hazel indigo ivory jade jolly kind light lilac lively lunar mellow merry minty "
    "misty mossy nimble olive opal orange pearl plain polar proud purple quiet rosy round ruby "
    "rustic sandy silver snowy solar spring steady sunny teal tidy velvet violet warm windy winter "
    "yellow zesty"
)
TICKET_NOUNS = (
    "acorn anchor apricot badger banana basil beacon birch brook canyon cedar cherry clover comet "
    "cricket daisy dolphin falcon fern finch forest fox garden harbor heron island juniper kiwi "
    "lagoon lantern lark lemon lily lotus mango maple meadow melon otter panda peach pebble pepper "
    "pine planet plum pond poppy quartz rabbit raven reef river robin sparrow spruce summit tulip "
    "turtle walnut willow wren"
)


def test_word_lists_keep_todays_words_and_have_200_each() -> None:
    assert rules.ADJECTIVES[: len(TICKET_ADJECTIVES.split())] == tuple(TICKET_ADJECTIVES.split())
    assert rules.NOUNS[: len(TICKET_NOUNS.split())] == tuple(TICKET_NOUNS.split())
    assert len(rules.ADJECTIVES) >= 200
    assert len(rules.NOUNS) >= 200


def test_words_are_short_plain_and_each_in_one_list_once() -> None:
    for words in (rules.ADJECTIVES, rules.NOUNS):
        assert len(set(words)) == len(words)
        for word in words:
            assert re.fullmatch(r"[a-z]{3,9}", word), word
    assert not set(rules.ADJECTIVES) & set(rules.NOUNS)


def test_every_drawn_name_is_valid_and_within_the_limit() -> None:
    for a in rules.ADJECTIVES:
        for n in rules.NOUNS:
            rules.check_name(f"{a}-{n}")
    longest = f"{max(rules.ADJECTIVES, key=len)}-{max(rules.NOUNS, key=len)}"
    rules.check_name(f"{longest}-99999")  # a number may follow: still within the limit


def test_generated_name_drawn_again_when_taken() -> None:
    first = rules.generate_name(lambda _: False, random.Random(7))
    second = rules.generate_name(lambda n: n == first, random.Random(7))
    assert first != second
    assert second.split("-")[0] in rules.ADJECTIVES
    assert second.split("-")[1] in rules.NOUNS


def test_generated_name_when_nearly_all_are_taken() -> None:
    free = "zesty-wren"
    taken = {f"{a}-{n}" for a in rules.ADJECTIVES for n in rules.NOUNS} - {free}
    # 40 draws miss the one free pair for most seeds; one that finds it within 40 draws:
    seed = next(
        s for s in range(5000) if rules.generate_name(taken.__contains__, random.Random(s)) == free
    )
    assert rules.generate_name(taken.__contains__, random.Random(seed)) == free


def test_all_names_of_a_small_word_set_taken_gives_a_pair_with_a_number(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(rules, "ADJECTIVES", ("misty", "calm"))
    monkeypatch.setattr(rules, "NOUNS", ("otter", "reef"))
    taken = {f"{a}-{n}" for a in rules.ADJECTIVES for n in rules.NOUNS}
    first = rules.generate_name(taken.__contains__, random.Random(1))
    assert re.fullmatch(r"(misty|calm)-(otter|reef)-2", first)
    taken.add(first)
    second = rules.generate_name(taken.__contains__, random.Random(1))
    assert second == first.removesuffix("-2") + "-3"
    rules.check_name(second)


@pytest.mark.parametrize(
    ("route", "name"),
    [
        ("gpu", "gpu"),
        ("Big_Mem", "big-mem"),
        ("9lives", "lives"),
        ("___", "route"),
        ("all", "all-route"),
        ("default", "default-route"),
        ("x" * 40, "x" * 32),
    ],
)
def test_name_from_route(route: str, name: str) -> None:
    assert rules.name_from_route(route) == name


def test_name_from_default_route_for_the_default_queue() -> None:
    assert rules.name_from_route("default", default=True) == "default"


def test_max_running_text() -> None:
    assert rules.parse_max_running("none") is None
    assert rules.parse_max_running("3") == 3
    for bad in ("-1", "x", ""):
        with pytest.raises(rules.QueueRuleError):
            rules.parse_max_running(bad)


def test_pick_queue_order() -> None:
    assert rules.pick_queue("m", "p", "r", "d") == "m"
    assert rules.pick_queue(None, "p", "r", "d") == "p"
    assert rules.pick_queue(None, None, "r", "d") == "r"
    assert rules.pick_queue(None, None, None, "d") == "d"


# ---------------------------------------------------------------------------- set-up function


def test_setup_first_run(store: Store) -> None:
    queues = queue_store.list_queues(store)
    assert [(q.name, q.route, q.is_default) for q in queues] == [
        ("default", "default", True),
        ("gpu", "gpu", False),
    ]
    for q in queues:
        assert (q.priority, q.weight, q.max_running) == ("normal", 1, None)
        assert q.id.startswith("q_")
        assert len(q.id) >= 6
        assert q.created_by == queue_store.CONFIG_ACTOR
        assert events(store, q.id) == ["add"]


def test_setup_second_run_changes_nothing(store: Store) -> None:
    before = (queue_store.list_queues(store), all_events(store))
    assert queue_store.ensure_route_queues(store, _config()) == []
    assert (queue_store.list_queues(store), all_events(store)) == before


def test_setup_new_route(store: Store) -> None:
    made = queue_store.ensure_route_queues(store, _config({"gpu": {}, "Big_Mem": {}}))
    assert [(q.name, q.route, q.is_default) for q in made] == [("big-mem", "Big_Mem", False)]
    assert names(store) == ["big-mem", "default", "gpu"]


def test_setup_keeps_what_a_person_renamed_or_deleted(store: Store) -> None:
    queue_store.rename_queue(store, "gpu", "cuda", actor=ME)
    queue_store.rename_queue(store, "default", "main", actor=ME)
    queue_store.add_queue(store, "spare", actor=ME)
    queue_store.set_queue(store, "spare", default=True, actor=ME)
    queue_store.delete_queue(store, "main", actor=ME, config=_config())
    count = all_events(store)
    assert queue_store.ensure_route_queues(store, _config()) == []
    assert names(store) == ["cuda", "spare"]
    assert all_events(store) == count


def test_setup_name_taken_by_a_person(tmp_path: Path, clock: Clock) -> None:
    store = Store(tmp_path / DB_NAME, clock=clock)
    queue_store.ensure_route_queues(store, _config({}))
    queue_store.add_queue(store, "gpu", actor=ME)
    made = queue_store.ensure_route_queues(store, _config())
    assert [(q.name, q.route) for q in made] == [("gpu-2", "gpu")]


def test_setup_default_from_defaults_route(tmp_path: Path, clock: Clock) -> None:
    store = Store(tmp_path / DB_NAME, clock=clock)
    config = _config({"gpu": {}}, route="gpu")
    config = config.model_copy(update={"routes": {"gpu": config.routes["gpu"]}})
    queue_store.ensure_route_queues(store, config)
    assert [(q.name, q.is_default) for q in queue_store.list_queues(store)] == [("gpu", True)]


# -------------------------------------------------------------------------- create and change


def test_add_named_and_event(store: Store) -> None:
    change = queue_store.add_queue(
        store, "fast", priority="high", weight=3, max_running=2, actor=ME
    )
    q = change.queue
    assert change.changed
    assert (q.name, q.priority, q.weight, q.max_running) == (
        "fast",
        "high",
        3,
        2,
    )
    assert (q.created_by, q.changed_by) == (ME, ME)
    [event] = queue_store.queue_events(store, q.id)
    assert (event.what, event.actor, event.old) == ("add", ME, {})
    assert event.new["name"] == "fast"
    with pytest.raises(QueueConflict, match="exists"):
        queue_store.add_queue(store, "fast", actor=ME)


def test_add_without_a_name(store: Store) -> None:
    q = queue_store.add_queue(store, actor=ME, rng=random.Random(3)).queue
    adjective, noun = q.name.split("-")
    assert adjective in rules.ADJECTIVES
    assert noun in rules.NOUNS


@pytest.mark.parametrize("name", ["default", "all", "Bad"])
def test_add_refuses_bad_names(store: Store, name: str) -> None:
    with pytest.raises(rules.QueueRuleError):
        queue_store.add_queue(store, name, actor=ME)


def test_set_and_identical_set_writes_nothing(store: Store) -> None:
    queue_store.add_queue(store, "fast", actor=ME)
    change = queue_store.set_queue(store, "fast", priority="low", max_running=4, actor=ME)
    assert change.changed
    event = queue_store.queue_events(store, change.queue.id)[-1]
    assert (event.what, event.old, event.new) == (
        "set",
        {"priority": "normal", "max_running": None},
        {"priority": "low", "max_running": 4},
    )
    count = all_events(store)
    again = queue_store.set_queue(store, "fast", priority="low", max_running=4, actor=ME)
    assert not again.changed
    assert all_events(store) == count
    assert (
        queue_store.set_queue(store, "fast", max_running=None, actor=ME).queue.max_running is None
    )


def test_set_refuses_bad_values(store: Store) -> None:
    with pytest.raises(rules.QueueRuleError):
        queue_store.set_queue(store, "gpu", weight=0, actor=ME)
    with pytest.raises(rules.QueueRuleError):
        queue_store.set_queue(store, "gpu", priority="urgent", actor=ME)


def test_unknown_queue(store: Store) -> None:
    with pytest.raises(QueueNotFound):
        queue_store.set_queue(store, "nope", weight=2, actor=ME)


def test_any_command_takes_the_id(store: Store) -> None:
    q, _ = queue_store.find_queue(store, "gpu")
    assert queue_store.set_queue(store, q.id, weight=2, actor=ME).queue.name == "gpu"


# ------------------------------------------------------------------------------------ rename


def test_rename_old_name_works_then_is_free_after_30_days(store: Store, clock: Clock) -> None:
    q, _ = queue_store.find_queue(store, "gpu")
    change = queue_store.rename_queue(store, "gpu", "cuda", actor=ME)
    assert change.changed
    assert change.queue.id == q.id
    assert change.queue.name == "cuda"
    assert events(store, q.id)[-1] == "rename"

    count = all_events(store)
    assert not queue_store.rename_queue(store, "cuda", "cuda", actor=ME).changed
    assert all_events(store) == count

    via_old = queue_store.set_queue(store, "gpu", weight=2, actor=ME)
    assert (via_old.queue.id, via_old.alias) == (q.id, "gpu")
    with pytest.raises(QueueConflict, match="old name"):
        queue_store.add_queue(store, "gpu", actor=ME)

    clock.advance(rules.ALIAS_KEEP + timedelta(seconds=1))
    with pytest.raises(QueueNotFound):
        queue_store.find_queue(store, "gpu")
    assert queue_store.add_queue(store, "gpu", actor=ME).queue.id != q.id


def test_rename_back_to_its_own_old_name(store: Store) -> None:
    queue_store.rename_queue(store, "gpu", "cuda", actor=ME)
    change = queue_store.rename_queue(store, "cuda", "gpu", actor=ME)
    assert change.queue.name == "gpu"
    assert queue_store.find_queue(store, "cuda")[1] == "cuda"


def test_default_queue_can_be_renamed_but_not_to_a_reserved_name(store: Store) -> None:
    assert queue_store.rename_queue(store, "default", "main", actor=ME).queue.is_default
    with pytest.raises(rules.QueueRuleError):
        queue_store.rename_queue(store, "main", "none", actor=ME)
    with pytest.raises(rules.QueueRuleError):
        queue_store.rename_queue(store, "gpu", "default", actor=ME)


# --------------------------------------------------------------------------- default queue


def test_default_cannot_be_deleted(store: Store) -> None:
    with pytest.raises(QueueConflict, match="no queue of their own"):
        queue_store.delete_queue(store, "default", actor=ME, config=_config())


def test_moving_the_default_flag(store: Store) -> None:
    with pytest.raises(QueueConflict, match="stays the default queue"):
        queue_store.set_queue(store, "gpu", default=True, actor=ME)
    queue_store.rename_queue(store, "default", "main", actor=ME)
    change = queue_store.set_queue(store, "gpu", default=True, actor=ME)
    assert change.changed
    assert change.queue.is_default
    assert [q.name for q in queue_store.list_queues(store) if q.is_default] == ["gpu"]
    count = all_events(store)
    assert not queue_store.set_queue(store, "gpu", default=True, actor=ME).changed
    assert all_events(store) == count


def test_exactly_one_default_with_two_changes_at_once(store: Store) -> None:
    queue_store.rename_queue(store, "default", "main", actor=ME)
    queue_store.add_queue(store, "left", actor=ME)
    queue_store.add_queue(store, "right", actor=ME)
    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def make_default(name: str) -> None:
        barrier.wait()
        try:
            for _ in range(10):
                queue_store.set_queue(store, name, default=True, actor=ME)
        except BaseException as error:
            errors.append(error)

    threads = [threading.Thread(target=make_default, args=(n,)) for n in ("left", "right")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    with store.read() as db:
        assert db.execute("SELECT count(*) FROM queues WHERE is_default = 1").fetchone()[0] == 1
    with pytest.raises(sqlite3.IntegrityError), store.transaction() as db:
        db.execute("UPDATE queues SET is_default = 1")


# --------------------------------------------------------------------- delete and restore


def _ticket(store: Store, project: str = "api", **kw: Any) -> int:
    return store.add_ticket(project=project, title="t", created_by=ME, **kw)[0].id


def _state(store: Store, ticket_id: int, state: ItemState) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))


def test_delete_and_restore(store: Store, clock: Clock) -> None:
    q = queue_store.add_queue(store, "fast", weight=4, priority="high", actor=ME).queue
    started, waiting = _ticket(store), _ticket(store)
    queue_store.assign_queue(
        store, "fast", projects=["api", "web"], tickets=[started, waiting], actor=ME
    )
    gpu, _ = queue_store.find_queue(store, "gpu")

    with pytest.raises(QueueConflict, match=r"queue assign.*ticket cancel"):
        queue_store.delete_queue(store, "fast", actor=ME, config=_config())
    assert names(store) == ["default", "fast", "gpu"]  # nothing changed
    _state(store, started, ItemState.DONE)
    _state(store, waiting, ItemState.CANCELLED)

    gone = queue_store.delete_queue(store, "fast", actor=ME, config=_config())
    assert gone.changed
    assert gone.queue.deleted_at == START
    assert gone.detail == {"projects": ["api", "web"], "tickets": [], "moved_to": None}
    assert names(store) == ["default", "gpu"]
    lookup = queue_store.queue_map(store, _config())
    assert lookup.projects == {}
    # The finished tickets still name the deleted queue.
    for ticket_id in (started, waiting):
        ticket = store.get_ticket(ticket_id)
        assert ticket is not None
        assert lookup.of(ticket).id == q.id
    assert gpu.id
    with pytest.raises(QueueNotFound):
        queue_store.set_queue(store, "fast", weight=1, actor=ME)
    with pytest.raises(QueueConflict, match="deleted queue"):
        queue_store.add_queue(store, "fast", actor=ME)

    queue_store.assign_queue(store, "gpu", projects=["web"], actor=ME)
    clock.advance(timedelta(days=6))
    back = queue_store.restore_queue(store, "fast", actor=ME)
    assert back.changed
    assert back.detail == {"projects": ["api"], "tickets": []}
    r = back.queue
    assert (r.id, r.name, r.weight, r.priority, r.deleted_at) == (q.id, "fast", 4, "high", None)
    assert events(store, q.id) == ["add", "assign", "delete", "restore"]

    count = all_events(store)
    assert not queue_store.restore_queue(store, "fast", actor=ME).changed
    assert all_events(store) == count


def test_restore_too_late_and_name_free_again(store: Store, clock: Clock) -> None:
    q = queue_store.add_queue(store, "fast", actor=ME).queue
    queue_store.delete_queue(store, "fast", actor=ME, config=_config())
    clock.advance(rules.RESTORE_KEEP + timedelta(seconds=1))
    with pytest.raises(QueueConflict, match="cannot be restored"):
        queue_store.restore_queue(store, q.id, actor=ME)
    again = queue_store.add_queue(store, "fast", actor=ME).queue
    assert again.id != q.id


# -------------------------------------------------------------------------------- assign


def test_assign_only_held_or_ready_and_identical_writes_nothing(store: Store) -> None:
    held = _ticket(store, state=ItemState.HELD)
    running = _ticket(store)
    _state(store, running, ItemState.RUNNING)
    with pytest.raises(QueueConflict, match="running"):
        queue_store.assign_queue(store, "gpu", tickets=[held, running], actor=ME)
    with pytest.raises(QueueNotFound):
        queue_store.assign_queue(store, "gpu", tickets=[999], actor=ME)
    count = all_events(store)
    assert queue_store.assign_queue(store, "gpu", tickets=[held], actor=ME).changed
    assert all_events(store) == count + 1
    assert not queue_store.assign_queue(store, "gpu", tickets=[held], actor=ME).changed
    assert all_events(store) == count + 1


# ------------------------------------------------------------------------ queue of a ticket


def test_queue_of_a_ticket_each_step(store: Store) -> None:
    config = _config()
    default, _ = queue_store.find_queue(store, "default")
    gpu, _ = queue_store.find_queue(store, "gpu")
    fast = queue_store.add_queue(store, "fast", actor=ME).queue
    slow = queue_store.add_queue(store, "slow", actor=ME).queue

    def of(ticket_id: int) -> str:
        ticket = store.get_ticket(ticket_id)
        assert ticket is not None
        return queue_store.queue_of_ticket(store, ticket, config).id

    on_route = _ticket(store, "web")  # web's route is gpu
    assert of(on_route) == gpu.id  # 3. the queue made from its route
    queue_store.assign_queue(store, "slow", projects=["web"], actor=ME)
    assert of(on_route) == slow.id  # 2. its project's stored queue
    queue_store.assign_queue(store, "fast", tickets=[on_route], actor=ME)
    assert of(on_route) == fast.id  # 1. the queue a person moved it to

    override = _ticket(store, "api", overrides={"route": "gpu"})
    assert of(override) == gpu.id  # 3. the route of the ticket itself
    # The queue is deleted only when nothing in it is unfinished; a finished ticket stays in it.
    queue_store.assign_queue(store, "gpu", tickets=[override], actor=ME)
    _state(store, override, ItemState.CANCELLED)
    _state(store, on_route, ItemState.CANCELLED)
    queue_store.delete_queue(store, "gpu", actor=ME, config=_config())
    assert of(override) == gpu.id
    fresh = _ticket(store, "api", overrides={"route": "gpu"})
    assert of(fresh) == default.id  # 4. the catch-all queue


# ---------------------------------------------------------------------- backup and restore


def test_backup_and_restore_keep_queues(store: Store, tmp_path: Path) -> None:
    queue_store.add_queue(store, "fast", weight=5, actor=ME)
    data = store.path.parent
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    folder, _ = backup.create_backup(data, config_dir, target=tmp_path / "backups")
    queue_store.delete_queue(store, "fast", actor=ME, config=_config())
    plan = restore_module.check(folder, data)
    restore_module.restore(plan)
    restored = Store(store.path, clock=store.clock)
    assert [(q.name, q.weight) for q in queue_store.list_queues(restored)] == [
        ("default", 1),
        ("fast", 5),
        ("gpu", 1),
    ]


def test_backup_and_restore_keep_the_bases(store: Store, tmp_path: Path) -> None:
    queue_store.add_queue(store, "rel", base="release/2", actor=ME)
    ticket, _ = store.add_ticket(project="api", title="t", created_by=ME, base="milestone/7")
    data = store.path.parent
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    folder, _ = backup.create_backup(data, config_dir, target=tmp_path / "backups")
    queue_store.set_queue(store, "rel", base=None, actor=ME)
    with store.transaction() as db:
        db.execute("UPDATE tickets SET base = NULL")
    restore_module.restore(restore_module.check(folder, data))
    restored = Store(store.path, clock=store.clock)
    assert queue_store.find_queue(restored, "rel")[0].base == "release/2"
    kept = restored.get_ticket(ticket.id)
    assert kept is not None
    assert kept.base == "milestone/7"


# --------------------------------------------------------------------------------- upgrade


def _intake(store: Store, config: TorcaConfig) -> list[str]:
    prefect = FakePrefectIO(installation="inst01", clock=lambda: START)
    prefect.publish_host_report(
        HostReport(
            host="host-a",
            ts=START - timedelta(seconds=5),
            accepting=True,
            routes=["default", "gpu"],
            slots=SlotInfo(limit=3, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    deps = IntakeDeps(
        config=config,
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: START,
    )
    done = intake_pass(deps, dry_run=True)
    return [c.spec.job_key for c in done.selected] + sorted(r.id for r in done.waiting)


def test_previous_store_migrates_and_intake_selects_the_same(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, clock: Clock
) -> None:
    from torca.store_migrations import m0011_queues

    config = _config()
    path = tmp_path / DB_NAME
    previous = MIGRATIONS.index(m0011_queues.STATEMENTS)
    rows = [("api", 10), ("web", 90), ("api", 50), ("web", 50), ("api", 0)]
    # What intake selects with the same tickets and no queues at all.
    plain = Store(tmp_path / "plain" / DB_NAME, clock=clock)
    for project, priority in rows:
        plain.add_ticket(project=project, title="t", created_by=ME, priority=priority)
    expected = _intake(plain, config)
    assert len(expected) == 5
    stamp = plain.list_tickets()[0].created_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        # Plain SQL: today's code reads columns that later migrations add.
        with Store(path, clock=clock).transaction() as db:
            for project, priority in rows:
                db.execute(
                    "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                    " created_by, created_at, updated_at, after_json, overrides_json)"
                    " VALUES (?, 't', '', '[]', ?, 'ready', ?, ?, ?, '[]', '{}')",
                    (project, priority, ME, stamp, stamp),
                )

    new = Store(path, clock=clock)
    assert path.with_name(f"{DB_NAME}.bak-{previous}").is_file()
    with new.read() as db:
        assert Store._version(db) == len(MIGRATIONS)
        assert db.execute("SELECT count(*) FROM queues").fetchone()[0] == 0
    queue_store.ensure_route_queues(new, config)
    queue_store.fold_projects(new, config, pauses=[], copy_pauses=lambda _: None)
    assert names(new) == ["api", "default", "gpu", "web"]  # one per project; "gpu" is closed
    assert sorted(_intake(new, config)) == sorted(expected)


def test_store_of_the_version_before_forecast_tops_selects_the_same(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, clock: Clock
) -> None:
    """QUEUES-NOTICE: after the upgrade every ticket starts exactly as before."""
    from torca.store_migrations import m0023_forecast_tops

    config = _config()
    path = tmp_path / DB_NAME
    previous = MIGRATIONS.index(m0023_forecast_tops.STATEMENTS)
    rows = [("api", 10), ("web", 90), ("api", 50), ("web", 50), ("api", 0)]
    plain = Store(tmp_path / "plain" / DB_NAME, clock=clock)
    queue_store.ensure_route_queues(plain, config)
    for project, priority in rows:
        plain.add_ticket(project=project, title="t", created_by=ME, priority=priority)
    expected = _intake(plain, config)
    assert len(expected) == 5

    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        old = Store(path, clock=clock)
        queue_store.ensure_route_queues(old, config)
        for project, priority in rows:
            old.add_ticket(project=project, title="t", created_by=ME, priority=priority)

    new = Store(path, clock=clock)
    with new.read() as db:
        assert Store._version(db) == len(MIGRATIONS)
        assert db.execute("SELECT count(*) FROM forecast_tops").fetchone()[0] == 0
    # Same tickets, same outcome; the order is the one rule's (test_one_rule.py checks it).
    assert sorted(_intake(new, config)) == sorted(expected)


def test_bridge_makes_the_route_queues_when_it_reads_its_config(tmp_path: Path) -> None:
    from torca.core.intake import default_deps

    config = _config().model_copy(
        update={"bridge": _config().bridge.model_copy(update={"data_dir": str(tmp_path)})}
    )
    deps = default_deps(config)
    assert names(deps.store) == ["default", "gpu"]
