"""LEAN-QUEUE-CLOSE: a queue made by a hand-over closes when its work is done."""

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

import torca.store as store_module
from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.core.reconcile_steps import StepContext
from torca.core.steps import queue_close
from torca.model import ItemState, Pause, PauseReason, PauseScope
from torca.store import DB_NAME, MIGRATIONS, Store

CONFIG = """
[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    store = Store.in_data_dir()
    queue_store.ensure_route_queues(store, load_config(None))
    return store


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def js(*arguments: str) -> Any:
    result = run("--json", *arguments)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def hand(queue: str, n: int = 1) -> list[int]:
    ids = []
    for i in range(n):
        result = run("--json", "ticket", "add", f"t{i}", "--repo", "api", "--queue", queue)
        assert result.exit_code == 0, result.output
        ids.append(json.loads(result.stdout)["id"])
    return ids


def state(store: Store, ticket_id: int, to: ItemState) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (to.value, ticket_id))


def sweep(store: Store) -> None:
    """One reconcile pass of the step, as a new process would run it."""
    fresh = Store(store.path)
    deps = SimpleNamespace(config=load_config(None), store=fresh)
    queue_close.step(
        StepContext(
            deps=cast("Any", deps),
            now=fresh.clock(),
            notice=lambda _: None,
            repair=lambda *_: None,
        )
    )


def shown(ref: str) -> dict[str, Any]:
    return cast("dict[str, Any]", js("queue", "show", ref)["queue"])


def events(ref: str) -> list[str]:
    return [e["what"] for e in js("queue", "show", ref)["events"]]


def listed(*extra: str) -> set[str]:
    return {q["name"] for q in js("queue", "list", *extra)["queues"]}


@pytest.mark.parametrize("end", [ItemState.DONE, ItemState.CANCELLED])
def test_a_handover_queue_closes_after_its_last_ticket_ends(store: Store, end: ItemState) -> None:
    a, b = hand("job", 2)
    sweep(store)
    assert shown("job")["closed_at"] is None
    state(store, a, ItemState.DONE)
    sweep(store)
    assert shown("job")["closed_at"] is None  # b still waits
    state(store, b, end)
    sweep(store)
    queue = shown("job")
    assert queue["closed_at"] is not None
    assert queue["origin"] == "handover"
    assert events("job")[-1] == "close"
    assert "job" not in listed()
    assert "job" in listed("--all")
    assert "(closed)" in run("queue", "list", "--all").stdout


@pytest.mark.parametrize("busy", [ItemState.IN_REVIEW, ItemState.RUNNING, ItemState.CLAIMED])
def test_it_stays_open_while_a_ticket_is_in_review_or_running(
    store: Store, busy: ItemState
) -> None:
    (a,) = hand("job")
    state(store, a, busy)
    sweep(store)
    assert shown("job")["closed_at"] is None
    state(store, a, ItemState.DONE)
    sweep(store)
    assert shown("job")["closed_at"] is not None


def test_the_step_does_the_same_when_run_twice_in_fresh_processes(store: Store) -> None:
    (a,) = hand("job")
    state(store, a, ItemState.DONE)
    sweep(store)
    first = js("queue", "show", "job")
    sweep(store)
    sweep(store)
    assert js("queue", "show", "job") == first  # no second event, the same closed_at
    assert events("job").count("close") == 1


def test_person_made_queues_and_the_default_never_close_by_themselves(store: Store) -> None:
    assert run("queue", "add", "mine").exit_code == 0
    (a,) = hand("mine")
    state(store, a, ItemState.DONE)
    run("queue", "add", "empty")
    sweep(store)
    assert shown("mine")["closed_at"] is None
    assert shown("empty")["closed_at"] is None
    assert shown("default")["closed_at"] is None
    assert shown("empty")["origin"] == "person"


def test_a_queue_with_a_stored_project_is_left_open(store: Store) -> None:
    (a,) = hand("job")
    state(store, a, ItemState.DONE)
    assert run("queue", "assign", "job", "--project", "api").exit_code == 0
    sweep(store)
    assert shown("job")["closed_at"] is None


def test_a_new_handover_opens_a_closed_queue_and_keeps_its_settings(store: Store) -> None:
    (a,) = hand("job")
    assert run("queue", "set", "job", "--weight", "3", "--priority", "high").exit_code == 0
    state(store, a, ItemState.DONE)
    sweep(store)
    result = run("--json", "ticket", "add", "again", "--repo", "api", "--queue", "job")
    assert result.exit_code == 0, result.output
    answer = json.loads(result.stdout)
    assert answer["queues"] == [{"name": "job", "created": False}]
    queue = shown("job")
    assert queue["closed_at"] is None
    assert (queue["weight"], queue["priority"]) == (3, "high")
    assert events("job")[-2:] == ["assign", "reopen"]
    assert "job" in listed()


def test_a_ticket_moved_into_a_closed_queue_opens_it(store: Store) -> None:
    (a,) = hand("job")
    state(store, a, ItemState.DONE)
    sweep(store)
    other = hand("other")[0]
    assert run("queue", "assign", "job", "--ticket", str(other)).exit_code == 0
    assert shown("job")["closed_at"] is None


def test_reopen_by_hand_writes_one_event_and_a_second_writes_none(store: Store) -> None:
    (a,) = hand("job")
    state(store, a, ItemState.DONE)
    sweep(store)
    assert run("queue", "reopen", "job").exit_code == 0
    assert run("queue", "reopen", "job").exit_code == 0
    assert events("job").count("reopen") == 1
    assert shown("job")["closed_at"] is None


def test_close_by_hand(store: Store) -> None:
    run("queue", "add", "mine")
    (a,) = hand("mine")
    refused = run("queue", "close", "mine")
    assert refused.exit_code == 1
    assert "not done or cancelled" in refused.output
    state(store, a, ItemState.CANCELLED)
    assert js("queue", "close", "mine")["changed"] is True
    assert js("queue", "close", "mine")["changed"] is False
    assert events("mine").count("close") == 1
    assert "mine" not in listed()
    assert shown("mine")["closed_at"] is not None
    assert run("queue", "show", "mine").exit_code == 0
    # Its name stays taken.
    taken = run("queue", "add", "mine")
    assert taken.exit_code == 1
    assert "exists" in taken.output
    # A person-made queue opens again by hand; a ticket put in it opens it too.
    assert run("queue", "reopen", "mine").exit_code == 0
    assert "mine" in listed()


def test_the_default_queue_cannot_be_closed(store: Store) -> None:
    result = run("queue", "close", "default")
    assert result.exit_code == 1
    assert "default queue" in result.output
    assert shown("default")["closed_at"] is None


def test_a_blocked_ticket_stops_a_close_by_hand_and_the_step(store: Store) -> None:
    run("queue", "add", "mine")
    (a,) = hand("mine")
    state(store, a, ItemState.BLOCKED)
    assert run("queue", "close", "mine").exit_code == 1
    (b,) = hand("job")
    state(store, b, ItemState.BLOCKED)
    sweep(store)
    assert shown("job")["closed_at"] is None


@pytest.mark.parametrize("stuck", [ItemState.BLOCKED, ItemState.RETRY])
def test_a_queue_with_a_blocked_or_retry_ticket_stays_open_until_it_is_cancelled(
    store: Store, stuck: ItemState
) -> None:
    a, b = hand("job", 2)
    state(store, a, ItemState.DONE)
    state(store, b, stuck)
    sweep(store)
    sweep(store)
    assert shown("job")["closed_at"] is None
    assert events("job").count("close") == 0
    if stuck is ItemState.RETRY:
        result = run("ticket", "cancel", str(b))
        assert result.exit_code == 0, result.output
    else:
        # `ticket cancel` has no transition from blocked yet (model.py, GAP in the pull request).
        state(store, b, ItemState.CANCELLED)
    sweep(store)
    assert shown("job")["closed_at"] is not None
    assert events("job").count("close") == 1


@pytest.mark.parametrize(
    "ends",
    [
        (ItemState.DONE, ItemState.DONE),
        (ItemState.CANCELLED, ItemState.CANCELLED),
        (ItemState.DONE, ItemState.CANCELLED),
    ],
)
def test_done_and_cancelled_tickets_close_the_queue_with_one_event(
    store: Store, ends: tuple[ItemState, ItemState]
) -> None:
    ids = hand("job", 2)
    for ticket_id, end in zip(ids, ends, strict=True):
        state(store, ticket_id, end)
    sweep(store)
    sweep(store)
    assert shown("job")["closed_at"] is not None
    assert events("job").count("close") == 1


def test_a_queue_closed_with_a_blocked_ticket_opens_once(store: Store) -> None:
    a, b = hand("job", 2)
    state(store, a, ItemState.DONE)
    state(store, b, ItemState.DONE)
    sweep(store)
    assert shown("job")["closed_at"] is not None  # as an older torca left it
    state(store, b, ItemState.BLOCKED)
    sweep(store)
    assert shown("job")["closed_at"] is None
    assert events("job")[-1] == "reopen"
    sweep(store)
    assert events("job").count("reopen") == 1
    assert events("job")[-1] == "reopen"


def test_a_paused_queue_that_closes_keeps_its_pause(store: Store) -> None:
    (a,) = hand("job")
    queue_id = shown("job")["id"]
    prefect = FakePrefectIO(installation="inst01")
    pause = Pause(
        scope=PauseScope("queue", queue_id),
        reason=PauseReason.MANUAL,
        since=store.clock(),
        set_by="test",
    )
    prefect.update_pauses(lambda env: env.model_copy(update={"pauses": [*env.pauses, pause]}))
    state(store, a, ItemState.DONE)
    sweep(store)  # the step reads and writes only the store
    assert shown("job")["closed_at"] is not None
    assert [p.scope.value for p in prefect.read_pauses().pauses] == [queue_id]


def test_the_share_of_the_other_queues_does_not_change(store: Store) -> None:
    run("queue", "add", "fast", "--weight", "2")
    (a,) = hand("job")
    run("queue", "set", "job", "--weight", "1")
    before = {q["name"]: q["share_pct"] for q in js("queue", "list")["queues"]}
    assert before["job"] > 0
    state(store, a, ItemState.DONE)
    sweep(store)
    after = {q["name"]: q["share_pct"] for q in js("queue", "list")["queues"]}
    assert "job" not in after
    assert after["fast"] > before["fast"]  # the closed queue no longer takes a share
    shares = {q["name"]: q["share_pct"] for q in js("queue", "list", "--all")["queues"]}
    assert shares["job"] == 0.0
    assert shares["fast"] == after["fast"]


def test_closing_an_empty_queue_leaves_the_others_as_they_were(store: Store) -> None:
    run("queue", "add", "fast", "--weight", "2")
    run("queue", "add", "empty", "--priority", "low")  # another priority: no share together
    before = {q["name"]: q["share_pct"] for q in js("queue", "list")["queues"]}
    assert run("queue", "close", "empty").exit_code == 0
    after = {q["name"]: q["share_pct"] for q in js("queue", "list")["queues"]}
    assert after == {k: v for k, v in before.items() if k != "empty"}


# ----------------------------------------------------------------------- the store, the old rows


def test_queues_of_the_version_before_count_as_made_by_a_person(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.store_migrations import m0025_queue_close

    previous = MIGRATIONS.index(m0025_queue_close.STATEMENTS)
    path = tmp_path / DB_NAME
    stamp = "2026-06-01T12:00:00.000000Z"
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", MIGRATIONS[:previous])
        Store(path)
        with sqlite3.connect(path) as db:  # old rows, written in SQL
            for n, name in enumerate(("default", "lane")):
                db.execute(
                    "INSERT INTO queues (id, name, priority, weight, is_default, created_at,"
                    " created_by, changed_at, changed_by) VALUES (?, ?, 'normal', 1, ?, ?, 'me',"
                    " ?, 'me')",
                    (f"q_old{n}", name, int(n == 0), stamp, stamp),
                )
    new = Store(path)
    old = queue_store.list_queues(new)
    assert [(q.name, q.origin, q.closed_at) for q in old] == [
        ("default", "person", None),
        ("lane", "person", None),
    ]
    # Nothing in an old queue closes it, whatever its tickets.
    assert queue_store.reconcile_closing(new, load_config(None)) == ([], [])


def test_backup_and_restore_keep_closing(store: Store, tmp_path: Path) -> None:
    (a,) = hand("job")
    state(store, a, ItemState.DONE)
    sweep(store)
    copy = tmp_path / "copy.db"
    with sqlite3.connect(store.path) as src, sqlite3.connect(copy) as dst:
        src.backup(dst)
    (queue,) = [q for q in queue_store.list_queues(Store(copy)) if q.name == "job"]
    assert queue.closed_at is not None
    assert queue.origin == "handover"
