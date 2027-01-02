"""QUEUE-ATTENTION: a queue says when blocked or cancelled tickets hold it up."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from tests.support.queues import cli_queue
from torca import queue_store
from torca.cli.main import app
from torca.cloud.collect.tqueue import tqueue_data
from torca.config.load import load_config
from torca.contracts.cloud.kinds.tqueue import TicketQueueData
from torca.control import queues as control
from torca.mcp.tools.lookup import queues_list
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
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
    runner = CliRunner()
    assert cli_queue("other").exit_code == 0
    assert runner.invoke(app, ["queue", "assign", "other", "--project", "web"]).exit_code == 0
    return store


def make(store: Store, project: str, state: ItemState, *after: int) -> int:
    ticket, _ = store.add_ticket(project=project, title="t", created_by="cli:x", after=after)
    if state is not ItemState.READY:
        with store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket.id))
    return ticket.id


def queue(name: str) -> Any:
    return next(q for q in control.list_queues().queues if q.name == name)


def default() -> Any:
    return next(q for q in control.list_queues().queues if q.name != "other")


def test_a_ready_ticket_after_a_cancelled_one_is_stuck_in_its_own_queue(store: Store) -> None:
    gone = make(store, "web", ItemState.CANCELLED)
    make(store, "api", ItemState.READY, gone)
    waiting = default()
    assert (waiting.stuck, waiting.blocked, waiting.needs_attention) == (1, 0, True)
    other = queue("other")
    assert (other.stuck, other.blocked, other.needs_attention) == (0, 0, False)


def test_a_chain_behind_a_blocked_ticket(store: Store) -> None:
    first = make(store, "api", ItemState.BLOCKED)
    second = make(store, "api", ItemState.READY, first)
    make(store, "api", ItemState.READY, second)
    view = default()
    assert (view.stuck, view.blocked, view.needs_attention) == (2, 1, True)


@pytest.mark.parametrize("state", [ItemState.HELD, ItemState.IN_REVIEW, ItemState.RUNNING])
def test_waiting_for_a_person_or_a_job_is_not_stuck(store: Store, state: ItemState) -> None:
    make(store, "api", ItemState.READY, make(store, "api", state))
    view = default()
    assert (view.stuck, view.blocked, view.needs_attention) == (0, 0, False)
    assert view.in_review == (1 if state is ItemState.IN_REVIEW else 0)


def test_a_missing_prerequisite_and_a_cycle_are_stuck(store: Store) -> None:
    lost = make(store, "api", ItemState.READY, make(store, "api", ItemState.DONE))
    with store.transaction() as db:
        db.execute("UPDATE tickets SET after_json = '[9999]' WHERE id = ?", (lost,))
    a = make(store, "api", ItemState.READY)
    b = make(store, "api", ItemState.READY, a)
    with store.transaction() as db:
        db.execute("UPDATE tickets SET after_json = ? WHERE id = ?", (f"[{b}]", a))
    assert default().stuck == 3


def test_list_and_show_in_text_and_json(store: Store) -> None:
    blocked = make(store, "api", ItemState.BLOCKED)
    waiting = make(store, "api", ItemState.READY, blocked)
    gone = make(store, "api", ItemState.CANCELLED)
    behind = make(store, "api", ItemState.READY, gone)
    runner = CliRunner()
    text = runner.invoke(app, ["queue", "list"]).stdout
    assert "BLOCKED" in text.splitlines()[0]
    assert "STUCK" in text.splitlines()[0]
    assert text.count("needs attention") == 1
    plain = runner.invoke(app, ["queue", "show", default().name]).stdout
    assert "needs attention" in plain
    assert f"torca ticket requeue {blocked}" in plain
    assert f"torca ticket edit {behind} --after" in plain
    assert waiting != behind
    data = json.loads(runner.invoke(app, ["--json", "queue", "show", default().name]).stdout)
    assert data["queue"]["stuck"] == 2
    assert {h["id"] for h in data["holding_up"]} == {blocked, gone}
    quiet = json.loads(runner.invoke(app, ["--json", "queue", "show", "other"]).stdout)
    assert quiet["queue"]["needs_attention"] is False
    assert quiet["holding_up"] == []
    rows = json.loads(runner.invoke(app, ["--json", "queue", "list"]).stdout)["queues"]
    assert all({"in_review", "blocked", "stuck", "needs_attention"} <= set(r) for r in rows)


def test_show_lists_at_most_ten(store: Store) -> None:
    for _ in range(12):
        make(store, "api", ItemState.READY, make(store, "api", ItemState.BLOCKED))
    shown = control.show_queue(None, default().name)
    assert len(shown.holding_up) == 10


def test_the_cloud_record_and_the_mcp_answer_carry_the_fields(store: Store) -> None:
    make(store, "api", ItemState.READY, make(store, "api", ItemState.BLOCKED))
    record = tqueue_data(default())
    assert (record.blocked, record.stuck, record.needs_attention) == (1, 1, True)
    sent = queues_list(None)["queues"]
    mine = next(q for q in sent if q["name"] == default().name)
    assert (mine["blocked"], mine["stuck"], mine["needs_attention"]) == (1, 1, True)


def test_a_record_without_the_fields_is_valid() -> None:
    record = TicketQueueData.model_validate({"id": "q_1", "name": "n", "priority": "normal"})
    assert (record.in_review, record.blocked, record.stuck, record.needs_attention) == (
        0,
        0,
        0,
        False,
    )


def test_no_query_per_ticket(store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    first = make(store, "api", ItemState.BLOCKED)
    with store.transaction() as db:
        columns = ", ".join(
            r["name"] for r in db.execute("PRAGMA table_info(tickets)") if r["name"] != "id"
        )
        for _ in range(4999):
            db.execute(
                f"INSERT INTO tickets ({columns}) SELECT {columns} FROM tickets WHERE id = ?",  # noqa: S608
                (first,),
            )
    reads = 0
    real_read = Store.read

    def counted(self: Store) -> Any:
        nonlocal reads
        reads += 1
        return real_read(self)

    monkeypatch.setattr(Store, "read", counted)
    assert default().blocked == 5000
    assert reads < 15


def test_a_blocked_ticket_with_nothing_waiting_is_listed(store: Store) -> None:
    blocked = make(store, "api", ItemState.BLOCKED)
    make(store, "web", ItemState.READY, make(store, "web", ItemState.CANCELLED))
    shown = control.show_queue(None, default().name)
    assert [(h.id, h.state, h.waiting, h.command) for h in shown.holding_up] == [
        (blocked, "blocked", 0, f"torca ticket requeue {blocked}")
    ]
    text = CliRunner().invoke(app, ["queue", "show", default().name]).stdout
    assert f"torca ticket requeue {blocked}" in text


def test_the_waiter_of_a_cancelled_ticket_may_be_in_another_queue(store: Store) -> None:
    gone = make(store, "api", ItemState.CANCELLED)
    middle = make(store, "web", ItemState.READY, gone)
    make(store, "api", ItemState.READY, middle)
    shown = control.show_queue(None, default().name)
    assert [(h.id, h.command) for h in shown.holding_up] == [
        (gone, f"torca ticket edit {middle} --after ...")
    ]


def test_a_block_review_suggests_a_new_review_that_repeats_it(store: Store) -> None:
    review, _ = store.add_ticket(project="api", title="r", created_by="cli:x", delivers="review")
    waiter, _ = store.add_ticket(
        project="api", title="w", created_by="cli:x", after_pass=[review.id]
    )
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done' WHERE id = ?", (review.id,))
        store.set_verdict(db, review.id, "block")
    assert waiter.after_pass == (review.id,)
    command = f'torca ticket add "..." --repo api --delivers review --repeats {review.id}'
    shown = control.show_queue(None, default().name)
    assert [(h.id, h.command) for h in shown.holding_up] == [(review.id, command)]
    text = CliRunner().invoke(app, ["queue", "show", default().name]).stdout
    assert f"--repeats {review.id}" in text
