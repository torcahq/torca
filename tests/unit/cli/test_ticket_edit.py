"""LEAN-TICKET-EDIT: change a waiting ticket instead of cancelling and adding it again."""

# ruff: noqa: PT018

import json
import threading
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why", "What to build", "Tests"]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""

BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"
NEW_BODY = "## Why\n\nsecret-reason longer\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    store = Store.in_data_dir()
    queue_store.ensure_route_queues(store, load_config(None))
    return store


def run(*arguments: str, stdin: str | None = None, json_flag: bool = False) -> Result:
    head = ["--json"] if json_flag else []
    return CliRunner().invoke(app, [*head, *arguments], input=stdin)


def add(store: Store, title: str = "t", **keys: Any) -> int:
    ticket, _ = store.add_ticket(project="api", title=title, created_by="t", body=BODY, **keys)
    return ticket.id


def edit(ticket_id: int, *arguments: str) -> dict[str, Any]:
    result = run("ticket", "edit", str(ticket_id), *arguments, json_flag=True)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def edit_events(store: Store, ticket_id: int) -> list[Any]:
    return [e for e in store.ticket_events(ticket_id) if e.data.get("change") == "edit"]


def test_each_field_alone(store: Store) -> None:
    first = add(store)
    other = add(store, "other")
    assert edit(first, "--title", "new")["changes"]["title"] == {"old": "t", "new": "new"}
    assert edit(first, "--touches", "src/", "--touches", "a.py")["changes"]["touches"] == {
        "old": [],
        "new": ["src/", "a.py"],
    }
    assert edit(first, "--after", str(other))["changes"]["after"] == {"old": [], "new": [other]}
    assert edit(first, "--model", "m1")["changes"]["model"] == {"old": None, "new": "m1"}
    assert edit(first, "--base", "release")["changes"]["base"] == {"old": None, "new": "release"}
    ticket = store.get_ticket(first)
    assert ticket is not None
    assert (ticket.title, ticket.touches, ticket.after) == ("new", ("src/", "a.py"), (other,))
    assert (ticket.overrides.model, ticket.base) == ("m1", "release")
    assert edit(first, "--touches", "none")["changes"]["touches"]["new"] == []
    assert edit(first, "--after", "none")["changes"]["after"]["new"] == []
    assert edit(first, "--base", "none")["changes"]["base"]["new"] is None
    ticket = store.get_ticket(first)
    assert ticket is not None
    assert (ticket.touches, ticket.after, ticket.base) == ((), (), None)


def test_body_and_event_never_hold_the_text(store: Store) -> None:
    ticket_id = add(store)
    view = edit(ticket_id, "--body", NEW_BODY)
    assert view["changes"]["body"] == {"old_length": len(BODY), "new_length": len(NEW_BODY)}
    assert "secret-reason" not in json.dumps(view)
    (event,) = edit_events(store, ticket_id)
    assert "secret-reason" not in json.dumps(event.data) + event.body
    assert event.data["by"].startswith("cli:")
    assert event.data["fields"]["body"]["new_length"] == len(NEW_BODY)
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None and ticket.body == NEW_BODY


def test_body_file_and_queue(store: Store, tmp_path: Path) -> None:
    ticket_id = add(store, state=ItemState.HELD)
    assert cli_queue("fast").exit_code == 0
    path = tmp_path / "b.md"
    path.write_text(NEW_BODY)
    view = edit(ticket_id, "-F", str(path), "--queue", "fast", "--title", "x2")
    assert set(view["changes"]) == {"body", "queue", "title"}
    assert view["changes"]["queue"]["new"] == "fast"
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    assert queue_store.queue_of_ticket(store, ticket, load_config(None)).name == "fast"
    assert len(edit_events(store, ticket_id)) == 1
    assert edit(ticket_id, "--queue", "fast")["changed"] is False


def test_same_edit_twice_writes_nothing(store: Store) -> None:
    ticket_id = add(store)
    assert edit(ticket_id, "--title", "n", "--touches", "a")["changed"] is True
    before = store.get_ticket(ticket_id)
    count = len(store.ticket_events(ticket_id))
    again = edit(ticket_id, "--title", "n", "--touches", "a")
    assert again == {"id": ticket_id, "changed": False, "changes": {}}
    assert store.get_ticket(ticket_id) == before
    assert len(store.ticket_events(ticket_id)) == count


@pytest.mark.parametrize(
    "state",
    [
        ItemState.CLAIMED,
        ItemState.RUNNING,
        ItemState.IN_REVIEW,
        ItemState.DONE,
        ItemState.CANCELLED,
    ],
)
def test_refused_once_started(store: Store, state: ItemState) -> None:
    ticket_id = add(store)
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, ticket_id))
    result = run("ticket", "edit", str(ticket_id), "--title", "x")
    assert result.exit_code == 1
    assert state.value in result.output
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None and ticket.title == "t"
    assert not edit_events(store, ticket_id)


def test_refusals_change_nothing(store: Store) -> None:
    a, b = add(store, "a"), add(store, "b")
    edit(b, "--after", str(a))
    for arguments in (
        [str(a), "--after", str(b)],  # a cycle
        [str(a), "--after", str(a)],  # itself
        [str(a), "--after", "999"],  # unknown
        [str(a), "--body", "## Why\n\nonly"],  # missing sections
        [str(a), "--queue", "nowhere", "--title", "z"],  # unknown queue, not made
    ):
        result = run("ticket", "edit", *arguments)
        assert result.exit_code == 1, arguments
    ticket = store.get_ticket(a)
    assert ticket is not None and (ticket.title, ticket.after, ticket.body) == ("a", (), BODY)
    assert "nowhere" not in {q.name for q in queue_store.list_queues(store)}
    assert run("ticket", "edit", str(a)).exit_code != 0


def test_removed_prerequisite_frees_the_ticket(store: Store) -> None:
    a, b = add(store, "a"), add(store, "b")
    edit(b, "--after", str(a))
    assert [t.id for t in store.list_tickets([ItemState.READY], unblocked=True)] == [a]
    edit(b, "--after", "none")
    assert {t.id for t in store.list_tickets([ItemState.READY], unblocked=True)} == {a, b}


def test_json_lines(store: Store) -> None:
    a, b = add(store, "a"), add(store, "b")
    stdin = "".join(
        json.dumps(x) + "\n"
        for x in (
            {"id": a, "title": "a2", "touches": ["x/"]},
            {"id": b, "title": "b"},
            {"title": "no id"},
            {"id": 99, "title": "q"},
        )
    )
    result = run("ticket", "edit", "--json", "-", stdin=stdin)
    out = [json.loads(x) for x in result.stdout.splitlines()]
    assert result.exit_code != 0
    assert out[0]["changed"] is True and out[1]["changed"] is False
    assert "error" in out[2] and "error" in out[3]
    ticket = store.get_ticket(a)
    assert ticket is not None and (ticket.title, ticket.touches) == ("a2", ("x/",))


def race(ticket_id: int) -> str:
    """Claim and edit one ticket on two connections at once; the edit's exit code."""
    results: list[str] = []
    gate = threading.Barrier(2)

    def claim() -> None:
        other = Store.in_data_dir()
        gate.wait()
        with other.transaction() as db:
            db.execute("UPDATE tickets SET state = 'claimed' WHERE id = ?", (ticket_id,))

    def change() -> None:
        gate.wait()
        results.append(str(run("ticket", "edit", str(ticket_id), "--title", "z").exit_code))

    threads = [threading.Thread(target=claim), threading.Thread(target=change)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results[0]


def test_edit_and_claim_at_the_same_moment(store: Store) -> None:
    # Whichever takes the write lock first decides; the other sees its result.
    for _ in range(5):
        ticket_id = add(store)
        code = race(ticket_id)
        ticket = store.get_ticket(ticket_id)
        assert ticket is not None
        assert ticket.state is ItemState.CLAIMED
        edited = ticket.title == "z"
        assert code == ("0" if edited else "1")
        assert len(edit_events(store, ticket_id)) == (1 if edited else 0)
