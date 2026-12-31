"""LEAN-TICKET-QUEUE: a new ticket names its queue; the queue is made when it is missing."""

import json
import re
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""

BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    store = Store.in_data_dir()
    queue_store.ensure_route_queues(store, load_config(None))  # as the Bridge does when it starts
    return store


def run(*arguments: str, stdin: str | None = None, json_flag: bool = False) -> Result:
    head = ["--json"] if json_flag else []
    return CliRunner().invoke(app, [*head, *arguments], input=stdin)


def lines(*items: dict[str, Any]) -> str:
    return "".join(json.dumps(item) + "\n" for item in items)


def hand(*items: dict[str, Any]) -> tuple[int, list[dict[str, Any]]]:
    result = run("ticket", "add", "--json", "-", stdin=lines(*items))
    if result.exception and not isinstance(result.exception, SystemExit):
        raise result.exception
    return result.exit_code, [json.loads(x) for x in result.stdout.splitlines()]


def item(n: int, **keys: Any) -> dict[str, Any]:
    return {"title": f"t{n}", "repo": "api", "external_ref": f"x{n}", **keys}


def queue_names(store: Store) -> set[str]:
    return {q.name for q in queue_store.list_queues(store)}


def queue_of(store: Store, ticket_id: int) -> str:
    ticket = store.get_ticket(ticket_id)
    assert ticket is not None
    return queue_store.queue_of_ticket(store, ticket, load_config(None)).name


def test_handover_makes_one_queue_for_three_tickets(store: Store) -> None:
    spec = {"priority": "high", "weight": 2, "max_running": 4}  # no name: the same as `new`
    code, out = hand(item(1, queue=spec), item(2, queue="new"), item(3, queue=spec))
    assert code == 0, out
    name = out[0]["queue"]
    assert re.fullmatch(r"[a-z]+-[a-z]+", name)
    assert [x["queue"] for x in out[:3]] == [name] * 3
    assert out[3] == {"queues": [{"name": name, "created": True}]}
    queue = queue_store.find_queue(store, name)[0]
    assert (queue.priority, queue.weight, queue.max_running) == ("high", 2, 4)
    assert [queue_of(store, i) for i in (1, 2, 3)] == [name] * 3
    events = queue_store.queue_events(store, queue.id)
    assert [e.what for e in events] == ["add", "assign"] + ["assign"] * 2


def test_the_name_of_the_first_answer_adds_tickets_later(store: Store) -> None:
    _, out = hand(item(1, queue="new"))
    name = out[0]["queue"]
    code, later = hand(item(2, queue=name), item(3, queue={"name": name, "priority": "low"}))
    assert code == 0, later
    assert later[2] == {"queues": [{"name": name, "created": False, "settings_kept": True}]}
    assert [queue_of(store, i) for i in (1, 2, 3)] == [name] * 3


def test_a_closed_queue_opens_again_with_its_name(store: Store) -> None:
    _, out = hand(item(1, queue="new"))
    name = out[0]["queue"]
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done' WHERE id = 1")
    assert run("queue", "close", name).exit_code == 0
    assert queue_store.find_queue(store, name)[0].closed_at is not None
    code, later = hand(item(2, queue=name))
    assert code == 0, later
    assert queue_store.find_queue(store, name)[0].closed_at is None


def test_a_file_added_again_with_all_tickets_is_not_refused_for_its_queue(
    store: Store, tmp_path: Path
) -> None:
    cli_queue("gone")
    path = story(
        tmp_path, [ticket("a", external_ref="x-a", queue="gone")], queue={"priority": "high"}
    )
    assert run("ticket", "add", "--from", path).exit_code == 0
    run("queue", "rm", "gone")  # its name is unknown now
    again = run("ticket", "add", "--from", path)
    assert again.exit_code == 0, again.output
    assert len(store.list_tickets()) == 1


def test_the_same_handover_again_adds_nothing(store: Store) -> None:
    items = [item(1, queue="new"), item(2, queue="new")]
    _, first = hand(*items)
    name = first[0]["queue"]
    before = len(queue_store.queue_events(store, queue_store.find_queue(store, name)[0].id))
    code, out = hand(*items)
    assert code == 0
    assert [x.get("created") for x in out[:2]] == [False, False]
    assert len(out) == 2  # no queue used, no summary
    assert len(store.list_tickets()) == 2
    after = len(queue_store.queue_events(store, queue_store.find_queue(store, name)[0].id))
    assert after == before


def test_a_name_no_queue_has_is_refused_with_the_closest(store: Store, tmp_path: Path) -> None:
    cli_queue("clarify")
    before = queue_names(store)
    code, out = hand(item(1, queue="clarfy"), item(2, queue={"name": "clarfy", "weight": 2}))
    assert code != 0
    assert all("error" in x for x in out)
    assert "'clarify'" in out[0]["error"]
    assert "leave the queue out of a story file, or use 'new', for a new one" in out[0]["error"]
    option = run("ticket", "add", "Add it", "--repo", "api", "--queue", "clarfy")
    assert option.exit_code != 0
    assert "'clarify'" in option.output
    path = story(tmp_path, [ticket("a"), ticket("b", queue="clarfy")])
    for flags in ((), ("--dry-run",)):
        result = run("ticket", "add", "--from", path, *flags)
        assert result.exit_code == 2
        assert "'clarify'" in result.output
    top = run("ticket", "add", "--from", story(tmp_path, [ticket("a")], queue="clarfy"))
    assert top.exit_code == 2
    assert queue_names(store) == before
    assert store.list_tickets() == []


def test_existing_queue_is_used_not_changed(store: Store) -> None:
    assert cli_queue("clarify", "--priority", "low").exit_code == 0
    code, out = hand(item(1, queue={"name": "clarify", "priority": "high", "weight": 5}))
    assert code == 0
    assert out[1] == {"queues": [{"name": "clarify", "created": False, "settings_kept": True}]}
    queue = queue_store.find_queue(store, "clarify")[0]
    assert (queue.priority, queue.weight) == ("low", 1)
    assert queue_of(store, 1) == "clarify"
    # The same details as the queue has: used, nothing to say.
    _, out = hand(item(2, queue={"name": "clarify", "priority": "low"}))
    assert out[1] == {"queues": [{"name": "clarify", "created": False}]}


def test_old_name_counts_as_that_queue(store: Store) -> None:
    cli_queue("clarify")
    queue_store.rename_queue(store, "clarify", "ask", actor="test")  # an earlier torca renamed it
    _, out = hand(item(1, queue="clarify"))
    assert out[0]["queue"] == "ask"
    assert queue_names(store) >= {"ask"}
    assert "clarify" not in queue_names(store)


def test_without_queue_the_call_gets_a_queue_of_its_own(store: Store) -> None:
    result = run("ticket", "add", "Add it", "--repo", "api", json_flag=True)
    view = json.loads(result.stdout)
    assert view["id"] == 1
    assert view["created"] is True
    assert view["queues"] == [{"name": view["queue"], "created": True}]
    _, out = hand(item(2))
    assert out[0]["queue"] != view["queue"]  # another call: another queue


def test_refused_ticket_leaves_no_queue(store: Store) -> None:
    before = queue_names(store)
    code, out = hand(item(1, queue="new", after=["nope"]))
    assert code != 0
    assert "error" in out[0]
    assert queue_names(store) == before
    assert store.list_tickets() == []


def test_bad_name_reserved_and_deleted_names(store: Store) -> None:
    code, out = hand(
        item(1, queue="Bad_Name"),
        item(2, queue="none"),
        item(3, queue={"name": "ok", "weight": 0}),
        item(4, queue={"name": "ok", "priority": "urgent"}),
    )
    assert code != 0
    assert all("error" in x for x in out)
    cli_queue("gone")
    run("queue", "rm", "gone")
    code, out = hand(item(5, queue="gone"))
    assert code != 0
    assert "no queue 'gone'" in out[0]["error"]
    assert queue_names(store) <= {"default"}
    assert store.list_tickets() == []


def test_ticket_add_queue_option_makes_the_queue(store: Store) -> None:
    result = run("ticket", "add", "Add it", "--repo", "api", "--queue", "new")
    assert result.exit_code == 0, result.output
    assert "added ticket 1" in result.stdout
    name = queue_of(store, 1)
    assert f"made queue {name}" in result.stdout
    result = run("ticket", "add", "More", "--repo", "api", "--queue", name, json_flag=True)
    view = json.loads(result.stdout)
    assert view["queue"] == name
    assert view["queues"] == [{"name": name, "created": False}]


def ticket(ref: str, **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": f"Do {ref}", "project": "api", "body": BODY, **keys}


def story(tmp_path: Path, tickets: list[dict[str, Any]], **top: Any) -> str:
    path = tmp_path / "stories.json"
    path.write_text(json.dumps({"schema": "torca.tickets/1", **top, "tickets": tickets}))
    return str(path)


def test_story_file_top_queue_and_own_queue(store: Store, tmp_path: Path) -> None:
    cli_queue("other")
    path = story(
        tmp_path,
        [ticket("a"), ticket("b", queue="other"), ticket("c")],
        queue={"priority": "high"},
    )
    result = run("ticket", "add", "--from", path, json_flag=True)
    assert result.exit_code == 0, result.output
    view = json.loads(result.stdout)
    name = view["ticket_queues"]["a"]
    assert view["ticket_queues"] == {"a": name, "b": "other", "c": name}
    assert view["queues"] == [
        {"name": name, "created": True},
        {"name": "other", "created": False},
    ]
    assert queue_store.find_queue(store, name)[0].priority == "high"
    assert [queue_of(store, i) for i in (1, 2, 3)] == [name, "other", name]
    text = run("ticket", "add", "--from", story(tmp_path, [ticket("d")], queue=name))
    assert "made queue" not in text.stdout


def test_story_file_text_names_each_queue_made(tmp_path: Path) -> None:
    result = run("ticket", "add", "--from", story(tmp_path, [ticket("a")], queue="new"))
    assert result.exit_code == 0, result.output
    assert result.stdout.count("made queue ") == 1


def test_story_file_dry_run_reports_and_makes_nothing(store: Store, tmp_path: Path) -> None:
    before = queue_names(store)
    path = story(tmp_path, [ticket("a", queue="Bad Name"), ticket("b")], queue="new")
    result = run("ticket", "add", "--from", path, "--dry-run")
    assert result.exit_code == 2
    cli_queue("gone")
    run("queue", "rm", "gone")
    path = story(tmp_path, [ticket("a", queue="gone")])
    result = run("ticket", "add", "--from", path, "--dry-run")
    assert result.exit_code == 2
    assert "no queue 'gone'" in result.output
    good = story(tmp_path, [ticket("a")], queue="new")
    assert run("ticket", "add", "--from", good, "--dry-run").exit_code == 0
    assert queue_names(store) == before
    assert store.list_tickets() == []


def test_story_file_with_a_refused_ticket_leaves_no_queue(store: Store, tmp_path: Path) -> None:
    cli_queue("gone")
    run("queue", "rm", "gone")
    before = queue_names(store)
    path = story(tmp_path, [ticket("a", queue="new"), ticket("b", queue="gone")])
    assert run("ticket", "add", "--from", path).exit_code != 0
    assert queue_names(store) == before
    assert store.list_tickets() == []


def test_the_default_queue_can_be_named_while_it_has_the_name(store: Store, tmp_path: Path) -> None:
    code, out = hand(item(1, queue="default"))
    assert code == 0, out
    assert out[0]["queue"] == "default"
    assert out[1] == {"queues": [{"name": "default", "created": False}]}
    assert queue_of(store, 1) == "default"
    queue_store.rename_queue(store, "default", "main", actor="test")
    with store.transaction() as db:
        db.execute("DELETE FROM queue_aliases")  # the old name has run out
    code, out = hand(item(2, queue="default"))
    assert code != 0
    assert "no queue 'default'" in out[0]["error"]
    path = story(tmp_path, [ticket("a", queue="default")])
    result = run("ticket", "add", "--from", path, "--dry-run")
    assert result.exit_code == 2
    assert "no queue 'default'" in result.output
    assert queue_names(store) == {"main"}


def test_a_refusal_after_the_queue_was_made_leaves_nothing(
    store: Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = queue_names(store)

    def refuse(*_: object, **__: object) -> None:
        raise queue_store.QueueConflict("changed in between")

    monkeypatch.setattr(queue_store, "_assign_in", refuse)
    code, out = hand(item(1, queue="new"))
    assert code != 0
    assert "changed in between" in out[0]["error"]
    result = run("ticket", "add", "--from", story(tmp_path, [ticket("a", queue="new")]))
    assert isinstance(result.exception, SystemExit)  # an error line, no traceback
    assert "changed in between" in result.output
    assert queue_names(store) == before
    assert store.list_tickets() == []


# ------------------------------------------------------------------------- LEAN-TICKET-BASE


def test_a_ticket_and_a_queue_name_a_base(store: Store) -> None:
    code, out = hand(
        item(2, queue={"base": "release/2"}),
        item(1, base="milestone/7"),
        item(3),
    )
    assert code == 0, out
    assert queue_store.find_queue(store, out[0]["queue"])[0].base == "release/2"
    ticket = store.get_ticket(2)
    assert ticket is not None
    assert ticket.base == "milestone/7"
    for text in ("--base=-x", "--base= "):
        bad = run("ticket", "add", "t", "--repo", "api", text, "--body", BODY)
        assert bad.exit_code != 0


def test_ticket_add_base_and_show_says_where_it_came_from(store: Store) -> None:
    done = run("ticket", "add", "Fix it", "--repo", "api", "--base", "milestone/7", "--body", BODY)
    assert done.exit_code == 0, done.output
    assert cli_queue("rel", "--base", "release/2").exit_code == 0
    plain = run("ticket", "add", "Other", "--repo", "api", "--queue", "rel", "--body", BODY)
    assert plain.exit_code == 0, plain.output
    first = json.loads(run("ticket", "show", "1", json_flag=True).stdout)
    assert (first["base"], first["resolved_base"], first["base_source"]) == (
        "milestone/7",
        "milestone/7",
        "ticket",
    )
    second = json.loads(run("ticket", "show", "2", json_flag=True).stdout)
    assert (second["base"], second["resolved_base"], second["base_source"]) == (
        None,
        "release/2",
        "queue:rel",
    )
    assert "release/2 (queue rel)" in run("ticket", "show", "2").stdout
    third = run("ticket", "add", "Third", "--repo", "api", "--body", BODY)
    assert third.exit_code == 0
    assert "main (project)" in run("ticket", "show", "3").stdout


def test_queue_set_base_and_none_clears_it(store: Store) -> None:
    assert cli_queue("rel").exit_code == 0
    assert run("queue", "set", "rel", "--base", "release/2").exit_code == 0
    assert queue_store.find_queue(store, "rel")[0].base == "release/2"
    shown = json.loads(run("queue", "show", "rel", json_flag=True).stdout)
    assert shown["queue"]["base"] == "release/2" or shown["base"] == "release/2"
    again = run("queue", "set", "rel", "--base", "release/2", json_flag=True)
    assert json.loads(again.stdout)["changed"] is False
    assert run("queue", "set", "rel", "--base", "none").exit_code == 0
    assert queue_store.find_queue(store, "rel")[0].base is None
    assert run("queue", "set", "rel", "--base", "-x").exit_code != 0
