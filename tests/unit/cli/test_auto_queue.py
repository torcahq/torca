"""QUEUE-NAME: a story file without a queue, or with ``queue: new``, gets a drawn queue name."""

import json
import random
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca import auto_queue, queue_store
from torca import queues as rules
from torca.cli.main import app
from torca.config.load import load_config
from torca.control import storyimport
from torca.mcp.tools import tickets as mcp_tickets
from torca.queue_spec import QueueSpec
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

BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    store = Store.in_data_dir()
    queue_store.ensure_route_queues(store, load_config(None))
    return store


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, list(arguments), input=stdin)


def ticket(ref: str, project: str = "api", **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": f"Do {ref}", "project": project, "body": BODY, **keys}


def document(tickets: list[dict[str, Any]], **top: Any) -> str:
    return json.dumps({"schema": "torca.tickets/1", **top, "tickets": tickets})


def story(tmp_path: Path, tickets: list[dict[str, Any]], **top: Any) -> str:
    path = tmp_path / "stories.json"
    path.write_text(document(tickets, **top))
    return str(path)


def add_file(path: str) -> dict[str, Any]:
    result = run("--json", "ticket", "add", "--from", path)
    assert result.exit_code == 0, result.output
    out: dict[str, Any] = json.loads(result.stdout)
    return out


def queue_of(store: Store, ticket_id: int) -> str:
    found = store.get_ticket(ticket_id)
    assert found is not None
    return queue_store.queue_of_ticket(store, found, load_config(None)).name


def seeded() -> random.Random:
    return random.Random(7)  # noqa: S311 - a test draws names from a seed


def made(store: Store) -> list[queue_store.Queue]:
    return [q for q in queue_store.list_queues(store) if q.origin == queue_store.HANDOVER]


def keyed(*refs: tuple[str, str]) -> list[dict[str, Any]]:
    return [ticket(ref, project, external_ref=f"x-{ref}") for ref, project in refs]


THREE = keyed(("a", "api"), ("b", "web"), ("c", "api"))


def test_three_tickets_of_two_repositories_get_one_new_queue(store: Store, tmp_path: Path) -> None:
    view = add_file(story(tmp_path, THREE))
    (queue,) = made(store)
    assert queue.origin == "handover"
    assert [queue_of(store, i) for i in (1, 2, 3)] == [queue.name] * 3
    assert view["ticket_queues"] == {"a": queue.name, "b": queue.name, "c": queue.name}
    assert view["queues"] == [{"name": queue.name, "created": True}]
    other = [ticket("d"), ticket("e")]
    text = run("ticket", "add", "--from", story(tmp_path, other))
    assert text.stdout.count("made queue ") == 1


def test_the_same_file_again_makes_nothing_and_a_fourth_ticket_joins(
    store: Store, tmp_path: Path
) -> None:
    add_file(story(tmp_path, THREE))
    (queue,) = made(store)
    again = add_file(story(tmp_path, THREE))
    assert again["batch"] is None
    assert "queues" not in again
    assert len(made(store)) == 1
    more = add_file(story(tmp_path, [*THREE, *keyed(("d", "web"))]))
    assert more["refs"]["d"]["created"] is True
    assert more["ticket_queues"] == {"d": queue.name}
    assert more["queues"] == [{"name": queue.name, "created": False}]
    assert len(made(store)) == 1
    assert queue_of(store, more["tickets"]["d"]) == queue.name


def test_existing_tickets_in_a_queue_of_a_person_do_not_pull_new_ones(
    store: Store, tmp_path: Path
) -> None:
    cli_queue("mine")
    run("queue", "assign", "mine", "--project", "web")
    add_file(story(tmp_path, keyed(("a", "web"))))  # one ticket: no new queue, goes to `mine`
    assert made(store) == []
    view = add_file(story(tmp_path, [*keyed(("a", "web")), *keyed(("b", "api"), ("c", "api"))]))
    # The existing ticket is in a queue made by a person: rule 2 applies to the new ones.
    (queue,) = made(store)
    assert view["ticket_queues"] == {"b": queue.name, "c": queue.name}


def test_a_repository_with_a_queue_of_a_person_keeps_it(store: Store, tmp_path: Path) -> None:
    cli_queue("mine")
    assert run("queue", "assign", "mine", "--project", "web").exit_code == 0
    view = add_file(story(tmp_path, [ticket("a"), ticket("b", "web"), ticket("c")]))
    (queue,) = made(store)
    assert view["ticket_queues"] == {"a": queue.name, "b": "mine", "c": queue.name}
    assert [queue_of(store, i) for i in (1, 2, 3)] == [queue.name, "mine", queue.name]


def test_one_ticket_file_gets_its_own_queue_and_a_named_queue_makes_none(
    store: Store, tmp_path: Path
) -> None:
    view = add_file(story(tmp_path, [ticket("a")]))
    (queue,) = made(store)
    assert view["queues"] == [{"name": queue.name, "created": True}]
    cli_queue("own")
    view = add_file(story(tmp_path, [ticket("b", queue="own"), ticket("c", "web")]))
    assert view["ticket_queues"]["b"] == "own"
    assert len(made(store)) == 2  # one for `a`, one for `c`; "own" was made by a person


def test_queue_new_on_lines_of_one_call_shares_one_queue(store: Store) -> None:
    def line(n: int, **keys: Any) -> dict[str, Any]:
        return {"title": f"t{n}", "repo": "api", "external_ref": f"x{n}", **keys}

    items = [line(1, queue="new"), line(2, queue={"name": "new"}), line(3)]
    result = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in items))
    assert result.exit_code == 0, result.output
    out = [json.loads(x) for x in result.stdout.splitlines()]
    # One call makes one new queue, for lines that say `new` and lines that name none.
    (queue,) = made(store)
    assert [x.get("queue") for x in out[:3]] == [queue.name] * 3
    assert out[3] == {"queues": [{"name": queue.name, "created": True}]}
    # Lines without queue in another call: one more queue for the call, not one per line.
    result = run(
        "ticket",
        "add",
        "--json",
        "-",
        stdin=json.dumps(line(4)) + "\n" + json.dumps(line(5)) + "\n",
    )
    assert len(made(store)) == 2


def test_five_json_lines_without_a_queue_make_one_queue_and_named_lines_go_there(
    store: Store,
) -> None:
    cli_queue("mine")
    items = [{"title": f"t{n}", "repo": "api", "external_ref": f"y{n}"} for n in range(5)]
    items.append({"title": "named", "repo": "api", "queue": "mine", "external_ref": "y9"})
    result = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in items))
    assert result.exit_code == 0, result.output
    out = [json.loads(x) for x in result.stdout.splitlines()]
    (queue,) = made(store)
    assert [x["queue"] for x in out[:5]] == [queue.name] * 5
    assert out[5]["queue"] == "mine"


def test_queue_new_file_added_again_with_one_more_ticket_joins_its_queue(
    store: Store, tmp_path: Path
) -> None:
    both = keyed(("a", "api"), ("b", "web"))
    add_file(story(tmp_path, both, queue="new"))
    (queue,) = made(store)
    more = add_file(story(tmp_path, [*both, *keyed(("c", "api"))], queue="new"))
    assert more["ticket_queues"] == {"c": queue.name}
    assert len(made(store)) == 1
    # The tickets of the file are in two queues, or in one a person made: a new queue is made.
    cli_queue("mine")
    moved = run("ticket", "edit", str(more["tickets"]["c"]), "--queue", "mine")
    assert moved.exit_code == 0, moved.output
    again = add_file(story(tmp_path, [*both, *keyed(("c", "api"), ("d", "api"))], queue="new"))
    assert again["ticket_queues"]["d"] != queue.name
    assert len(made(store)) == 2


def test_different_details_for_new_are_an_error_of_the_line_and_of_the_file(
    store: Store, tmp_path: Path
) -> None:
    first = {"title": "t1", "repo": "api", "queue": {"name": "new", "priority": "high"}}
    second = {"title": "t2", "repo": "api", "queue": {"name": "new", "priority": "low"}}
    result = run(
        "ticket", "add", "--json", "-", stdin=json.dumps(first) + "\n" + json.dumps(second)
    )
    out = [json.loads(x) for x in result.stdout.splitlines()]
    assert "different details" in out[1]["error"]
    (queue,) = made(store)
    assert queue.priority == "high"
    path = story(
        tmp_path,
        [
            ticket("a", queue={"name": "new", "priority": "high"}),
            ticket("b", queue={"name": "new", "priority": "low"}),
        ],
    )
    refused = run("ticket", "add", "--from", path)
    assert refused.exit_code != 0
    assert "different details" in refused.output
    assert len(made(store)) == 1
    assert len(store.list_tickets()) == 1


def test_ticket_add_queue_new_and_dry_run(store: Store, tmp_path: Path) -> None:
    result = run("--json", "ticket", "add", "Add it", "--repo", "api", "--queue", "new")
    assert result.exit_code == 0, result.output
    (queue,) = made(store)
    assert json.loads(result.stdout)["queues"] == [{"name": queue.name, "created": True}]
    path = story(tmp_path, [ticket("a"), ticket("b")])
    dry = run("--json", "ticket", "add", "--from", path, "--dry-run")
    assert dry.exit_code == 0, dry.output
    view = json.loads(dry.stdout)
    assert view["new_queue"] == ["a", "b"]
    assert all(t["new_queue"] and t["queue"] is None for t in view["tickets"])
    text = run("ticket", "add", "--from", path, "--dry-run")
    assert "a new queue would be made for: a, b" in text.stdout
    assert len(made(store)) == 1
    assert len(store.list_tickets()) == 1


def test_a_refused_file_leaves_no_queue(store: Store, tmp_path: Path) -> None:
    path = story(tmp_path, [ticket("a"), ticket("b", after=["nope"])])
    assert run("ticket", "add", "--from", path).exit_code != 0
    assert made(store) == []
    refused = story(tmp_path, [ticket("a", queue="new"), ticket("b", queue="Bad Name")])
    assert run("ticket", "add", "--from", refused).exit_code != 0
    assert made(store) == []
    assert store.list_tickets() == []


def test_a_taken_drawn_name_is_not_used(store: Store, tmp_path: Path) -> None:
    drawn = rules.generate_name(lambda _: False, seeded())
    queue_store.add_queue(store, drawn, actor="test")
    plan = storyimport.read(None, story(tmp_path, THREE))
    view = storyimport.create(plan, approve=False, rng=seeded())
    (use,) = view.queues
    assert use.created
    assert use.name != drawn
    assert {q.name for q in made(store)} == {use.name}


def test_the_mcp_tool_gives_the_same_result(store: Store) -> None:
    text = document(THREE)
    checked = mcp_tickets.validate(None, text)
    assert checked["valid"]
    assert checked["new_queue"] == ["a", "b", "c"]
    assert made(store) == []
    added = mcp_tickets.add(None, text)
    (queue,) = made(store)
    assert added["ticket_queues"] == {"a": queue.name, "b": queue.name, "c": queue.name}
    assert added["queues"] == [{"name": queue.name, "created": True}]


def test_details_of_a_later_line_that_the_made_queue_lacks_are_reported_as_not_applied(
    store: Store,
) -> None:
    lines = [
        {"title": "t1", "repo": "api", "queue": "new"},
        {"title": "t2", "repo": "api", "queue": {"name": "new", "priority": "high"}},
        {"title": "t3", "repo": "api", "queue": "new"},
    ]
    result = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in lines))
    out = [json.loads(x) for x in result.stdout.splitlines()]
    (queue,) = made(store)
    assert result.exit_code == 0, result.output
    assert [x["queue"] for x in out[:3]] == [queue.name] * 3
    assert out[3] == {"queues": [{"name": queue.name, "created": True, "settings_kept": True}]}
    assert queue.priority == "normal"


def test_a_failed_line_forgets_its_drawn_name(store: Store) -> None:
    drawn = auto_queue.NewQueue(random.Random(1))  # noqa: S311
    with store.transaction() as db:
        first = drawn.resolve(db, QueueSpec(name="new"), store.clock())
    drawn.forget()  # line 1 rolled back
    # Somebody makes a queue with that name meanwhile; line 2 must not join it.
    run("queue", "add", first.name)
    with store.transaction() as db:
        second = drawn.resolve(db, QueueSpec(name="new"), store.clock())
    assert second.name != first.name
