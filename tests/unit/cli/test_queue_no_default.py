"""QUEUE-NO-DEFAULT: every call that adds tickets without a queue makes its own queue."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from torca_testing.fake_prefect_io import FakePrefectIO
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca import queue_store
from torca import queues as rules
from torca.cli.main import app
from torca.config.load import load_config
from torca.contracts.hostreport import HostReport, RunnerStatus, SlotInfo
from torca.control import queues as control
from torca.control.find import find_tickets
from torca.core.intake import IntakeDeps, intake_pass
from torca.model import ItemState
from torca.store import Store
from torca.trackers.tickets import TicketsTracker

CONFIG = """
[publishers.github]
type = "github"

[routes.gpu]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
route = "gpu"

[projects.docs]
repo = "https://example.org/example-org/docs.git"
publisher = "github"
"""

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()  # fresh: no queue exists, not even the catch-all


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, list(arguments), input=stdin)


def add(title: str = "t", *extra: str) -> dict[str, Any]:
    result = run("--json", "ticket", "add", title, "--repo", "api", *extra)
    assert result.exit_code == 0, result.output
    out: dict[str, Any] = json.loads(result.stdout)
    return out


def made(store: Store) -> list[queue_store.Queue]:
    return [q for q in queue_store.list_queues(store) if q.origin == queue_store.HANDOVER]


def listed(*extra: str) -> list[str]:
    result = run("--json", "queue", "list", *extra)
    assert result.exit_code == 0, result.output
    return [q["name"] for q in json.loads(result.stdout)["queues"]]


def test_each_call_makes_a_queue_with_a_drawn_name_and_named_calls_make_none(store: Store) -> None:
    first = add("one")
    (queue,) = made(store)
    assert first["queue"] == queue.name
    assert first["queues"] == [{"name": queue.name, "created": True}]
    adjective, noun = queue.name.split("-")
    assert adjective in rules.ADJECTIVES
    assert noun in rules.NOUNS
    second = add("two")
    assert second["queue"] != first["queue"]
    assert len(made(store)) == 2
    third = add("three", "--queue", first["queue"])
    assert third["queue"] == first["queue"]
    assert third["queues"] == [{"name": first["queue"], "created": False}]
    assert len(made(store)) == 2


def test_the_text_says_the_queue_and_how_to_use_it_again(store: Store) -> None:
    result = run("ticket", "add", "one", "--repo", "api")
    assert result.exit_code == 0, result.output
    (queue,) = made(store)
    assert f"made queue {queue.name}" in result.stdout
    assert f"torca ticket add ... --queue {queue.name}" in result.stdout


def test_five_json_lines_make_one_queue_and_named_lines_go_there(store: Store) -> None:
    cli_queue("mine")
    items = [{"title": f"t{n}", "repo": "api", "external_ref": f"z{n}"} for n in range(5)]
    items.append({"title": "own", "repo": "api", "external_ref": "z9", "queue": "mine"})
    result = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in items))
    assert result.exit_code == 0, result.output
    out = [json.loads(x) for x in result.stdout.splitlines()]
    (queue,) = made(store)
    assert [x["queue"] for x in out[:5]] == [queue.name] * 5
    assert out[5]["queue"] == "mine"


def test_a_repository_with_a_queue_of_a_person_makes_no_queue(store: Store) -> None:
    cli_queue("mine")
    assert run("queue", "assign", "mine", "--project", "api").exit_code == 0
    view = add("one")
    assert view["queue"] == "mine"
    assert made(store) == []
    assert (
        run("ticket", "add", "--json", "-", stdin='{"title": "x", "repo": "api"}\n').exit_code == 0
    )
    assert made(store) == []


def test_a_story_file_names_the_queue_a_person_gave_the_repository(
    store: Store, tmp_path: Path
) -> None:
    cli_queue("mine")
    assert run("queue", "assign", "mine", "--project", "api").exit_code == 0
    path = tmp_path / "stories.json"
    item = {"ref": "a", "title": "Do a", "project": "api", "body": "## What to build\n\nA thing."}
    path.write_text(json.dumps({"schema": "torca.tickets/1", "tickets": [item]}))
    result = run("ticket", "add", "--from", str(path))
    assert result.exit_code == 0, result.output
    assert "queue mine" in result.output
    assert made(store) == []


def test_a_queue_closes_at_the_next_pass_when_its_ticket_is_done_or_cancelled(store: Store) -> None:
    config = load_config(None)
    for state in (ItemState.DONE, ItemState.CANCELLED):
        view = add(f"t-{state.value}")
        (queue,) = (q for q in made(store) if q.name == view["queue"])
        with store.transaction() as db:
            db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state.value, view["id"]))
        queue_store.ensure_route_queues(store, config)
        closed, _ = queue_store.reconcile_closing(store, config)
        assert [q.id for q in closed] == [queue.id]


def test_queue_list_on_a_fresh_store_is_empty_and_shows_the_catch_all_only_with_a_ticket(
    store: Store,
) -> None:
    assert listed() == []
    store.add_ticket(project="api", title="old", created_by="me")  # no queue of its own
    names = listed()
    assert len(names) == 1  # the catch-all, while a ticket is in it
    assert run("--json", "queue", "list").exit_code == 0
    assert set(listed("--all")) >= {names[0], "gpu"}
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done'")
    assert listed() == []


def test_default_of_add_and_set_is_refused(store: Store) -> None:
    for arguments in (["add", "--default"], ["set", "gpu", "--default"]):
        result = run("queue", *arguments)
        assert result.exit_code != 0
        assert "no default queue to choose" in result.output
    cli_queue("mine")
    assert "mine" in listed()


def test_rm_is_refused_with_an_unfinished_ticket_and_keeps_the_name_of_finished_ones(
    store: Store,
) -> None:
    view = add("one")
    name = view["queue"]
    before = store.get_ticket(view["id"])
    refused = run("queue", "rm", name)
    assert refused.exit_code == 1
    assert "queue assign" in refused.output
    assert "ticket cancel" in refused.output
    assert name in listed()
    assert store.get_ticket(view["id"]) == before
    assert queue_store.find_queue(store, name)[0].deleted_at is None
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'cancelled'")
    assert run("queue", "rm", name).exit_code == 0
    shown = json.loads(run("--json", "ticket", "show", str(view["id"])).stdout)
    assert shown["queue"] == name
    (row,) = find_tickets(None).tickets
    assert row.queue == name


def test_rm_keeps_the_queue_name_of_finished_tickets_that_reached_it_by_their_project(
    store: Store,
) -> None:
    cli_queue("mine")
    assert run("queue", "assign", "mine", "--project", "api").exit_code == 0
    view = add("one")
    assert view["queue"] == "mine"
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done'")
    assert run("queue", "rm", "mine").exit_code == 0
    shown = json.loads(run("--json", "ticket", "show", str(view["id"])).stdout)
    assert shown["queue"] == "mine"


def test_a_queue_with_only_a_retry_ticket_is_listed(store: Store) -> None:
    config = load_config(None)
    queue_store.ensure_route_queues(store, config)
    store.add_ticket(project="api", title="old", created_by="me")
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'retry'")
    assert listed() == ["default"]


def test_json_lines_details_after_an_unnamed_line_keep_the_queue_and_apply_when_first(
    store: Store,
) -> None:
    items: list[dict[str, Any]] = [
        {"title": "a", "repo": "api", "external_ref": "u1"},
        {
            "title": "b",
            "repo": "api",
            "external_ref": "u2",
            "queue": {"name": "new", "priority": "high"},
        },
    ]
    late = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in items))
    assert late.exit_code == 0, late.output
    out = [json.loads(x) for x in late.stdout.splitlines()]
    assert out[0]["queue"] == out[1]["queue"]
    assert out[2]["queues"][0]["settings_kept"] is True
    assert len(store.list_tickets()) == 2
    items = [{**items[1], "external_ref": "u3"}, {**items[0], "external_ref": "u4"}]
    first = run("ticket", "add", "--json", "-", stdin="".join(json.dumps(i) + "\n" for i in items))
    assert first.exit_code == 0, first.output
    out = [json.loads(x) for x in first.stdout.splitlines()]
    assert out[0]["queue"] == out[1]["queue"]
    assert len(made(store)) == 2  # one per call
    assert next(q for q in made(store) if q.name == out[0]["queue"]).priority == "high"


def test_an_old_store_plans_the_same_before_and_after_the_upgrade(store: Store) -> None:
    config = load_config(None)
    queue_store.ensure_route_queues(store, config)
    cli_queue("mine")
    run("queue", "assign", "mine", "--project", "docs")  # a repository's queue
    run("queue", "set", "mine", "--weight", "3")
    for project in ("api", "docs", "web", "api"):  # the catch-all, repository's, route's, catch-all
        store.add_ticket(project=project, title="old", created_by="me")
    lookup = queue_store.queue_map(store, config)
    where = [lookup.of(t).name for t in store.list_tickets()]
    assert where == ["default", "mine", "gpu", "default"]
    before = _starts(store, config)
    # What a restart of the Bridge does, and a call under the new rule:
    queue_store.ensure_route_queues(store, config)
    queue_store.reconcile_closing(store, config)
    lookup = queue_store.queue_map(store, config)
    assert [lookup.of(t).name for t in store.list_tickets()] == where
    assert _starts(store, config) == before
    new = add("new")
    assert queue_store.queue_map(store, config).of(store.get_ticket(new["id"])).name == new["queue"]  # type: ignore[arg-type]
    old = [t for t in store.list_tickets() if t.id != new["id"]]
    assert [queue_store.queue_map(store, config).of(t).name for t in old] == where


def _deps(store: Store) -> IntakeDeps:
    prefect = FakePrefectIO(installation="inst01", clock=lambda: NOW)
    prefect.publish_host_report(
        HostReport(
            host="worker-1",
            ts=NOW - timedelta(seconds=5),
            accepting=True,
            routes=["default"],
            slots=SlotInfo(limit=4, used=0),
            runners={
                "claude": RunnerStatus(type="claude_agent", available=True, authenticated=True)
            },
        )
    )
    return IntakeDeps(
        config=load_config(None),
        tracker=TicketsTracker(store=store),
        prefect=prefect,
        store=store,
        clock=lambda: NOW,
    )


def _starts(store: Store, config: Any) -> list[int]:
    deps = _deps(store)
    return [int(c.item.ref.id) for c in intake_pass(deps, dry_run=True).selected]


def test_an_intake_pass_on_a_fresh_store_with_one_ticket_starts_it(store: Store) -> None:
    view = add("one")
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = 'ready'")
    assert _starts(store, load_config(None)) == [view["id"]]


def test_a_repository_stored_in_the_catch_all_gets_a_queue_per_call(
    store: Store, tmp_path: Path
) -> None:
    config = load_config()
    queue_store.ensure_route_queues(store, config)
    waiting = add("before")["id"]
    default = next(q for q in queue_store.list_queues(store) if q.is_default)
    with store.transaction() as db:  # as `queue rm` left it before 1.10
        db.execute("INSERT INTO project_queues VALUES ('api', ?)", (default.id,))
        db.execute("DELETE FROM ticket_queues WHERE ticket_id = ?", (waiting,))
    one = add("one")
    path = tmp_path / "story.yaml"
    path.write_text(
        "schema: torca.tickets/1\ntickets:\n"
        "  - ref: a\n    title: A\n    project: api\n    body: b\n"
    )
    result = run("--json", "ticket", "add", "--from", str(path))
    assert result.exit_code == 0, result.output
    assert "default" not in {one["queue"], *json.loads(result.stdout)["ticket_queues"].values()}
    kept = store.get_ticket(waiting)
    assert kept is not None
    assert queue_store.queue_of_ticket(store, kept, config).id == default.id


def test_the_catch_all_cannot_be_chosen_for_a_repository_or_a_waiting_ticket(store: Store) -> None:
    ticket = add("one")
    for arguments in (
        ("queue", "assign", "default", "--project", "api"),
        ("queue", "assign", "default", "--ticket", str(ticket["id"])),
        ("project", "set", "api", "--queue", "default"),
        ("ticket", "edit", str(ticket["id"]), "--queue", "default"),
        ("ticket", "add", "two", "--repo", "api", "--queue", "default"),
    ):
        result = run(*arguments)
        assert result.exit_code != 0, arguments
        assert "no default queue to choose" in " ".join(result.output.split()), arguments
    assert add("three")["queue"] not in {"default", ticket["queue"]}


def test_undoing_an_assign_does_not_give_a_repository_the_queue_of_its_route(store: Store) -> None:
    cli_queue("fast")
    default = next(q for q in queue_store.list_queues(store) if q.is_default)
    old = control.assign(None, "fast", projects=["web"]).detail["old_projects"]
    assert old == {"web": default.id}  # not the queue of the route gpu
    control.assign(None, old["web"], projects=["web"], undo=True)
    result = run("--json", "ticket", "add", "one", "--repo", "web")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["queue"] not in {"fast", "gpu", "default"}
