"""``torca repo`` list, show and fold (LEAN-REPOS-CONFIG)."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca.cli.main import app
from torca.config.load import load_config
from torca.config.resolve import resolve_job
from torca.contracts.parts import ItemRef
from torca.model import ItemState
from torca.store import Store
from torca.trackers.tickets import TicketsTracker, tracker_name

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[repos.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
base_branch = "main"

[repos.api-v2]
repo = "https://example.org/example-org/api"
publisher = "github"
base_branch = "develop"

[repos.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"

[projects.old-web]
repo = "https://other.example.org/example-org/web.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    cli_queue("next")  # also starts the store
    return Store(tmp_path / "data" / "torca.db")


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def ok(*arguments: str) -> Result:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result


def as_json(*arguments: str) -> Any:
    return json.loads(ok("--json", *arguments).stdout)


def add(store: Store, project: str, title: str, **fields: Any) -> int:
    return store.add_ticket(project=project, title=title, created_by="me", **fields)[0].id


def set_state(store: Store, ticket: int, state: ItemState) -> None:
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (state, ticket))


def test_list_and_show_count_the_tickets(bridge: Store) -> None:
    add(bridge, "api", "a")
    running = add(bridge, "api", "b")
    set_state(bridge, running, ItemState.RUNNING)
    add(bridge, "api", "c", state=ItemState.HELD)
    rows = {r["name"]: r for r in as_json("repo", "list")["repos"]}
    assert set(rows) == {"api", "api-v2", "web", "old-web"}
    assert (rows["api"]["running"], rows["api"]["ready"], rows["api"]["held"]) == (1, 1, 1)
    assert rows["api"]["address"] == "https://example.org/example-org/api.git"
    assert ok("repo", "list").stdout.splitlines()[0].split()[:4] == [
        "NAME", "RUNNING", "READY", "HELD"
    ]  # fmt: skip
    shown = as_json("repo", "show", "api")
    assert shown["repo"]["name"] == "api"
    assert shown["queue_name"] == "default"
    assert run("repo", "show", "nope").exit_code == 6


def test_project_commands_are_aliases_that_say_so() -> None:
    result = ok("project", "list")
    assert "`torca project` is now `torca repo`" in result.stderr
    assert result.stderr.count("\n") == 1
    assert "api" in result.stdout


def test_ticket_add_takes_repo_and_project(bridge: Store) -> None:
    ok("ticket", "add", "one", "--repo", "api", "--body", "x")
    ok("ticket", "add", "two", "--project", "api", "--body", "x")
    assert [t.project for t in bridge.list_tickets()] == ["api", "api"]


def test_fold_moves_waiting_tickets_in_order_and_lists_running_ones(bridge: Store) -> None:
    first = add(bridge, "api", "first")
    held = add(bridge, "api", "held", state=ItemState.HELD)
    second = add(bridge, "api", "second", priority=70)
    running = add(bridge, "api", "running")
    set_state(bridge, running, ItemState.RUNNING)
    review = add(bridge, "api", "review")
    set_state(bridge, review, ItemState.IN_REVIEW)
    other = add(bridge, "web", "untouched")
    before = [t.id for t in bridge.list_tickets([ItemState.READY, ItemState.HELD])]

    args = ["repo", "fold", "api", "--into", "api-v2", "--queue", "next", "--base", "release/2"]
    dry = as_json(*args, "--dry-run")
    assert dry["dry_run"]
    assert [t["id"] for t in dry["moved"]] == [second, first, held][:3]
    assert {t["id"] for t in dry["left"]} == {running, review}
    assert bridge.get_ticket(first).project == "api"  # type: ignore[union-attr]
    assert bridge.get_ticket(first).base is None  # type: ignore[union-attr]

    done = as_json(*args)
    assert [t["id"] for t in done["moved"]] == [second, first, held]
    assert {t["id"] for t in done["left"]} == {running, review}
    for ticket in (first, held, second):
        t = bridge.get_ticket(ticket)
        assert (t.project, t.base) == ("api-v2", "release/2")  # type: ignore[union-attr]
    assert bridge.get_ticket(running).project == "api"  # type: ignore[union-attr]
    assert bridge.get_ticket(other).project == "web"  # type: ignore[union-attr]
    # the line keeps its order, and the queue is the one asked for
    after = [t.id for t in bridge.list_tickets([ItemState.READY, ItemState.HELD])]
    assert [t for t in after if t != other] == [t for t in before if t != other]
    queues = {q["name"]: q for q in as_json("queue", "list")["queues"]}
    assert queues["next"]["ready"] == 2
    assert queues["next"]["held"] == 1
    # one event per ticket, with who and the old and new values
    [event] = [e for e in bridge.ticket_events(first) if e.data.get("change") == "fold"]
    assert event.data["old_project"] == "api"
    assert event.data["new_project"] == "api-v2"
    assert event.data["old_base"] is None
    assert event.data["new_base"] == "release/2"
    assert event.data["by"].startswith("cli:")

    # a second run with nothing waiting writes nothing
    again = as_json(*args)
    assert again["moved"] == []
    assert len([e for e in bridge.ticket_events(first) if e.data.get("change") == "fold"]) == 1

    # once the running ticket ended, the second run moves it
    set_state(bridge, running, ItemState.READY)
    last = as_json(*args)
    assert [t["id"] for t in last["moved"]] == [running]
    assert [t["id"] for t in last["left"]] == [review]
    assert bridge.get_ticket(running).project == "api-v2"  # type: ignore[union-attr]


def test_fold_refuses_different_addresses_and_unknown_names(bridge: Store) -> None:
    ticket = add(bridge, "web", "w")
    refused = run("repo", "fold", "web", "--into", "old-web", "--queue", "next")
    assert refused.exit_code == 1
    assert "different repository addresses" in refused.output
    assert bridge.get_ticket(ticket).project == "web"  # type: ignore[union-attr]
    assert run("repo", "fold", "web", "--into", "nope", "--queue", "next").exit_code == 6
    assert run("repo", "fold", "web", "--into", "web", "--queue", "next").exit_code == 1
    assert run("repo", "fold", "api", "--into", "api-v2", "--queue", "nope").exit_code == 6
    assert (
        run("repo", "fold", "api", "--into", "api-v2", "--queue", "next", "--base", "-x").exit_code
        == 1
    )


def test_the_job_of_a_folded_ticket_clones_the_new_profile(
    bridge: Store, config_folder: Path
) -> None:
    ticket = add(bridge, "api", "t")
    ok("repo", "fold", "api", "--into", "api-v2", "--queue", "next", "--base", "release/2")
    config = load_config(config_folder / "torca.toml")
    tracker = TicketsTracker(tracker_name(config), store=bridge, torca_config=config)
    item = tracker.get(ItemRef(tracker=tracker_name(config), id=str(ticket)))
    assert item is not None
    spec = resolve_job(item, item.project, config, 1, "inst")
    assert spec.project == "api-v2"
    assert spec.repo.url == "https://example.org/example-org/api"
    assert spec.repo.base_branch == "release/2"
    # without --base the new profile's base decides
    other = add(bridge, "api", "u")
    ok("repo", "fold", "api", "--into", "api-v2", "--queue", "next")
    item = tracker.get(ItemRef(tracker=tracker_name(config), id=str(other)))
    assert item is not None
    assert resolve_job(item, item.project, config, 1, "inst").repo.base_branch == "develop"
