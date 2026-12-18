"""KBO-PARENT: ``group`` and ``release`` on a ticket, and their progress and cost."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.cli.sets import NOTE
from torca.cloud.allowlist import restrict
from torca.cloud.collect.ticket import ticket_data
from torca.model import ItemState
from torca.store import Store

PROJECT = '[projects.{0}]\nrepo = "https://example.org/o/{0}.git"\npublisher = "github"\n'
CONFIG = (
    '[bridge]\ninstallation = "inst"\n[routes.default]\n[runners.claude]\ntype = "claude_agent"\n'
    '[defaults]\nrunner = "claude"\nroute = "default"\n[publishers.github]\ntype = "github"\n'
    + PROJECT.format("api")
    + PROJECT.format("web")
)


@pytest.fixture(autouse=True)
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (tmp_path / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_CONFIG", str(tmp_path / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return Store.in_data_dir()


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, list(arguments), input=stdin)


def ok(*arguments: str, stdin: str | None = None) -> str:
    result = run(*arguments, stdin=stdin)
    assert result.exit_code == 0, result.output
    return result.stdout


def seed(
    store: Store,
    state: str = "ready",
    *,
    project: str = "api",
    group: str | None = "APP-3",
    cost: float | None = None,
    pr: str | None = None,
) -> int:
    ticket, _ = store.add_ticket(
        project=project, title=f"a {state} one", created_by="x", group=group, release="2.0"
    )
    with store.transaction() as db:
        db.execute(
            "UPDATE tickets SET state = ?, cost_usd = ?, pr_url = ? WHERE id = ?",
            (ItemState(state).value, cost, pr, ticket.id),
        )
    return ticket.id


def test_every_way_in_and_the_filters(store: Store, tmp_path: Path) -> None:
    names = ("--group", "APP-3", "--release", "2.0")
    ok("ticket", "add", "flag", "--repo", "api", *names)
    line = {"title": "line", "repo": "web", "group": "APP-3", "release": "2.1"}
    ok("ticket", "add", "--json", "-", stdin=json.dumps(line))
    body = "## Why\n\nx\n\n## What to build\n\nx\n\n## Tests\n\nx\n"
    story = {"ref": "s", "title": "story", "body": body, "project": "api", "group": "APP-4"}
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"schema": "torca.tickets/1", "tickets": [story]}))
    ok("ticket", "add", "--from", str(path))
    ok("ticket", "add", "plain", "--repo", "api")

    def titles(*arguments: str) -> list[str]:
        found = json.loads(ok("ticket", "list", "--json", *arguments))["tickets"]
        return [t["title"] for t in found]

    assert titles("--group", "APP-3") == ["flag", "line"]
    assert titles("--group", "APP-3", "--release", "2.1") == ["line"]
    assert titles("--group", "APP-4") == ["story"]
    assert len(titles()) == 4
    assert "group: APP-3\nrelease: 2.0\n" in ok("ticket", "show", "1")
    plain = json.loads(ok("ticket", "show", "4", "--json"))
    assert (plain["group"], plain["release"]) == (None, None)
    assert "group:" not in ok("ticket", "show", "4")
    assert run("ticket", "add", "t", "--repo", "api", "--group", " ").exit_code == 1


def test_progress_and_cost(store: Store) -> None:
    seed(store, "done", cost=1.5, pr="https://github.com/o/api/pull/5")
    seed(store, "done", project="web", cost=2.0)
    seed(store, "in_review", pr="https://github.com/o/api/pull/7")
    seed(store, "blocked", pr="https://github.com/o/api/pull/8")
    seed(store, "cancelled", cost=0.5)
    seed(store, "ready", group=None)

    shown = json.loads(ok("group", "show", "APP-3", "--json"))
    assert (shown["done"], shown["total"], shown["cancelled"]) == (2, 4, 1)
    assert shown["states"] == {"in_review": 1, "blocked": 1, "done": 2, "cancelled": 1}
    assert (shown["cost_usd"], shown["costed"]) == (4.0, 3)  # the cancelled one cost money too
    assert [url[-1] for url in shown["open_prs"]] == ["7", "8"]
    assert shown["projects"] == ["api", "web"]
    assert [t["id"] for t in shown["tickets"]] == [1, 2, 3, 4, 5]

    text = ok("group", "show", "APP-3")
    assert "group APP-3: 2 of 4 done" in text
    assert "cost: $4.00 (3 of 5 tickets have a cost)" in text
    assert NOTE in text
    listed = ok("group", "list")
    assert "2 of 4 done" in listed
    assert NOTE in listed

    one = json.loads(ok("group", "list", "--project", "web", "--json"))["sets"]
    assert [(s["key"], s["done"], s["total"]) for s in one] == [("APP-3", 1, 1)]
    release = json.loads(ok("release", "list", "--json"))["sets"]
    assert [(s["kind"], s["key"], s["total"]) for s in release] == [("release", "2.0", 5)]


def test_unknown_and_empty(store: Store) -> None:
    assert "no groups" in ok("group", "list")
    assert run("group", "show", "APP-9").exit_code == 6
    seed(store, "cancelled")
    only = json.loads(ok("group", "show", "APP-3", "--json"))
    assert (only["done"], only["total"], only["cost_usd"]) == (0, 0, None)


def test_cloud_record_has_group_and_release_only_with_tickets(store: Store) -> None:
    ticket = store.get_ticket(seed(store))
    assert ticket is not None

    def sent(*shared: str) -> tuple[Any, Any]:
        record = restrict(ticket_data(ticket, b"k" * 32), shared).model_dump()
        return record["group"], record["release"]

    assert sent("state") == (None, None)  # a group is often the source's parent key
    assert sent("state", "tickets") == ("APP-3", "2.0")
