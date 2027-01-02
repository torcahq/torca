"""REVIEW-REPEATS on the command line, in story files and through MCP."""

import json
from pathlib import Path
from typing import Any

import click
import pytest
from typer.testing import CliRunner, Result

from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.mcp.tools import tickets as mcp_tickets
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


@pytest.fixture
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    found = Store.in_data_dir()
    queue_store.ensure_route_queues(found, load_config(None))
    return found


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, ["ticket", *arguments], input=stdin)


def review(store: Store, title: str, project: str = "api", **kw: Any) -> int:
    ticket, _ = store.add_ticket(
        project=project, title=title, created_by="t", body="x", delivers="review", **kw
    )
    return ticket.id


def test_ticket_add_and_show(bridge: Store) -> None:
    assert run("add", "r1", "--repo", "api", "--delivers", "review").exit_code == 0
    assert run("add", "c", "--repo", "api").exit_code == 0
    r1, change = bridge.list_tickets()
    added = run("add", "r2", "--repo", "api", "--delivers", "review", "--repeats", str(r1.id))
    assert added.exit_code == 0, added.output
    r2 = bridge.list_tickets()[-1]
    assert r2.repeats == r1.id
    assert json.loads(run("show", str(r2.id), "--json").stdout)["repeats"] == r1.id
    assert json.loads(run("show", str(r1.id), "--json").stdout)["repeated_by"] == [r2.id]
    assert "repeats" in run("show", str(r2.id)).output
    assert "repeated by" in run("show", str(r1.id)).output
    for args, text in (
        (("--repeats", str(r1.id)), "only a review can repeat"),
        (("--delivers", "report", "--repeats", str(r1.id)), "only a review can repeat"),
        (("--delivers", "review", "--repeats", str(change.id)), "not a review"),
        (("--delivers", "review", "--repeats", "999"), "unknown"),
        (("--delivers", "review", "--repeats", "x"), "--repeats takes"),
    ):
        result = run("add", "bad", "--repo", "api", *args)
        assert result.exit_code != 0, args
        plain = " ".join(click.unstyle(result.output).replace("│", " ").split())  # CI has colours
        assert text in plain, (args, plain)
    other = run("add", "bad", "--repo", "web", "--delivers", "review", "--repeats", str(r1.id))
    assert other.exit_code != 0
    assert "another repository" in other.output
    assert len(bridge.list_tickets()) == 3


def test_json_lines(bridge: Store) -> None:
    r1 = review(bridge, "r1")
    lines = [
        {"title": "ok", "repo": "api", "delivers": "review", "repeats": r1},
        {"title": "bad", "repo": "api", "repeats": r1},
    ]
    result = run("add", "--json", "-", stdin="".join(json.dumps(x) + "\n" for x in lines))
    out = [json.loads(x) for x in result.stdout.splitlines() if "queues" not in x]
    assert "error" not in out[0]
    assert "only a review can repeat" in out[1]["error"]
    added = bridge.get_ticket(out[0]["id"])
    assert added is not None
    assert added.repeats == r1


def story(tmp_path: Path, *tickets: dict[str, Any]) -> str:
    base = {"body": "## Why\n\nx\n", "project": "api"}
    path = tmp_path / "s.json"
    path.write_text(
        json.dumps({"schema": "torca.tickets/1", "tickets": [{**base, **t} for t in tickets]})
    )
    return str(path)


def test_story_file_with_refs(bridge: Store, tmp_path: Path) -> None:
    old = review(bridge, "old", external_ref="old-review")
    with bridge.transaction() as db:
        db.execute("UPDATE tickets SET state = 'done' WHERE id = ?", (old,))
        bridge.set_verdict(db, old, "block")
    path = story(
        tmp_path,
        {"ref": "a", "title": "a", "delivers": "review", "repeats": old},
        {"ref": "b", "title": "b", "delivers": "review", "repeats": "a"},
        {"ref": "c", "title": "c", "delivers": "review", "repeats": "ref:old-review"},
        {"ref": "w", "title": "w", "after_pass": [old]},
    )
    preview = run("add", "--from", path, "--dry-run")
    assert preview.exit_code == 0, preview.output
    assert f'waits for "c" of this file to pass (it repeats {old})' in preview.output
    assert run("add", "--from", path).exit_code == 0
    a, b, c, w = bridge.list_tickets()[1:]
    assert (a.repeats, b.repeats, c.repeats) == (old, a.id, old)
    assert w.after_pass == (old,)


@pytest.mark.parametrize(
    ("ticket", "text"),
    [
        ({"repeats": "r"}, "only a review can repeat"),
        ({"delivers": "report", "repeats": "r"}, "only a review can repeat"),
        ({"delivers": "review", "repeats": "c"}, "does not deliver a review"),
        ({"delivers": "review", "repeats": "nobody"}, "no ticket in this file"),
        ({"delivers": "review", "repeats": 999}, "no ticket 999"),
        ({"delivers": "review", "repeats": "ref:none"}, "external_ref"),
        ({"delivers": "review", "repeats": "y"}, "cycle"),
        ({"delivers": "review", "repeats": "r", "project": "web"}, "another repository"),
    ],
)
def test_story_file_refusals(
    bridge: Store, tmp_path: Path, ticket: dict[str, Any], text: str
) -> None:
    path = story(
        tmp_path,
        {"ref": "r", "title": "r", "delivers": "review"},
        {"ref": "c", "title": "c"},
        {"ref": "y", "title": "y", **ticket},
    )
    result = run("add", "--from", path, "--dry-run")
    assert result.exit_code != 0
    assert text in result.output


def test_story_file_of_another_repository_is_refused(bridge: Store, tmp_path: Path) -> None:
    path = story(
        tmp_path,
        {"ref": "r", "title": "r", "delivers": "review"},
        {"ref": "x", "title": "x", "delivers": "review", "repeats": "r", "project": "web"},
    )
    result = run("add", "--from", path)
    assert result.exit_code != 0
    assert "another repository" in result.output
    assert bridge.list_tickets() == []


def test_mcp_adds_a_repeat(bridge: Store, tmp_path: Path) -> None:
    old = review(bridge, "old")
    good = story(
        tmp_path,
        {"ref": "n", "title": "n", "delivers": "review", "repeats": old},
        {"ref": "w", "title": "w", "after_pass": [old]},
    )
    answer = mcp_tickets.add(None, Path(good).read_text())
    assert answer["added"] is True, answer
    assert bridge.list_tickets()[-2].repeats == old
    assert "repeats" in answer["would_wait_for"]["w"][0]["text"] or answer["would_wait_for"]
    bad = mcp_tickets.add(
        None, Path(story(tmp_path, {"ref": "n", "title": "n", "repeats": old})).read_text()
    )
    assert bad["added"] is False
    assert "only a review can repeat" in json.dumps(bad["errors"])


@pytest.mark.parametrize("old", ["r1", "ref:old"])
@pytest.mark.parametrize("through", [False, True])
def test_story_file_refuses_a_loop_through_a_repeat(bridge: Store, old: str, through: bool) -> None:
    review(bridge, "old", external_ref="old")
    base = {"project": "api", "body": "x"}
    first = {**base, "ref": "r1", "title": "r1", "delivers": "review"}
    work = {**base, "ref": "x", "title": "x", "after_pass": [old]}
    again = {**base, "ref": "r2", "title": "r2", "delivers": "review", "repeats": old}
    last: dict[str, Any] = {
        **base,
        "ref": "r3",
        "title": "r3",
        "delivers": "review",
        "repeats": "r2",
    }
    last |= {"after": ["x"]} if through else {"after_pass": [old]}
    story = {"schema": "torca.tickets/1", "tickets": [first, work, again, last]}
    result = run("add", "--from", "-", stdin=json.dumps(story))
    assert result.exit_code != 0
    assert "cycle" in click.unstyle(result.output)
    assert len(bridge.list_tickets()) == 1


def test_story_file_refuses_a_loop_through_a_stored_ticket(bridge: Store) -> None:
    r1 = review(bridge, "r1")
    work, _ = bridge.add_ticket(project="api", title="x", created_by="t", after_pass=[r1])
    again: dict[str, Any] = {"project": "api", "body": "x", "ref": "r2", "title": "r2"}
    again |= {"delivers": "review", "repeats": r1, "after": [work.id]}
    story = {"schema": "torca.tickets/1", "tickets": [again]}
    result = run("add", "--from", "-", stdin=json.dumps(story))
    assert result.exit_code == 1, result.output
    assert f"cannot come after ticket {work.id}" in " ".join(click.unstyle(result.output).split())
    assert len(bridge.list_tickets()) == 2
