"""REPORT-INPUT: say what a ticket delivers in a story file, ticket add, --json and ticket edit."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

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
    return CliRunner().invoke(app, ["ticket", *arguments], input=stdin)


def shown(ticket_id: int) -> dict[str, Any]:
    result = run("show", str(ticket_id), "--json")
    assert result.exit_code == 0, result.output
    out: dict[str, Any] = json.loads(result.stdout)
    return out


def test_add_options_show_back(store: Store) -> None:
    assert (
        run("add", "r", "--repo", "api", "--delivers", "review", "--from-ref", "v1").exit_code == 0
    )
    assert run("add", "plain", "--repo", "api").exit_code == 0
    first, second = store.list_tickets()
    assert (first.delivers, first.from_ref) == ("review", "v1")
    assert (second.delivers, second.from_ref) == ("change", None)
    assert shown(first.id)["delivers"] == "review"
    assert shown(first.id)["from_ref"] == "v1"
    assert "from ref" in run("show", str(first.id)).output
    assert "from ref" not in run("show", str(second.id)).output


def test_json_lines(store: Store) -> None:
    lines = [
        {"title": "a", "repo": "api", "delivers": "report", "from_ref": "main"},
        {"title": "b", "repo": "api", "delivers": "report", "push_to": "x"},
        {"title": "c", "repo": "api", "delivers": "review", "touches": ["a.py"]},
        {"title": "d", "repo": "api", "from_ref": "main"},
        {"title": "e", "repo": "api", "delivers": "other"},
    ]
    result = run("add", "--json", "-", stdin="".join(json.dumps(x) + "\n" for x in lines))
    out = [json.loads(x) for x in result.stdout.splitlines() if "queues" not in x]
    assert "error" not in out[0]
    assert "changes nothing" in out[1]["error"]
    assert "changes nothing" in out[2]["error"]
    assert "only a report or review" in out[3]["error"]
    assert "error" in out[4]
    (only,) = store.list_tickets()
    assert (only.delivers, only.from_ref) == ("report", "main")


@pytest.mark.parametrize(
    "arguments",
    [
        ["--delivers", "report", "--push-to", "b"],
        ["--delivers", "review", "--touches", "a.py"],
        ["--from-ref", "main"],
    ],
)
def test_add_refusals(arguments: list[str], store: Store) -> None:
    result = run("add", "t", "--repo", "api", *arguments)
    assert result.exit_code != 0
    assert store.list_tickets() == []


def test_story_file(store: Store, tmp_path: Path) -> None:
    body = "## Why\n\nx\n"

    def story(*tickets: dict[str, Any]) -> str:
        path = tmp_path / "s.json"
        path.write_text(json.dumps({"schema": "torca.tickets/1", "tickets": list(tickets)}))
        return str(path)

    base = {"title": "t", "body": body, "project": "api"}
    ok = story({**base, "ref": "a", "delivers": "report", "from_ref": "v1"}, {**base, "ref": "b"})
    result = run("add", "--from", ok)
    assert result.exit_code == 0, result.output
    first, second = store.list_tickets()
    assert (first.delivers, first.from_ref) == ("report", "v1")
    assert second.delivers == "change"
    for extra in ({"delivers": "report", "push_to": "b"}, {"from_ref": "v1"}):
        bad = story({**base, "ref": "z", **extra})
        assert run("add", "--from", bad, "--dry-run").exit_code != 0


def edit(ticket_id: int, *arguments: str) -> Result:
    return run("edit", str(ticket_id), *arguments)


def test_edit_before_first_run(store: Store) -> None:
    ticket, _ = store.add_ticket(project="api", title="t", created_by="t", body="x")
    assert edit(ticket.id, "--delivers", "report", "--from-ref", "v1").exit_code == 0
    stored = store.get_ticket(ticket.id)
    assert stored is not None
    assert (stored.delivers, stored.from_ref) == ("report", "v1")
    assert edit(ticket.id, "--from-ref", "none").exit_code == 0
    cleared = store.get_ticket(ticket.id)
    assert cleared is not None
    assert cleared.from_ref is None
    assert edit(ticket.id, "--delivers", "change").exit_code == 0


def test_edit_refusals(store: Store) -> None:
    fixed, _ = store.add_ticket(
        project="api", title="t", created_by="t", body="x", push_to="b", touches=["a.py"]
    )
    result = edit(fixed.id, "--delivers", "report")
    assert result.exit_code != 0
    assert "changes nothing" in result.output
    plain, _ = store.add_ticket(project="api", title="u", created_by="t", body="x")
    assert edit(plain.id, "--from-ref", "v1").exit_code != 0
    with store.transaction() as db:
        db.execute("UPDATE tickets SET runs = 1 WHERE id = ?", (plain.id,))
    result = edit(plain.id, "--delivers", "report")
    assert result.exit_code != 0
    assert "before its first run" in result.output
    after = store.get_ticket(plain.id)
    assert after is not None
    assert after.delivers == "change"


def test_edit_keeps_a_report_without_touches(store: Store) -> None:
    report, _ = store.add_ticket(
        project="api", title="r", created_by="t", body="x", delivers="report"
    )
    result = edit(report.id, "--touches", "a.py")
    assert result.exit_code != 0
    assert "changes nothing" in result.output
    plain, _ = store.add_ticket(
        project="api", title="c", created_by="t", body="x", touches=["a.py"]
    )
    assert edit(plain.id, "--delivers", "report", "--touches", "none").exit_code == 0
    stored = store.get_ticket(plain.id)
    assert stored is not None
    assert (stored.delivers, stored.touches) == ("report", ())


def test_after_pass_on_the_command_line(store: Store) -> None:
    assert run("add", "r", "--repo", "api", "--delivers", "review").exit_code == 0
    assert run("add", "c", "--repo", "api").exit_code == 0
    review, change = store.list_tickets()
    assert run("add", "w", "--repo", "api", "--after-pass", str(review.id)).exit_code == 0
    refused = run("add", "x", "--repo", "api", "--after-pass", str(change.id))
    assert refused.exit_code != 0
    assert "not a review" in refused.output
    waiting = store.list_tickets()[-1]
    assert (waiting.after, waiting.after_pass) == ((review.id,), (review.id,))
    assert shown(waiting.id)["after_pass"] == [review.id]
    assert "after pass" in run("show", str(waiting.id)).output
    assert len(store.list_tickets()) == 3


def test_after_pass_in_json_lines_and_edit(store: Store) -> None:
    review, _ = store.add_ticket(
        project="api", title="r", created_by="t", body="x", delivers="review"
    )
    change, _ = store.add_ticket(project="api", title="c", created_by="t", body="x")
    lines = [
        {"title": "ok", "repo": "api", "after_pass": [review.id]},
        {"title": "bad", "repo": "api", "after_pass": [change.id]},
    ]
    result = run("add", "--json", "-", stdin="".join(json.dumps(x) + "\n" for x in lines))
    out = [json.loads(x) for x in result.stdout.splitlines() if "queues" not in x]
    assert "error" not in out[0]
    assert "not a review" in out[1]["error"]
    waiting = store.get_ticket(out[0]["id"])
    assert waiting is not None
    bad = run(
        "edit", "--json", "-", stdin=json.dumps({"id": waiting.id, "after_pass": [change.id]})
    )
    assert "not a review" in bad.output
    assert run("edit", str(waiting.id), "--after", "none").exit_code == 0
    kept = store.get_ticket(waiting.id)
    assert kept is not None
    assert (kept.after, kept.after_pass) == ((review.id,), (review.id,))


def test_after_pass_in_a_story_file(store: Store, tmp_path: Path) -> None:
    base = {"body": "## Why\n\nx\n", "project": "api"}

    def story(*tickets: dict[str, Any]) -> str:
        path = tmp_path / "s.json"
        path.write_text(json.dumps({"schema": "torca.tickets/1", "tickets": list(tickets)}))
        return str(path)

    review = {**base, "title": "r", "ref": "r", "delivers": "review"}
    change = {**base, "title": "c", "ref": "c"}
    ok = story(review, {**base, "title": "w", "ref": "w", "after_pass": ["r"]})
    assert run("add", "--from", ok).exit_code == 0
    first, second = store.list_tickets()
    assert second.after_pass == (first.id,)
    bad = story(change, {**base, "title": "w", "ref": "w", "after_pass": ["c"]})
    result = run("add", "--from", bad, "--dry-run")
    assert result.exit_code != 0
    assert "does not deliver a review" in result.output
    cycle = story(
        {**review, "after_pass": ["w"]}, {**base, "title": "w", "ref": "w", "after_pass": ["r"]}
    )
    assert "cycle" in run("add", "--from", cycle, "--dry-run").output


def test_story_after_pass_of_an_existing_change_is_refused(store: Store, tmp_path: Path) -> None:
    change, _ = store.add_ticket(project="api", title="c", created_by="t", body="x")
    review, _ = store.add_ticket(
        project="api", title="r", created_by="t", body="x", delivers="review"
    )
    base = {"body": "## Why\n\nx\n", "project": "api", "title": "w", "ref": "w"}
    path = tmp_path / "s.json"
    path.write_text(
        json.dumps({"schema": "torca.tickets/1", "tickets": [{**base, "after_pass": [change.id]}]})
    )
    result = run("add", "--from", str(path))
    assert result.exit_code != 0
    assert "not a review" in result.output
    assert len(store.list_tickets()) == 2
    path.write_text(
        json.dumps({"schema": "torca.tickets/1", "tickets": [{**base, "after_pass": [review.id]}]})
    )
    preview = run("add", "--from", str(path), "--dry-run")
    assert preview.exit_code == 0, preview.output
    assert f"waits for ticket {review.id} (ready) to pass" in preview.output


def test_one_edit_clears_after_and_after_pass(store: Store) -> None:
    review, _ = store.add_ticket(
        project="api", title="r", created_by="t", body="x", delivers="review"
    )
    waiting, _ = store.add_ticket(
        project="api", title="w", created_by="t", body="x", after_pass=[review.id]
    )
    line = json.dumps({"id": waiting.id, "after": "none", "after_pass": "none"})
    assert run("edit", "--json", "-", stdin=line).exit_code == 0
    cleared = store.get_ticket(waiting.id)
    assert cleared is not None
    assert (cleared.after, cleared.after_pass) == ((), ())


def test_a_review_that_is_waited_for_stays_a_review(store: Store) -> None:
    review, _ = store.add_ticket(
        project="api", title="r", created_by="t", body="x", delivers="review"
    )
    waiting, _ = store.add_ticket(
        project="api", title="w", created_by="t", body="x", after_pass=[review.id]
    )
    refused = run("edit", str(review.id), "--delivers", "change")
    assert refused.exit_code != 0
    assert f"ticket(s) {waiting.id} wait for it" in refused.output
    kept = store.get_ticket(review.id)
    assert kept is not None
    assert kept.delivers == "review"
