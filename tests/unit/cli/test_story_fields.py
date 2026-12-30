"""STORY-FIELDS: a story file can be added twice safely and can hold a fix ticket."""

import json
import threading
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca import queue_store, storyfile
from torca.cli.main import app
from torca.control import storyimport
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[publishers.github]
type = "github"

[tickets]
required_sections = ["Why"]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""

BODY = "## Why\n\nx\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()


def ticket(ref: str, **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": f"Do {ref}", "project": "api", "body": BODY, **keys}


def document(*tickets: dict[str, Any], **top: Any) -> str:
    return json.dumps({"schema": "torca.tickets/1", "tickets": list(tickets), **top})


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, ["--json", *arguments], input=stdin)


def add(text: str, *flags: str) -> Any:
    result = run("ticket", "add", "--from", "-", *flags, stdin=text)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def test_adding_the_same_file_twice_adds_nothing(store: Store) -> None:
    text = document(
        ticket("a", external_ref="x-a", queue="work"),
        ticket("b", external_ref="x-b", after=["a"]),
        queue="work",
    )
    first = add(text)
    assert [r["created"] for r in first["refs"].values()] == [True, True]
    queues = len(queue_store.list_queues(store))
    count = len(store.list_tickets())
    second = add(text)
    assert second["batch"] is None
    assert {r["created"] for r in second["refs"].values()} == {False}
    assert second["tickets"] == first["tickets"]
    assert {r["state"] for r in second["refs"].values()} == {"held"}
    assert len(store.list_tickets()) == count
    assert len(queue_store.list_queues(store)) == queues
    assert {t.batch for t in store.list_tickets()} == {first["batch"]}


def test_known_and_new_ticket_with_after(store: Store) -> None:
    first = add(document(ticket("a", external_ref="x-a")))
    answer = add(document(ticket("a", external_ref="x-a"), ticket("b", after=["a"])))
    assert answer["refs"]["a"] == {"id": first["tickets"]["a"], "created": False, "state": "held"}
    assert answer["refs"]["b"]["created"] is True
    new = next(t for t in store.list_tickets() if t.id == answer["tickets"]["b"])
    assert list(new.after) == [first["tickets"]["a"]]


def test_after_ref_of_an_existing_ticket(store: Store) -> None:
    first = add(document(ticket("a", external_ref="x-a")))
    answer = add(document(ticket("b", after=["ref:x-a"])))
    new = next(t for t in store.list_tickets() if t.id == answer["tickets"]["b"])
    assert list(new.after) == [first["tickets"]["a"]]
    result = run(
        "ticket", "add", "--from", "-", "--dry-run", stdin=document(ticket("c", after=["ref:nope"]))
    )
    assert result.exit_code == 2
    assert "nope" in result.output or "nope" in (result.stderr or "")


def test_problems_of_external_ref(store: Store) -> None:
    first = add(document(ticket("a", external_ref="x-a")))
    with pytest.raises(storyfile.StoryFileError) as twice:
        storyimport.read(
            None, "x", text=document(ticket("a", external_ref="s"), ticket("b", external_ref="s"))
        )
    assert [p.field for p in twice.value.problems] == ["external_ref"]
    with pytest.raises(storyfile.StoryFileError) as other:
        storyimport.read(None, "x", text=document(ticket("a", project="web", external_ref="x-a")))
    message = other.value.problems[0].message
    assert f"ticket {first['tickets']['a']}" in message
    assert "another repository" in message


def test_two_calls_at_once_make_one_ticket(store: Store) -> None:
    text = document(ticket("a", external_ref="x-a", queue="work"))
    plans = [storyimport.read(None, "x", text=text) for _ in range(2)]
    views: list[storyimport.ImportView] = []
    gate = threading.Barrier(2)

    def go(plan: storyimport.ImportPlan) -> None:
        gate.wait()
        views.append(storyimport.create(plan, approve=False))

    threads = [threading.Thread(target=go, args=(p,)) for p in plans]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(store.list_tickets()) == 1
    assert sorted(v.refs["a"].created for v in views) == [False, True]
    assert len({v.tickets["a"] for v in views}) == 1
    assert sorted(v.batch is None for v in views) == [False, True]
    assert len(queue_store.list_queues(store)) == 1


def test_push_to_ticket_is_the_same_job_as_ticket_add(store: Store) -> None:
    flags = ["--repo", "api", "--push-to", "feature", "--start-ref", "feature", "--timeout", "90"]
    assert run("ticket", "add", "By hand", *flags, "--max-turns", "5", "--held").exit_code == 0
    answer = add(
        document(
            ticket(
                "f",
                title="By file",
                push_to="feature",
                start_ref="feature",
                timeout_s=90,
                max_turns=5,
            )
        )
    )
    by_hand, by_file = sorted(store.list_tickets(), key=lambda t: t.id)
    assert by_file.id == answer["tickets"]["f"]
    for name in ("push_to", "start_ref", "overrides", "project", "state", "touches"):
        assert getattr(by_hand, name) == getattr(by_file, name), name
    assert by_file.push_to == "feature"
    assert by_file.state is ItemState.HELD


def test_old_file_without_new_fields(store: Store) -> None:
    answer = add(document(ticket("a"), ticket("b", after=["a"], touches=["src/"])))
    assert set(answer["refs"]) == {"a", "b"}
    one, two = sorted(store.list_tickets(), key=lambda t: t.id)
    assert (one.external_ref, one.push_to, one.start_ref) == (None, None, None)
    assert list(two.after) == [one.id]
    assert one.overrides.timeout_s is None
    # No external_ref: adding it again makes tickets again, as before.
    add(document(ticket("a")))
    assert len(store.list_tickets()) == 3


def test_push_to_with_touches_warns() -> None:
    result = run(
        "ticket",
        "add",
        "--from",
        "-",
        "--dry-run",
        stdin=document(ticket("f", push_to="feature", touches=["src/"])),
    )
    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    assert [w["field"] for w in data["warnings"]] == ["push_to"]


def test_checks_of_the_new_fields() -> None:
    for keys in ({"push_to": "-x"}, {"timeout_s": 0}, {"external_ref": ""}, {"publisher": " "}):
        with pytest.raises(storyfile.StoryFileError):
            storyimport.read(None, "x", text=document(ticket("a", **keys)))


TWO_PUBLISHERS = CONFIG.replace('[publishers.github]\ntype = "github"\n', "").replace(
    'publisher = "github"', 'publisher = "one"'
) + ('\n[publishers.one]\ntype = "github"\n\n[publishers.two]\ntype = "github"\n')
NEW = "https://github.com/example-org/lib"


def test_publisher_of_a_new_repository_is_used(config_folder: Path, store: Store) -> None:
    (config_folder / "torca.toml").write_text(TWO_PUBLISHERS)
    without = document(ticket("a", project=None, repo=NEW))
    with pytest.raises(storyfile.StoryFileError) as refused:
        storyimport.read(None, "x", text=without)
    assert "publisher" in str(refused.value)
    assert "--publisher" not in str(refused.value)
    text = document(ticket("a", project=None, repo=NEW, publisher="two"))
    plan = storyimport.read(None, "x", text=text)
    assert plan.config.projects[plan.tickets[0].project].publisher == "two"
    add(text)
    with store.read() as db:
        row = db.execute("SELECT publisher FROM repos WHERE address LIKE '%/lib%'").fetchone()
    assert row["publisher"] == "two"


def test_tickets_of_one_new_repository_must_agree_on_publisher(config_folder: Path) -> None:
    (config_folder / "torca.toml").write_text(TWO_PUBLISHERS)
    text = document(
        ticket("a", project=None, repo=NEW, publisher="one"),
        ticket("b", project=None, repo=NEW + ".git", publisher="two"),
    )
    with pytest.raises(storyfile.StoryFileError) as refused:
        storyimport.read(None, "x", text=text)
    problems = refused.value.problems
    assert [(p.ref, p.field) for p in problems] == [("b", "publisher")]
