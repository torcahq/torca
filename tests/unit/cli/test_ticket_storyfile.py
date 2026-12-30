import json
import re
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca.cli import ticket as cli
from torca.cli.main import app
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

[defaults]
model = "example-model"
timeout_s = 600
"""

BODY = "## Why\n\nx\n\n## What to build\n\ny\n\n## Tests\n\nz\n"


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (config_folder / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()


def ticket(ref: str, **keys: Any) -> dict[str, Any]:
    return {"ref": ref, "title": f"Do {ref}", "project": "api", "body": BODY, **keys}


def document(*tickets: dict[str, Any]) -> str:
    return json.dumps({"schema": "torca.tickets/1", "tickets": list(tickets)})


@pytest.fixture
def story(tmp_path: Path) -> Any:
    def write(*tickets: dict[str, Any]) -> str:
        path = tmp_path / "stories.json"
        path.write_text(document(*tickets))
        return str(path)

    return write


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, ["--json", "ticket", *arguments], input=stdin)


def ok(*arguments: str, stdin: str | None = None) -> Any:
    result = run(*arguments, stdin=stdin)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def states(store: Store) -> dict[int, ItemState]:
    return {t.id: t.state for t in store.list_tickets()}


def test_storyfile_all_or_nothing(store: Store, story: Any) -> None:
    path = story(
        ticket("good"),
        ticket("bad", project="nope", tier="huge", after=["missing", 99]),
        ticket("worse", body="no sections"),
    )
    result = run("add", "--from", path)
    assert result.exit_code == 2
    for wanted in (
        'unknown project "nope"',
        "is no longer part of torca: name a `model` of the ticket or its project",
        'the ref "missing"',
        "no ticket 99",
        'missing section "## Why"',
    ):
        assert wanted in result.stderr
    assert store.list_tickets() == []


def test_failed_insert_adds_nothing(
    store: Store, story: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Store.add_ticket

    def fail_second(self: Store, **kwargs: Any) -> Any:
        if kwargs["title"] == "Do b":
            raise OSError("disk full")
        return original(self, **kwargs)

    monkeypatch.setattr(Store, "add_ticket", fail_second)
    assert run("add", "--from", story(ticket("a"), ticket("b"))).exit_code == 1
    assert store.list_tickets() == []


def test_after_refs_resolved(store: Store, story: Any) -> None:
    ok("add", "--from", story(ticket("first")))
    view = ok(
        "add",
        "--from",
        story(
            ticket("c", after=["b", 1], labels=["x"], priority=70),
            ticket("b", after=["a"]),
            ticket("a", project=None, repo="example-org/api"),
        ),
    )
    ids = view["tickets"]
    assert list(ids) == ["c", "b", "a"]
    found = {ref: store.get_ticket(number) for ref, number in ids.items()}
    a, b, c = found["a"], found["b"], found["c"]
    assert a is not None
    assert b is not None
    assert c is not None
    assert (b.after, c.after) == ((a.id,), (b.id, 1))
    assert (c.labels, c.priority) == (("x",), 70)
    assert a.project == "api"
    assert re.fullmatch(r"b-\d{8}T\d{6}Z-[0-9a-f]{4}", view["batch"])
    assert {a.batch, b.batch, c.batch} == {view["batch"]}
    assert re.fullmatch(r".+@.+ \(story file stories\.json\)", a.created_by)


def test_imported_tickets_held_until_approve(store: Store, story: Any) -> None:
    ok("add", "--from", story(ticket("a"), ticket("b")))
    assert set(states(store).values()) == {ItemState.HELD}
    ok("approve", "1", "--yes")
    assert states(store) == {1: ItemState.READY, 2: ItemState.HELD}


def test_approve_flag_skips_hold_with_yes(
    store: Store, story: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = story(ticket("a"))
    assert run("add", "--from", path, "--approve").exit_code == 2  # not a terminal
    monkeypatch.setattr(cli, "_is_tty", lambda: True)
    assert run("add", "--from", path, "--approve", stdin="n\n").exit_code == 1
    assert store.list_tickets() == []
    ok("add", "--from", path, "--approve", "--yes")
    assert states(store) == {1: ItemState.READY}


def test_dry_run_prints_resolved_and_writes_nothing(store: Store, story: Any) -> None:
    path = story(ticket("a"), ticket("b", after=["a"]))
    view = ok("add", "--from", path, "--dry-run")
    first, second = view["tickets"]
    resolved = first["resolved"]
    assert first["project"] == "api"
    assert "tier" not in resolved
    assert "size" not in resolved
    assert (resolved["runner"], resolved["model"]) == ("claude", "example-model")
    assert resolved["limits"]["timeout_s"] == 600
    assert second["after"] == ["a"]
    text = CliRunner().invoke(app, ["ticket", "add", "--from", path, "--dry-run"])
    assert text.exit_code == 0, text.output
    assert "model: example-model" in text.stdout
    assert "waits on: a" in text.stdout
    assert store.list_tickets() == []


def test_approve_batch(store: Store, story: Any) -> None:
    batch = ok("add", "--from", story(ticket("a"), ticket("b")))["batch"]
    ok("add", "--from", story(ticket("other")))
    assert run("approve", "--batch", batch).exit_code == 2  # not a terminal
    assert ok("approve", "--batch", batch, "--yes")["approved"] == [1, 2]
    assert states(store) == {1: ItemState.READY, 2: ItemState.READY, 3: ItemState.HELD}
    assert ok("approve", "--batch", batch, "--yes")["approved"] == []
    assert run("approve", "--batch", "b-none", "--yes").exit_code == 6
    assert run("approve", "3", "--batch", batch, "--yes").exit_code == 2
    assert run("approve", "--yes").exit_code == 2


def test_from_stdin(store: Store) -> None:
    view = ok("add", "--from", "-", stdin=document(ticket("a")))
    assert view["tickets"] == {"a": 1}
    found = store.get_ticket(1)
    assert found is not None
    assert found.created_by.endswith("(story file stdin)")


@pytest.mark.parametrize(
    "arguments",
    [
        ["title", "--from", "-"],
        ["--from", "-", "--repo", "api"],
        ["--from", "-", "--yes"],
        ["title", "--repo", "api", "--dry-run"],
    ],
)
def test_from_refuses_other_options(arguments: list[str]) -> None:
    assert run("add", *arguments).exit_code == 2


def test_touches_storyfile_import(store: Store, story: Any) -> None:
    ok("add", "--from", story(ticket("a", touches=["./src/app/"]), ticket("b")))

    assert sorted(t.touches for t in store.list_tickets()) == [(), ("src/app/",)]


def test_storyfile_model_reaches_the_ticket(store: Store, story: Any) -> None:
    ok("add", "--from", story(ticket("a", model="opus"), ticket("b")))
    models = {t.title: t.overrides.model for t in store.list_tickets()}
    assert models == {"Do a": "opus", "Do b": None}
