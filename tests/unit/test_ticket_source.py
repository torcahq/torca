"""KBO-SOURCE: a ticket's optional ``source``, from every way in to every way out."""

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner, Result

import torca.store as store_module
from torca.cli.main import app
from torca.cloud.allowlist import restrict
from torca.cloud.collect.ticket import ticket_data
from torca.config.load import load_config
from torca.config.resolve import resolve_job
from torca.config.schema import ProjectConfig
from torca.model import TicketSource, ticket_title
from torca.plugins import ItemRef
from torca.store import DB_NAME, Store
from torca.trackers.tickets import TicketsTracker

FULL = {
    "system": "example-tracker",
    "id": "10042",
    "key": "APP-12.1",
    "type": "task",
    "parent": "APP-12",
    "url": "https://tracker.example.org/APP-12.1?a=1,b=2",
    "rev": "7",
}
CONFIG = """
[bridge]
installation = "inst"

[routes.default]

[runners.claude]
type = "claude_agent"

[defaults]
runner = "claude"
route = "default"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    config = tmp_path / "config"
    config.mkdir()
    (config / "torca.toml").write_text(CONFIG)
    monkeypatch.setenv("TORCA_CONFIG_DIR", str(config))
    monkeypatch.setenv("TORCA_CONFIG", str(config / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return config


@pytest.fixture
def store() -> Store:
    return Store.in_data_dir()


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, ["ticket", *arguments], input=stdin)


def ok(*arguments: str, stdin: str | None = None) -> str:
    result = run(*arguments, stdin=stdin)
    assert result.exit_code == 0, result.output
    return result.stdout


def add(title: str, *arguments: str) -> None:
    ok("add", title, "--repo", "api", *arguments)


def test_flags_lines_and_story_files_store_the_same_source(store: Store, tmp_path: Path) -> None:
    add("flag", "--source", ",".join(f"{k}={v}" for k, v in FULL.items()))
    ok("add", "--json", "-", stdin=json.dumps({"title": "line", "repo": "api", "source": FULL}))
    body = "## Why\n\nx\n\n## What to build\n\nx\n\n## Tests\n\nx\n"
    story = {"ref": "s", "title": "story", "body": body, "project": "api", "source": FULL}
    path = tmp_path / "s.json"
    path.write_text(json.dumps({"schema": "torca.tickets/1", "tickets": [story]}))
    ok("add", "--from", str(path))
    tickets = store.list_tickets()
    assert len(tickets) == 3
    assert {t.source for t in tickets} == {TicketSource(**FULL)}


def test_without_a_source_nothing_changes(store: Store) -> None:
    add("plain")
    assert store.list_tickets()[0].source is None
    assert json.loads(ok("show", "1", "--json"))["source"] is None
    assert "source:" not in ok("show", "1")
    add("empty object too")  # an empty source says nothing
    ok("add", "--json", "-", stdin='{"title": "t", "repo": "api", "source": {}}')
    assert all(t.source is None for t in store.list_tickets())


def test_repeated_source_flags_add_up_and_bad_ones_are_refused(store: Store) -> None:
    add("t", "--source", "system=x", "--source", "key=A-1")
    assert store.list_tickets()[0].source == TicketSource(system="x", key="A-1")
    for bad in ("nonsense", "colour=red", "system=a,system=b"):
        assert run("add", "t", "--repo", "api", "--source", bad).exit_code == 2
    assert run("add", "t", "--repo", "api", "--source", "key=").exit_code == 1
    assert len(store.list_tickets()) == 1


@pytest.mark.parametrize(
    "url",
    [
        "javascript:alert(1)",
        "data:text/html,x",
        "file:///etc/passwd",
        "//tracker.example.org/1",
        "https://user:pw@tracker.example.org/1",
        "https://",
        "https://tracker.example.org/a b",
    ],
)
def test_only_plain_web_links(url: str) -> None:
    with pytest.raises(ValidationError):
        TicketSource(url=url)


def test_values_are_one_printable_line() -> None:
    for bad in ("", "  ", "a\nb", "a\x1b[31m", "x" * 201):
        with pytest.raises(ValidationError):
            TicketSource(key=bad)


def test_external_ref_stays_the_only_uniqueness_rule(store: Store) -> None:
    add("one", "--external-ref", "x:1", "--source", "system=x,key=A-1")
    add("same source, other ref", "--external-ref", "x:2", "--source", "system=x,key=A-1")
    add("same ref, other source", "--external-ref", "x:1", "--source", "system=x,key=B-9")
    tickets = {t.external_ref: t for t in store.list_tickets()}
    assert set(tickets) == {"x:1", "x:2"}
    assert tickets["x:1"].source == TicketSource(system="x", key="A-1")


def test_list_filters_and_show(store: Store) -> None:
    add("a", "--source", "system=x,type=task,key=A-1,parent=A")
    add("b", "--source", "system=x,type=bug")
    add("c", "--source", "system=y,type=task")
    add("d")

    def titles(*arguments: str) -> list[str]:
        found = json.loads(ok("list", "--json", *arguments))["tickets"]
        return [t["title"] for t in found]

    assert titles() == ["a", "b", "c", "d"]
    assert titles("--source", "x") == ["a", "b"]
    assert titles("--source-type", "task") == ["a", "c"]
    assert titles("--source", "x", "--source-type", "task") == ["a"]
    assert titles("--source", "nope") == []
    assert json.loads(ok("list", "--json"))["tickets"][0]["source"] == {
        "system": "x", "id": None, "key": "A-1", "type": "task", "parent": "A", "url": None,
        "rev": None,
    }  # fmt: skip
    assert "source: x task A-1, parent A\n" in ok("show", "1")


def test_cloud_record_shares_system_and_type_only(store: Store) -> None:
    ticket, _ = store.add_ticket(
        project="api", title="t", created_by="x", source=TicketSource(**FULL)
    )
    data = ticket_data(ticket, b"k" * 32)

    def sent(*shared: str) -> dict[str, Any]:
        record = restrict(data, shared).model_dump()
        return {k: v for k, v in record.items() if k.startswith("source_") and v is not None}

    assert sent("state") == {"source_system": "example-tracker", "source_type": "task"}
    assert sent("state", "tickets") == {f"source_{k}": v for k, v in FULL.items()}


def test_cloud_record_delivers_and_verdict_need_the_tickets_section(store: Store) -> None:
    review, _ = store.add_ticket(project="api", title="r", created_by="x", delivers="review")
    with store.transaction() as db:
        store.set_verdict(db, review.id, "block")
    change, _ = store.add_ticket(project="api", title="c", created_by="x")

    def sent(ticket_id: int, *shared: str) -> tuple[str | None, str | None]:
        ticket = store.get_ticket(ticket_id)
        assert ticket is not None
        record = restrict(ticket_data(ticket, b"k" * 32), shared)
        return record.delivers, record.verdict

    assert sent(review.id, "state", "tickets") == ("review", "block")
    assert sent(change.id, "state", "tickets") == ("change", None)
    assert sent(review.id, "state") == (None, None)
    assert sent(change.id, "state") == (None, None)


# ---------------------------------------------------------------------- pr_title and branch_slug


def test_title_template() -> None:
    source = TicketSource(key="APP-1")
    assert ticket_title("{source_key}: {title}", "Fix {title}", source) == "APP-1: Fix {title}"
    assert ticket_title("{source_key}: {title}", "Fix", None) == "Fix"
    assert ticket_title("{title}", "Fix", source) == "Fix"
    with pytest.raises(ValidationError, match="unknown placeholder"):
        ProjectConfig(repo="https://example.org/o/r.git", publisher="p", pr_title="{key}")


def test_job_spec_uses_the_templates(folder: Path, store: Store) -> None:
    store.add_ticket(
        project="api", title="Add export", created_by="x", source=TicketSource(key="APP-1")
    )
    store.add_ticket(project="api", title="Plain", created_by="x")

    def spec(ticket_id: int) -> Any:
        item = TicketsTracker(store=store).get(ItemRef(tracker="tickets", id=str(ticket_id)))
        assert item is not None
        return resolve_job(item, "api", load_config(None), 1, "inst")

    assert (spec(1).branch, spec(1).publish.title) == ("torca/1-add-export/r1", None)
    with (folder / "torca.toml").open("a") as file:
        file.write('pr_title = "{source_key}: {title}"\nbranch_slug = "{source_key} {title}"\n')
    assert spec(1).branch == "torca/1-app-1-add-export/r1"
    assert spec(1).publish.title == "APP-1: Add export"
    assert (spec(2).branch, spec(2).publish.title) == ("torca/2-plain/r1", "Plain")


# ----------------------------------------------------------------------------------- the migration


def test_migration_backfills_old_tickets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from torca.store_migrations import m0008_ticket_source

    path = tmp_path / "old" / DB_NAME
    before = store_module.MIGRATIONS.index(m0008_ticket_source.STATEMENTS)
    stamp = "2026-01-01T00:00:00.000000Z"
    refs: list[tuple[str | None, list[str]]] = [
        ("gh:org/app#12", []),
        ("gh:org/app#13", []),  # imported without a link in its history
        ("board:APP-1.2:a3", ["module:x", "story:APP-1", "story:APP-9"]),
        ("board:APP-7:a1", ["module:x"]),
        ("board:APP-1-bundle:APP-1.1+APP-1.2:a3", ["story:APP-1"]),  # not one item
        ("board:sync:app:story/app-1:1", []),
        ("board:APP-1", ["story:APP-1"]),
        ("APP-1:a1", []),
        ("board:APP-1:a1b", []),
        ("Some Board:APP-1:a1", []),
        (":APP-1:a1", []),
        (None, ["story:APP-1"]),
    ]
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        with Store(path).transaction() as db:
            for ref, labels in refs:
                db.execute(
                    "INSERT INTO tickets (project, title, body, labels_json, priority, state,"
                    " created_by, created_at, updated_at, external_ref)"
                    " VALUES ('api', 't', '', ?, 50, 'done', 'x', ?, ?, ?)",
                    (json.dumps(labels), stamp, stamp, ref),
                )
            db.execute(
                "INSERT INTO ticket_events (ticket_id, ts, kind, body, dedup_key, data_json)"
                " VALUES (1, ?, 'comment', '', 'github.import:gh:org/app#12', ?)",
                (stamp, json.dumps({"url": "https://github.com/org/app/issues/12"})),
            )

    store = Store(path)
    found = {t.id: t for t in store.list_tickets()}
    github = {"system": "github", "type": "issue"}
    assert {i: t.source for i, t in found.items() if t.source} == {
        1: TicketSource(
            **github, id="org/app#12", key="#12", url="https://github.com/org/app/issues/12"
        ),
        2: TicketSource(**github, id="org/app#13", key="#13"),
        3: TicketSource(system="board", key="APP-1.2", parent="APP-1"),
        4: TicketSource(system="board", key="APP-7"),
    }
    assert {i: t.group for i, t in found.items() if t.group} == {3: "APP-1"}
    assert {t.release for t in found.values()} == {None}
    assert found[3].labels == ("module:x", "story:APP-1", "story:APP-9")
    assert len({t.updated_at for t in found.values()}) == 1  # nothing looks changed
    backup = path.with_name(f"{DB_NAME}.bak-{before}")
    db = sqlite3.connect(backup)
    try:
        columns = {row[1] for row in db.execute("PRAGMA table_info(tickets)")}
        assert db.execute("SELECT count(*) FROM tickets").fetchone() == (len(refs),)
    finally:
        db.close()
    assert not {c for c in columns if c.startswith("source_")}
