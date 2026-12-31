"""QUEUE-TAGS: a queue has tags that say what it is about; they decide nothing."""

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

import torca.store as store_module
from torca import queue_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.store import DB_NAME, Store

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
    queue_store.ensure_route_queues(Store.in_data_dir(), load_config(None))


def run(*arguments: str, stdin: str | None = None) -> Result:
    return CliRunner().invoke(app, list(arguments), input=stdin)


def js(*arguments: str) -> Any:
    result = run("--json", *arguments)
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


def made(*arguments: str) -> dict[str, Any]:
    return js("queue", "add", *arguments)["queue"]


def events(queue: str) -> list[dict[str, Any]]:
    return js("queue", "show", queue)["events"]


def tags_of(queue: str) -> list[str]:
    return js("queue", "show", queue)["queue"]["tags"]


def test_queue_add_with_tags_sorted_without_doubles() -> None:
    q = made("--tag", "q1", "--tag", "checkout", "--tag", "q1")
    assert q["tags"] == ["checkout", "q1"]
    assert events(q["id"])[0]["new"]["tags"] == ["checkout", "q1"]
    assert made()["tags"] == []  # always a list


def test_tag_add_and_rm_write_one_event_each_and_the_same_again_none() -> None:
    q = made()
    first = js("queue", "tag", "add", q["id"], "design", "api")
    assert first["changed"] is True
    assert first["queue"]["tags"] == ["api", "design"]
    assert js("queue", "tag", "add", q["id"], "api")["changed"] is False
    assert js("queue", "tag", "rm", q["id"], "design")["queue"]["tags"] == ["api"]
    assert js("queue", "tag", "rm", q["id"], "design", "never-had")["changed"] is False
    tagged = [e for e in events(q["id"]) if e["what"] == "tag"]
    assert [(e["old"], e["new"]) for e in tagged] == [
        ({"tags": []}, {"tags": ["api", "design"]}),
        ({"tags": ["api", "design"]}, {"tags": ["api"]}),
    ]
    assert all(e["actor"].startswith("cli:") and e["ts"] for e in tagged)


@pytest.mark.parametrize("bad", ["Upper", "two words", "a--b", "-a", "x" * 33, ""])
def test_an_invalid_tag_is_refused(bad: str) -> None:
    q = made()
    assert run("queue", "tag", "add", q["id"], bad).exit_code != 0
    assert run("queue", "add", "--tag", bad).exit_code != 0
    assert tags_of(q["id"]) == []


def test_a_tag_of_32_characters_is_fine_and_the_11th_tag_is_refused() -> None:
    q = made("--tag", "x" * 32)
    assert q["tags"] == ["x" * 32]
    names = [f"t{i}" for i in range(9)]
    assert js("queue", "tag", "add", q["id"], *names)["queue"]["tags"].__len__() == 10
    refused = run("queue", "tag", "add", q["id"], "one-more")
    assert refused.exit_code == 1
    assert "at most 10" in refused.output
    assert len(tags_of(q["id"])) == 10
    assert run("queue", "add", *[a for i in range(11) for a in ("--tag", f"t{i}")]).exit_code == 1


def test_a_closed_queue_can_be_tagged_and_stays_closed() -> None:
    q = made()
    js("queue", "close", q["id"])
    result = js("queue", "tag", "add", q["id"], "later")
    assert result["queue"]["tags"] == ["later"]
    assert result["queue"]["closed_at"] is not None
    assert tags_of(q["id"]) == ["later"]


def test_list_by_tag_one_two_and_closed_only_with_all() -> None:
    a = made("--tag", "checkout", "--tag", "q1")
    b = made("--tag", "checkout")
    made("--tag", "design")

    def ids(*args: str) -> set[str]:
        return {q["id"] for q in js("queue", "list", *args)["queues"]}

    assert ids("--tag", "checkout") == {a["id"], b["id"]}
    assert ids("--tag", "checkout", "--tag", "q1") == {a["id"]}
    assert ids("--tag", "nothing") == set()
    js("queue", "close", a["id"])
    assert ids("--tag", "checkout", "--tag", "q1") == set()
    assert ids("--tag", "checkout", "--tag", "q1", "--all") == {a["id"]}
    assert run("queue", "list", "--tag", "BAD").exit_code != 0


def test_human_output_has_a_column_and_a_line() -> None:
    q = made("--tag", "checkout", "--tag", "q1")
    listing = run("queue", "list").stdout.splitlines()
    assert "TAGS" in listing[0]
    assert any("checkout, q1" in line for line in listing[1:])
    assert "tags:        checkout, q1" in run("queue", "show", q["id"]).stdout


def test_a_hand_over_makes_the_queue_with_tags_and_an_existing_one_keeps_its_own() -> None:
    line = {"title": "t", "repo": "api", "queue": {"name": "new", "tags": ["q1", "checkout"]}}
    result = run("ticket", "add", "--json", "-", stdin=json.dumps(line) + "\n")
    assert result.exit_code == 0, result.output
    name = json.loads(result.stdout.splitlines()[0])["queue"]
    assert tags_of(name) == ["checkout", "q1"]

    again = {"title": "u", "repo": "api", "queue": {"name": name, "tags": ["other"]}}
    result = run("--json", "ticket", "add", "--json", "-", stdin=json.dumps(again) + "\n")
    assert result.exit_code == 0, result.output
    assert tags_of(name) == ["checkout", "q1"]
    same = {"title": "v", "repo": "api", "queue": {"name": name, "tags": ["q1", "checkout"]}}
    store = Store.in_data_dir()
    with store.transaction() as db:
        from datetime import UTC, datetime

        from torca.queue_spec import QueueSpec

        kept = queue_store.hand_over_in(
            db, 1, QueueSpec.model_validate(again["queue"]), now=datetime.now(UTC), actor="cli:t"
        )
        equal = queue_store.hand_over_in(
            db, 1, QueueSpec.model_validate(same["queue"]), now=datetime.now(UTC), actor="cli:t"
        )
    assert (kept.settings_kept, equal.settings_kept) == (True, False)


def test_ticket_add_queue_new_with_tags() -> None:
    result = run("--json", "ticket", "add", "t", "--repo", "api", "--queue", "new", "--tag", "web")
    assert result.exit_code == 0, result.output
    name = json.loads(result.stdout)["queue"]
    assert tags_of(name) == ["web"]
    assert run("ticket", "add", "u", "--repo", "api", "--tag", "web").exit_code != 0


def test_a_refused_hand_over_leaves_no_queue() -> None:
    before = {q["id"] for q in js("queue", "list", "--all")["queues"]}
    for tags in (["Bad"], [f"t{i}" for i in range(11)], ["x" * 33]):
        line = {"title": "t", "repo": "api", "queue": {"name": "new", "tags": tags}}
        result = run("ticket", "add", "--json", "-", stdin=json.dumps(line) + "\n")
        assert result.exit_code != 0, result.output
    assert {q["id"] for q in js("queue", "list", "--all")["queues"]} == before


def test_the_migration_gives_old_rows_no_tags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from torca.store_migrations import m0031_queue_tags

    path = tmp_path / "old" / DB_NAME
    path.parent.mkdir()
    before = store_module.MIGRATIONS.index(m0031_queue_tags.STATEMENTS)
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "MIGRATIONS", store_module.MIGRATIONS[:before])
        Store(path)
    db = sqlite3.connect(path)
    try:
        assert "tags" not in [r[1] for r in db.execute("PRAGMA table_info(queues)")]
        db.execute(
            "INSERT INTO queues (id, name, priority, weight, is_default, created_at, created_by,"
            " changed_at, changed_by) VALUES ('q_old001', 'old-one', 'normal', 1, 0,"
            " '2026-01-01T00:00:00.000000Z', 'cli:x', '2026-01-01T00:00:00.000000Z', 'cli:x')"
        )
        db.commit()
    finally:
        db.close()
    upgraded = Store(path)
    assert [q.tags for q in queue_store.list_queues(upgraded)] == [()]


def test_backup_and_restore_keep_tags(tmp_path: Path) -> None:
    q = made("--tag", "keep-me")
    result = run("backup", "--to", str(tmp_path / "bk"))
    assert result.exit_code == 0, result.output
    folder = Path(result.stdout.strip())
    js("queue", "tag", "rm", q["id"], "keep-me")
    assert tags_of(q["id"]) == []
    restored = run("restore", str(folder), "--yes")
    assert restored.exit_code == 0, restored.output
    assert tags_of(q["id"]) == ["keep-me"]


def test_tags_decide_nothing_the_plan_is_the_same(tmp_path: Path) -> None:
    from tests.unit.core.test_intake_queues import Env
    from tests.unit.test_plan import cand
    from tests.unit.test_plan_queues import run as plan_run
    from torca.core.intake import _with_queues

    env = Env(tmp_path)
    queue_store.add_queue(env.store, "nightly", priority="low", actor="cli:octo")
    queue_store.assign_queue(env.store, "nightly", projects=["web"], actor="cli:octo")
    env.add("web", 2)
    env.add("api", 2)

    def planned() -> Any:
        _, queues = _with_queues(env.deps(), [], [])
        assert queues is not None
        candidates = [cand(f"c{i}", project="web", age_min=i) for i in range(3)]
        return queues.queues, plan_run(candidates, list(queues.queues.values()))

    without = planned()
    for q in queue_store.list_queues(env.store):
        queue_store.tag_queue(env.store, q.id, add=["urgent", "q1"], actor="cli:octo")
    assert planned() == without
