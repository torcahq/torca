"""Repositories live in the store; a ticket is enough to use one (LEAN-REPOS-DB)."""
# ruff: noqa: S603, S607

import json
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from torca import repo_store
from torca.cli.main import app
from torca.config.load import load_config
from torca.config.resolve import resolve_job
from torca.store import Store
from torca.trackers.tickets import TicketsTracker, tracker_name

BARE = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[tickets]
required_sections = []
"""

FILE = (
    BARE
    + """
[repos.api]
repo = "https://github.com/example-org/api.git"
publisher = "github"
base_branch = "develop"
open_pr = false
after_job = ["echo done"]
[repos.api.verify]
commands = ["pytest"]
"""
)


@pytest.fixture
def home(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.chdir(tmp_path)
    return config_folder / "torca.toml"


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, list(arguments))


def ok(*arguments: str) -> Result:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result


def store_of(tmp_path: Path) -> Store:
    return Store(tmp_path / "data" / "torca.db")


def repos(tmp_path: Path) -> dict[str, Any]:
    with store_of(tmp_path).read() as db:
        return {e.name: e for e in repo_store.rows(db)}


def test_a_ticket_with_an_address_registers_the_repository(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "Fix it", "--repo", "https://GitHub.com/example-org/api.git/")
    ok("ticket", "add", "Again", "--repo", "git@github.com:example-org/api")
    ok("ticket", "add", "Short", "--repo", "example-org/api")
    found = repos(tmp_path)
    assert list(found) == ["api"]
    assert found["api"].address == "https://github.com/example-org/api"
    assert found["api"].how == "ticket"
    assert found["api"].publisher == "github"
    store = store_of(tmp_path)
    assert {t.project for t in store.list_tickets()} == {"api"}
    config = load_config()
    assert config.projects["api"].repo == "https://github.com/example-org/api"
    tracker = TicketsTracker(tracker_name(config), store=store, torca_config=config)
    item = tracker.list_ready(10)[0]
    spec = resolve_job(item, "api", config, 1, "inst")
    assert spec.repo.url == "https://github.com/example-org/api"
    assert spec.repo.base_branch


def test_same_name_gets_the_owner(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "A", "--repo", "https://github.com/one/api")
    ok("ticket", "add", "B", "--repo", "https://github.com/two/api")
    assert sorted(repos(tmp_path)) == ["api", "two-api"]


@pytest.mark.parametrize(
    "address",
    [
        "file:///srv/git/api",
        "ext::sh -c id",
        "/srv/git/api",
        "-oProxyCommand=x",
        "https://user:hunter2@github.com/o/n",
        "https://token@github.com/o/n",
        "https://other.example.org/o/n",
        "ssh://git:pw@github.com/o/n",
        "../x/y",
    ],
)
def test_refused_addresses(home: Path, tmp_path: Path, address: str) -> None:
    home.write_text(BARE)
    result = run("ticket", "add", "x", "--repo", address)
    assert result.exit_code != 0
    assert "hunter2" not in result.output
    assert not repos(tmp_path)


def test_import_once_store_wins(
    home: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    home.write_text(FILE)
    ok("repo", "list")
    first = repos(tmp_path)["api"]
    assert first.how == "file"
    assert first.settings["after_job"] == ["echo done"]
    assert first.settings["verify"] == {"commands": ["pytest"]}
    assert first.base_branch == "develop"
    ok("repo", "set", "api", "--base", "trunk")
    ok("repo", "list")
    config = load_config()
    assert config.projects["api"].base_branch == "trunk"
    assert config.projects["api"].after_job == ["echo done"]
    store = store_of(tmp_path)
    repo_store.ensure_imported(store, config)
    assert "the store has another value of base_branch" in "\n".join(
        repo_store.file_warnings(config)
    )
    with store.read() as db:
        events = db.execute("SELECT COUNT(*) FROM repo_events").fetchone()[0]
    ok("repo", "set", "api", "--base", "trunk")  # the same value: nothing is written
    with store.read() as db:
        assert db.execute("SELECT COUNT(*) FROM repo_events").fetchone()[0] == events


def test_origin_of_the_checkout(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    folder = tmp_path / "work"
    folder.mkdir()
    out = run_in(folder, "ticket", "add", "x")
    assert out.exit_code != 0
    assert "no repository given" in out.output  # one colour: `--repo` is split by codes in CI
    subprocess.run(["git", "init", "-q", str(folder)], check=True)
    subprocess.run(
        ["git", "-C", str(folder), "remote", "add", "origin",
         "https://me:secret@github.com/example-org/web.git"],
        check=True,
    )  # fmt: skip
    out = run_in(folder, "ticket", "add", "x")
    assert out.exit_code == 0, out.output
    assert "secret" not in out.output
    assert repos(tmp_path)["web"].address == "https://github.com/example-org/web"
    with store_of(tmp_path).read() as db:
        assert "secret" not in json.dumps(
            [tuple(r) for r in db.execute("SELECT * FROM repo_events")]
        )


def run_in(folder: Path, *arguments: str) -> Result:
    import os

    old = Path.cwd()
    os.chdir(folder)
    try:
        return run(*arguments)
    finally:
        os.chdir(old)


def test_remove_refused_with_open_tickets(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "x", "--repo", "https://github.com/o/n")
    result = run("repo", "remove", "n")
    assert result.exit_code != 0
    assert "open ticket" in result.output
    with sqlite3.connect(tmp_path / "data" / "torca.db") as db:
        db.execute("UPDATE tickets SET state = 'cancelled'")
    ok("repo", "remove", "n")
    assert not repos(tmp_path)


def test_ambiguous_publisher_names_the_option(home: Path) -> None:
    home.write_text(BARE + '\n[publishers.second]\ntype = "github"\n')
    result = run("ticket", "add", "x", "--repo", "https://github.com/o/n")
    assert result.exit_code != 0
    assert "--publisher" in result.output


def test_ticket_cannot_set_commands(home: Path) -> None:
    home.write_text(FILE)
    lines = json.dumps({"title": "t", "repo": "https://github.com/o/n", "verify": "x"})
    result = CliRunner().invoke(app, ["ticket", "add", "--json", "-"], input=lines)
    assert "unknown" in result.output.lower() or "extra" in result.output.lower()


def test_the_mcp_server_cannot_register_a_repository(home: Path, tmp_path: Path) -> None:
    from torca.mcp import server

    home.write_text(BARE)
    story = (
        "schema: torca.tickets/1\ntickets:\n  - ref: a\n    title: T\n    body: b\n"
        "    repo: https://github.com/acme/new\n"
    )
    result = server.validate(None, story)
    assert result["valid"] is False
    assert [e["field"] for e in result["errors"]] == ["repo"]
    assert not repos(tmp_path)


def test_a_story_file_registers_its_repository_and_takes_the_default(
    home: Path, tmp_path: Path
) -> None:
    home.write_text(BARE)
    story = tmp_path / "story.yaml"
    story.write_text(
        "schema: torca.tickets/1\ntickets:\n  - ref: a\n    title: T\n    body: b\n"
        "    repo: https://github.com/acme/new\n"
        "  - ref: b\n    title: U\n    body: b\n"
    )
    dry = run(
        "ticket",
        "add",
        "--from",
        str(story),
        "--repo",
        "https://github.com/acme/other",
        "--dry-run",
    )
    assert dry.exit_code == 0, dry.output
    assert not repos(tmp_path)  # a dry run writes nothing
    ok("ticket", "add", "--from", str(story), "--repo", "https://github.com/acme/other")
    assert sorted(repos(tmp_path)) == ["new", "other"]


def test_repo_commands_with_json_and_a_queue_and_group_that_do_not_exist(
    home: Path, tmp_path: Path
) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "x", "--repo", "acme/api", "--queue", "fresh", "--group", "story-9")
    shown = json.loads(ok("--json", "repo", "show", "api").stdout)
    assert shown["repo"]["how"] == "ticket"
    assert shown["repo"]["address"] == "https://github.com/acme/api"
    added = json.loads(
        ok("--json", "repo", "add", "https://github.com/acme/web", "--base", "dev").stdout
    )
    assert added["created"] is True
    again = json.loads(ok("--json", "repo", "add", "https://GITHUB.com/acme/web.git").stdout)
    assert again["created"] is False
    changed = json.loads(
        ok("--json", "repo", "set", "web", "--set", 'verify={commands = ["pytest"]}').stdout
    )
    assert changed["changed"]["verify"]["new"] == {"commands": ["pytest"]}
    same = json.loads(ok("--json", "repo", "set", "web", "--base", "dev").stdout)
    assert same["changed"] == {}
    listed = json.loads(ok("--json", "repo", "list").stdout)
    assert [r["name"] for r in listed["repos"]] == ["api", "web"]


def _story(folder: Path, *repos: str) -> Path:
    file = folder / "story.yaml"
    file.write_text(
        "schema: torca.tickets/1\ntickets:\n"
        + "".join(
            f"  - ref: t{n}\n    title: T{n}\n    body: b\n    repo: {repo}\n"
            for n, repo in enumerate(repos)
        )
    )
    return file


def test_a_story_file_with_two_new_repositories_of_one_name(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    file = _story(
        tmp_path,
        "https://github.com/a/tool",
        "https://github.com/b/tool",
        "git@github.com:B/Tool.git",  # the second one again, spelled another way
    )
    ok("ticket", "add", "--from", str(file))
    found = repos(tmp_path)
    assert {n: r.address for n, r in found.items()} == {
        "tool": "https://github.com/a/tool",
        "b-tool": "https://github.com/b/tool",
    }
    with store_of(tmp_path).read() as db:
        used = [r["project"] for r in db.execute("SELECT project FROM tickets ORDER BY id")]
    assert used == ["tool", "b-tool", "b-tool"]


def test_a_story_file_tells_hosts_apart_and_says_why(home: Path, tmp_path: Path) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "x", "--repo", "https://github.com/acme/api")
    result = run(
        "ticket", "add", "--from", str(_story(tmp_path, "https://gitlab.example.org/acme/api"))
    )
    assert result.exit_code != 0
    assert "gitlab.example.org" in result.output
    home.write_text(BARE + '\n[publishers.second]\ntype = "github"\n')
    result = run("ticket", "add", "--from", str(_story(tmp_path, "https://github.com/acme/new")))
    assert result.exit_code != 0
    assert "`publisher`" in result.output


def test_the_address_and_the_publisher_cannot_be_unset(home: Path) -> None:
    home.write_text(BARE)
    ok("ticket", "add", "x", "--repo", "https://github.com/acme/api")
    for key in ("repo", "publisher"):
        result = run("repo", "set", "api", "--unset", key)
        assert result.exit_code != 0
        assert "cannot be unset" in result.output
        assert result.exception is None or isinstance(result.exception, SystemExit)


def test_twenty_profiles_with_copies_of_one_address_are_all_kept(
    home: Path, tmp_path: Path
) -> None:
    """Tickets, queues and pauses point at the names, so no copy may be folded by the import."""
    names = [*(f"web-m{n}" for n in range(1, 15)), "web", "api", "docs", "infra", "app", "site"]
    text = BARE
    for name in names:
        address = "web" if name.startswith("web") else name
        text += (
            f'\n[repos.{name}]\nrepo = "https://github.com/acme/{address}.git"\n'
            'publisher = "github"\n'
        )
    home.write_text(text)
    ok("ticket", "add", "x", "--repo", "web-m7")
    found = repos(tmp_path)
    assert sorted(found) == sorted(names)
    assert found["web-m7"].address == "https://github.com/acme/web.git"
    ok("ticket", "add", "y", "--repo", "https://github.com/acme/web")
    assert sorted(repos(tmp_path)) == sorted(names)
    with store_of(tmp_path).read() as db:
        used = [r["project"] for r in db.execute("SELECT project FROM tickets ORDER BY id")]
    assert used == ["web-m7", "web"]


def test_a_server_of_your_own_on_plain_http_keeps_its_scheme_and_port(
    home: Path, tmp_path: Path
) -> None:
    own = 'type = "github"\napi_url = "http://git.example.org:3000/api/v3"\n'
    home.write_text(f"{BARE}\n[publishers.own]\n{own}")
    ok("ticket", "add", "x", "--repo", "acme/one", "--publisher", "own")
    ok("ticket", "add", "x", "--repo", "http://git.example.org:3000/acme/two")
    assert {r.address for r in repos(tmp_path).values()} == {
        "http://git.example.org:3000/acme/one",
        "http://git.example.org:3000/acme/two",
    }
