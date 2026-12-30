"""``torca mcp token add | list | revoke`` (MCP-TOKENS)."""

import json
import logging
import sqlite3
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.gateway import tokens
from torca.store import Store

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[repos.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[repos.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
"""


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (config_folder / "torca.toml").write_text(CONFIG)
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    return data


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["mcp", "token", *arguments])


def ok(*arguments: str) -> str:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result.stdout


def test_add_use_revoke_and_the_token_is_nowhere_else(
    caplog: pytest.LogCaptureFixture, bridge: Path
) -> None:
    caplog.set_level(logging.DEBUG)
    result = run("add", "planner")
    assert result.exit_code == 0, result.output
    token = result.stdout.strip()
    assert result.stdout == token + "\n"
    assert token.startswith("torca_a_")
    assert len(token) == len("torca_a_") + 43
    assert token not in result.stderr
    assert token[:12] in result.stderr
    assert token not in caplog.text

    store = Store.in_data_dir()
    identity = tokens.verify_agent(store, token)
    assert identity is not None
    assert (identity.name, identity.repos) == ("planner", ("api", "web"))  # every known one

    listed = ok("list") + ok("list", "--json")
    assert token not in listed
    assert token[:12] in listed

    ok("revoke", "planner")
    assert tokens.verify_agent(store, token) is None

    # The plain token is in no row of the store, in no event and in no log line.
    raw = sqlite3.connect(store.path)
    try:
        dump = "\n".join(raw.iterdump())
    finally:
        raw.close()
    assert token not in dump
    assert token[8:] not in dump
    assert token not in caplog.text


def test_add_json_and_repo_option() -> None:
    added = json.loads(ok("add", "planner", "--repo", "web", "--repo", "web", "--json"))
    assert set(added) == {"name", "prefix", "token", "repos", "created_at"}
    assert added["repos"] == ["web"]
    assert added["token"].startswith(added["prefix"])
    identity = tokens.verify_agent(Store.in_data_dir(), added["token"])
    assert identity is not None
    assert identity.repos == ("web",)
    assert not identity.may_add_to("api")


def test_unknown_repository_is_refused_and_nothing_is_made() -> None:
    result = run("add", "planner", "--repo", "nope")
    assert result.exit_code == 1
    assert "unknown repository 'nope'" in result.stderr
    assert "known: api, web" in result.stderr
    assert result.stdout == ""
    assert Store.in_data_dir().list_agent_tokens() == []


def test_list_columns_and_json() -> None:
    first = json.loads(ok("add", "planner", "--json"))
    ok("add", "reviewer", "--repo", "api")
    ok("revoke", first["prefix"])
    text = ok("list")
    assert text.splitlines()[0] == "NAME\tPREFIX\tCREATED\tCREATED BY\tLAST USED\tREVOKED"
    rows = json.loads(ok("list", "--json"))["tokens"]
    assert [r["name"] for r in rows] == ["planner", "reviewer"]
    assert set(rows[0]) == {
        "name",
        "prefix",
        "repos",
        "created_at",
        "created_by",
        "last_used_at",
        "revoked_at",
    }
    assert rows[0]["revoked_at"] is not None
    assert rows[1]["revoked_at"] is None
    assert rows[1]["created_by"].startswith("cli:")


def test_revoke_refusals_say_what_to_do() -> None:
    assert "torca mcp token list" in run("revoke", "nobody").stderr
    assert run("revoke", "nobody").exit_code != 0
    token = ok("add", "planner").strip()
    whole = run("revoke", token)
    assert whole.exit_code == 1
    assert token not in whole.stderr + whole.stdout
    assert "prefix" in whole.stderr
    # a host token prefix is not an agent token
    assert run("revoke", "torca_h_AAAA").exit_code != 0


def test_a_name_in_use_is_refused_and_a_bad_name_too() -> None:
    ok("add", "planner")
    again = run("add", "planner")
    assert again.exit_code == 1
    assert "still valid" in again.stderr
    assert "torca mcp token revoke planner" in again.stderr
    assert "choose another name" in again.stderr
    bad = run("add", "bad name!")
    assert bad.exit_code == 1
    assert "not a valid token name" in bad.stderr
    ok("revoke", "planner")
    ok("add", "planner")


def test_host_and_agent_commands_do_not_mix() -> None:
    agent = ok("add", "planner").strip()
    host = CliRunner().invoke(app, ["hosts", "token", "add", "worker-1"]).stdout.strip()
    store = Store.in_data_dir()
    assert tokens.verify(store, agent) is None
    assert tokens.verify_agent(store, host) is None
    hosts_listing = CliRunner().invoke(app, ["hosts", "token", "list"]).stdout
    assert "planner" not in hosts_listing
    assert "worker-1" not in ok("list")
    # `hosts token revoke` takes a host name; an agent prefix is not one.
    refused = CliRunner().invoke(app, ["hosts", "token", "revoke", agent[:12]])
    assert refused.exit_code != 0
    assert tokens.verify_agent(store, agent) is not None


def test_backup_and_restore_keep_the_table(tmp_path: Path, bridge: Path) -> None:
    from torca.backup import create_backup

    token = ok("add", "planner").strip()
    folder, _ = create_backup(bridge, tmp_path / "config", target=tmp_path / "backups")
    copy = Store(folder / "store.sqlite3")
    identity = tokens.verify_agent(copy, token)
    assert identity is not None
    assert identity.name == "planner"


@pytest.mark.parametrize("command", [["add", "planner"], ["list"], ["revoke", "planner"]])
def test_a_store_that_cannot_be_opened_is_an_error_line_not_a_traceback(command: list[str]) -> None:
    ok("add", "other")
    db = Store.in_data_dir().path
    with sqlite3.connect(db) as connection:
        connection.execute("UPDATE schema_version SET version = 999")
    result = run(*command)
    assert result.exit_code == 1
    assert result.stderr.startswith("error: ")
    assert "Upgrade torca" in result.stderr
    assert result.exception is None or isinstance(result.exception, SystemExit)


@pytest.mark.parametrize("name", ["torca_h_" + "A" * 43, "torca_a_" + "A" * 43, "torca_x_secret"])
def test_a_token_or_torca_secret_is_not_a_name(name: str) -> None:
    for command in (["add", name], ["revoke", name]):
        result = run(*command)
        assert result.exit_code == 1
        assert "not a valid token name" in result.stderr or "prefix" in result.stderr
    assert "A" * 43 not in run("list", "--json").stdout
    assert json.loads(run("list", "--json").stdout)["tokens"] == []
