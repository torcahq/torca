"""``torca hosts token add | list | revoke``."""

import json
import logging
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.gateway import tokens
from torca.store import Store


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    return data


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["hosts", "token", *arguments])


def ok(*arguments: str) -> str:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result.stdout


def test_add_prints_once(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    result = run("add", "worker-1")
    assert result.exit_code == 0, result.output
    token = result.stdout.strip()
    assert result.stdout == token + "\n"
    assert token.startswith("torca_h_")
    assert token not in result.stderr
    assert token[:12] in result.stderr  # the prefix, to find it in `list`
    assert token not in caplog.text
    assert tokens.verify(Store.in_data_dir(), token) == "worker-1"

    added = json.loads(ok("add", "worker-2", "--json"))
    assert set(added) == {"host", "prefix", "token", "created_at"}
    assert added["token"].startswith(added["prefix"])
    assert tokens.verify(Store.in_data_dir(), added["token"]) == "worker-2"

    listed = ok("list") + ok("list", "--json")
    assert token not in listed
    assert added["token"] not in listed


def test_list_hides_token() -> None:
    assert ok("list").strip() == "no tokens"
    token = ok("add", "worker-1").strip()
    ok("add", "worker-2")

    text = ok("list")
    assert token not in text
    assert token[12:] not in text
    lines = text.splitlines()
    assert lines[0].split("\t") == ["HOST", "PREFIX", "CREATED", "LAST USED", "REVOKED"]
    assert len(lines) == 3
    assert lines[1].split("\t")[:2] == ["worker-1", token[:12]]
    assert lines[2].split("\t")[0] == "worker-2"

    rows = json.loads(ok("list", "--json"))["tokens"]
    assert [r["host"] for r in rows] == ["worker-1", "worker-2"]
    assert set(rows[0]) == {
        "host",
        "prefix",
        "created_at",
        "created_by",
        "last_used_at",
        "revoked_at",
    }
    assert token[12:] not in json.dumps(rows)


def test_revoke_by_prefix_and_host() -> None:
    first = ok("add", "worker-1").strip()
    second = ok("add", "worker-1").strip()
    other = ok("add", "worker-2").strip()

    assert ok("revoke", first[:12]) == f"revoked {first[:12]} (worker-1)\n"
    revoked = json.loads(ok("revoke", "worker-1", "--json"))["revoked"]
    assert [r["prefix"] for r in revoked] == [second[:12]]
    assert revoked[0]["revoked_at"] is not None

    store = Store.in_data_dir()
    assert tokens.verify(store, first) is None
    assert tokens.verify(store, second) is None
    assert tokens.verify(store, other) == "worker-2"
    rows = json.loads(ok("list", "--json"))["tokens"]
    assert [r["revoked_at"] is None for r in rows] == [False, False, True]

    assert run("revoke", "worker-1").exit_code == 6  # nothing left to revoke
    assert run("revoke", "torca_h_ZZZZ").exit_code == 6
    refused = run("revoke", other)  # a whole token is refused, and not echoed
    assert refused.exit_code == 1
    assert other not in refused.output
    assert run("add", "bad host").exit_code == 1
