"""``torca queue`` (docs/ticket-queues.md)."""

import json
import os
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca import queue_store
from torca.cli.main import app
from torca.model import ItemState
from torca.store import Store

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[routes.gpu]

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"

[projects.web]
repo = "https://example.org/example-org/web.git"
publisher = "github"
route = "gpu"
"""


@pytest.fixture(autouse=True)
def bridge(config_folder: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (config_folder / "torca.toml").write_text(CONFIG)
    data = tmp_path / "data"
    monkeypatch.setenv("TORCA_DATA_DIR", str(data))
    return data


def run(*arguments: str) -> Result:
    return CliRunner().invoke(app, ["queue", *arguments])


def ok(*arguments: str) -> Result:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result


def as_json(*arguments: str) -> Any:
    return json.loads(ok(*arguments, "--json").stdout)


def test_list_after_first_start() -> None:
    assert as_json("list")["queues"] == []  # no unfinished ticket: no catch-all, no route queue
    view = as_json("list", "--all")
    rows = {q["name"]: q for q in view["queues"]}
    assert set(rows) == {"default", "gpu"}
    assert rows["default"]["default"]
    assert rows["default"]["projects"] == ["api"]
    assert rows["gpu"]["projects"] == ["web"]
    assert rows["gpu"]["share_pct"] == 50.0
    assert "rule" not in view
    assert "note" not in view
    Store(Path(os.environ["TORCA_DATA_DIR"]) / "torca.db").add_ticket(
        project="api", title="t", created_by="me"
    )
    assert [q["name"] for q in as_json("list")["queues"]] == ["default"]  # while a ticket is in it
    text = ok("list", "--all").stdout
    assert text.splitlines()[0].split() == [
        "NAME", "PRIORITY", "SHARE", "LIMIT", "MACHINES", "TAGS", "PROJECTS", "RUNNING", "READY",
        "HELD",
        "BLOCKED", "STUCK",
    ]  # fmt: skip


def test_add_set_and_the_old_name_of_an_earlier_rename(bridge: Path) -> None:
    made = as_json("add", "--priority", "high", "--max-running", "2")
    assert made["changed"]
    assert made["queue"]["max_running"] == 2
    assert made["queue"]["origin"] == "person"  # a standing queue: it never closes by itself
    fast = made["queue"]["name"]
    # An older torca renamed it: the old name keeps working for its 30 days.
    queue_store.rename_queue(Store(bridge / "torca.db"), fast, "quick", actor="test")
    result = ok("set", fast, "--max-running", "none")
    assert f"{fast} is now called quick" in result.stderr
    assert as_json("show", made["queue"]["id"])["queue"]["max_running"] is None
    assert "no change" in ok("set", "quick", "--max-running", "none").stdout
    shown = as_json("show", "quick")
    assert list(shown["aliases"]) == [fast]
    assert [e["what"] for e in shown["events"]] == ["add", "rename", "set"]


def test_rename_is_refused_for_every_queue() -> None:
    made = as_json("add")["queue"]["name"]
    for queue in (made, "gpu", "default"):
        refused = run("rename", queue, "quick")
        assert refused.exit_code == 1
        assert "tags describe a queue" in refused.output
    assert as_json("show", made)["queue"]["name"] == made


def test_add_with_a_name_is_refused() -> None:
    refused = run("add", "fast")
    assert refused.exit_code == 2
    assert "takes no name" in refused.output
    assert {q["name"] for q in as_json("list", "--all")["queues"]} == {"default", "gpu"}


def test_add_without_a_name() -> None:
    name = as_json("add")["queue"]["name"]
    assert len(name.split("-")) == 2


def test_errors_and_exit_codes() -> None:
    assert run("rm", "default").exit_code == 1
    assert run("add", "all").exit_code == 2
    assert run("show", "nope").exit_code == 6
    assert run("assign", "gpu", "--project", "nope").exit_code == 6
    assert run("set", "gpu", "--max-running", "lots").exit_code == 2
    assert run("set", "gpu", "--priority", "urgent").exit_code == 2


def test_rm_restore_and_assign(bridge: Path) -> None:
    store = Store(bridge / "torca.db")
    ready = store.add_ticket(project="api", title="t", created_by="me")[0].id
    running = store.add_ticket(project="api", title="u", created_by="me")[0].id
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ? WHERE id = ?", (ItemState.RUNNING, running))
    cli_queue("fast")
    default_id = next(q["id"] for q in as_json("list")["queues"] if q["default"])
    assigned = as_json("assign", "fast", "--project", "api", "--ticket", str(ready))
    assert assigned["detail"] == {
        "projects": ["api"],
        "tickets": [ready],
        "old_projects": {"api": default_id},
        "old_tickets": {str(ready): default_id},
    }
    assert assigned["queue"]["ready"] == 1
    assert run("assign", "fast", "--ticket", str(running)).exit_code == 1
    refused = run("rm", "fast")  # two tickets are not finished
    assert refused.exit_code == 1
    assert "queue assign" in refused.output
    assert "ticket cancel" in refused.output
    assert "fast" in [q["name"] for q in as_json("list")["queues"]]
    with store.transaction() as db:
        db.execute("UPDATE tickets SET state = ?", (ItemState.DONE,))
    assert as_json("rm", "fast")["queue"]["deleted_at"] is not None
    assert "fast" not in [q["name"] for q in as_json("list", "--all")["queues"]]
    assert as_json("restore", "fast")["detail"] == {"projects": ["api"], "tickets": []}
