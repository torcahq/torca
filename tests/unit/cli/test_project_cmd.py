"""``torca project`` (docs/ticket-queues.md, QUEUES-PROJECT-SET)."""

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner, Result

from tests.support.queues import cli_queue
from torca.cli.main import app

CONFIG = """
[bridge]
installation = "inst"

[publishers.github]
type = "github"

[projects.api]
repo = "https://example.org/example-org/api.git"
publisher = "github"
max_running = 3

[projects.web]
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
    return CliRunner().invoke(app, ["project", *arguments])


def ok(*arguments: str) -> Result:
    result = run(*arguments)
    assert result.exit_code == 0, result.output
    return result


def shown(name: str = "api") -> dict[str, object]:
    project: dict[str, object] = json.loads(ok("show", name, "--json").output)["project"]
    return project


def test_list_shows_the_file_values() -> None:
    rows = json.loads(ok("list", "--json").output)["projects"]
    assert [(p["name"], p["weight"], p["max_running"]) for p in rows] == [
        ("api", 1, 3),
        ("web", 1, None),
    ]
    assert "api" in ok("list").output


@pytest.mark.parametrize(
    "args",
    [
        ["--weight", "4"],
        ["--max-running", "none"],
        ["--max-running", "2"],
        ["--reset", "weight"],
        ["--reset", "max-running"],
        ["--queue", "default", "--weight", "4"],
    ],
)
def test_weight_and_limit_are_refused_with_the_pointer_to_the_queue_command(
    args: list[str],
) -> None:
    result = run("set", "api", *args)
    assert result.exit_code == 1
    assert "torca queue set" in result.output + result.stderr
    p = shown()
    assert (p["weight"], p["max_running"], p["stored"]) == (1, 3, {})  # nothing was written


def test_show_names_the_queue_and_no_share() -> None:
    text = ok("show", "api").output
    assert "queue:" in text
    assert "weight:" not in text
    assert "max running:" not in text


def test_queue_is_queue_assign() -> None:
    cli_queue("fast")
    ok("set", "web", "--queue", "fast")
    assert shown("web")["queue_name"] == "fast"
    queue = json.loads(CliRunner().invoke(app, ["queue", "show", "fast", "--json"]).output)
    assert queue["queue"]["projects"] == ["web"]
    ok("set", "web", "--reset", "queue")
    assert shown("web")["queue_name"] == "default"


@pytest.mark.parametrize(
    ("args", "words"),
    [
        (["--weight", "0"], "pause"),
        (["--max-running", "0"], "pause"),
        (["--max-running", "lots"], "none"),
        (["--reset", "priority"], "expected one of"),
        ([], "give --queue"),
    ],
)
def test_bad_values(args: list[str], words: str) -> None:
    result = run("set", "api", *args)
    assert result.exit_code == 2
    # CI draws the error in colour and in a box, so words of a long line can be apart.
    plain = " ".join(re.sub(r"\x1b\[[0-9;]*m", "", result.output).replace("│", " ").split())
    assert words in plain


def test_unknown_project_and_queue() -> None:
    assert run("set", "nope", "--queue", "default").exit_code != 0
    assert run("show", "nope").exit_code != 0
    result = run("set", "api", "--queue", "nope")
    assert result.exit_code != 0
