"""``examples/team`` validates: every file loads, none names anything private, and the chain of
the default tier has two steps.

(The end-to-end run of this example went with torca repos, which it was written for.)
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

from typer.testing import CliRunner

from tests.unit.test_docs_hygiene import problems
from torca.cli.main import app

TEAM = Path(__file__).resolve().parents[2] / "examples" / "team"
HOSTS = ("host-linux.toml", "host-wsl2.toml", "host-macos.toml")


def read(name: str) -> dict[str, Any]:
    return tomllib.loads((TEAM / name).read_text(encoding="utf-8"))


def test_team_example_files() -> None:
    """Every TOML file validates, no file names anything private, and the chain has two steps."""
    for host in HOSTS:
        args = ["--config", str(TEAM / "torca.toml"), "--host-config", str(TEAM / host)]
        done = CliRunner().invoke(app, [*args, "config", "validate"])
        assert done.exit_code == 0, f"{host}: {done.output}"
    for path in sorted(TEAM.iterdir()):
        # A table header such as `[projects.app]` reads like a host name to the check.
        text = re.sub(r"(?m)^\[.*$", "", path.read_text(encoding="utf-8"))
        assert problems(text) == [], path.name
    config = read("torca.toml")
    chain = config["tiers"][config["defaults"]["tier"]]["chain"]
    assert [step["runner"] for step in chain] == ["claude", "codex"]
