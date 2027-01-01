"""The example systemd units in ``docs/examples/systemd`` parse and name real commands."""

from __future__ import annotations

import configparser
import shlex
from pathlib import Path

import pytest
from typer.main import get_command

from torca.cli.main import app

UNITS = Path(__file__).resolve().parents[2] / "docs" / "examples" / "systemd"
FILES = sorted(UNITS.glob("*.service"))


def _parse(path: Path) -> configparser.ConfigParser:
    parser = configparser.ConfigParser(interpolation=None, strict=False)
    parser.optionxform = str  # type: ignore[assignment,method-assign]  # keys are case-sensitive
    parser.read(path, encoding="utf-8")
    return parser


def test_the_units_exist() -> None:
    assert [p.name for p in FILES] == [
        "torca-bridge.service",
        "torca-prefect.service",
        "torca-web.service",
        "torca-worker.service",
    ]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_unit_examples_parse(path: Path) -> None:
    unit = _parse(path)
    assert {"Unit", "Service", "Install"} <= set(unit.sections())
    service = unit["Service"]
    # The connector stops on purpose after a refused token; restarting it then would only ask again.
    assert service["Restart"] == ("on-failure" if path.name == "torca-web.service" else "always")
    assert service["KillMode"] == "control-group"
    assert service["TimeoutStopSec"] == "30"
    argv = shlex.split(service["ExecStart"])
    if Path(argv[0]).name == "torca":
        group = get_command(app)
        for word in [a for a in argv[1:] if not a.startswith("-")]:
            commands = getattr(group, "commands", {})
            if not commands:
                # A command group that is still a stub (``torca worker`` until its story lands)
                # has no sub-commands to check; the group itself was found.
                break
            assert word in commands, f"{path.name}: no torca command {word!r}"
            group = commands[word]
    else:
        assert Path(argv[0]).name == "prefect"
        assert argv[1:3] == ["server", "start"]


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_unit_examples_are_generic(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    assert "/home/" not in text
    assert "/Users/" not in text
