from typer.testing import CliRunner

import torca
from torca.cli.main import app


def test_version() -> None:
    assert isinstance(torca.__version__, str)
    assert torca.__version__[0].isdigit()


def test_cli_placeholder_shows_help() -> None:
    result = CliRunner().invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "Ticket orchestration" in result.output
import os
