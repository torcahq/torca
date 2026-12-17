from typer.testing import CliRunner

from torca import __version__
from torca.cli.main import app


def test_version_option() -> None:
    result = CliRunner().invoke(app, ["--version"])
    assert result.exit_code == 0
    assert result.output == f"torca {__version__}\n"
