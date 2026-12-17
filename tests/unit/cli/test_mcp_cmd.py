from typer.testing import CliRunner

from torca.cli.main import app


def run(*arguments: str) -> str:
    result = CliRunner().invoke(app, ["mcp", "setup-line", *arguments])
    assert result.exit_code == 0, result.output
    return result.stdout


def test_setup_line() -> None:
    assert run() == "claude mcp add torca -- torca mcp\n"
    assert run("--on", "user@bridge-host") == (
        "claude mcp add torca -- ssh -o BatchMode=yes user@bridge-host torca mcp\n"
    )
    refused = CliRunner().invoke(app, ["mcp", "setup-line", "--on", "-oProxyCommand=x"])
    assert refused.exit_code == 2
