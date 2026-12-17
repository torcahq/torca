"""``torca mcp``: serve the planning agent's tools over stdio (see ``docs/mcp.md``)."""

import shlex
from typing import Annotated

import typer

from torca.cli import remote
from torca.cli.common import options

app = typer.Typer(
    help="Serve tools for a planning agent over MCP (stdio): guide, validate, add held tickets.",
    invoke_without_command=True,
)


@app.callback()
def serve(ctx: typer.Context) -> None:
    """Run the MCP server on stdin and stdout until the client closes it."""
    if ctx.invoked_subcommand is not None:
        return
    chosen = options(ctx)
    # Imported here: the SDK is optional and other commands must not need it.
    from torca.mcp import server

    try:
        built = server.build(None if chosen.config is None else str(chosen.config))
    except server.SdkMissing as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from None
    built.run("stdio")


def setup_line(host: str | None) -> str:
    """The ``claude mcp add`` line for a planning agent here (no host) or on a workstation."""
    if host is None:
        return "claude mcp add torca -- torca mcp"
    checked = remote.bridge_host(host)
    assert checked is not None  # noqa: S101 - a host was given
    return f"claude mcp add torca -- ssh -o BatchMode=yes {shlex.quote(checked)} torca mcp"


@app.command("setup-line")
def setup_line_command(
    on: Annotated[
        str | None,
        typer.Option("--on", metavar="HOST", help="The Bridge, as the workstation reaches it."),
    ] = None,
) -> None:
    """Print the command that adds this server to Claude Code."""
    typer.echo(setup_line(on))
