"""``torca mcp``: serve the planning agent's tools over stdio (see ``docs/mcp.md``)."""

import re
import shlex
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Annotated
from urllib.parse import urlsplit, urlunsplit

import typer

from torca.cli import remote
from torca.cli.common import emit_json, options
from torca.control import agents as control
from torca.redact import redact

app = typer.Typer(
    help="Serve tools for a planning agent over MCP (stdio): guide, validate, add held tickets.",
    invoke_without_command=True,
)


token_app = typer.Typer(
    no_args_is_help=True,
    help="Agent tokens: tokens that open the MCP server and nothing else. For a person only.",
)
app.add_typer(token_app, name="token")

_JSON = typer.Option("--json", help="Print JSON.")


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


def http_setup_line(url: str, token_env: str = "TORCA_MCP_TOKEN") -> str:  # noqa: S107
    """The ``claude mcp add`` line for the gateway's ``/mcp`` at ``url``.

    The token is not in the line: it names the environment variable, in single quotes so that the
    shell leaves it for Claude Code to read when it connects. Raises ``ValueError`` (a message that
    says what to give) for a URL or a variable name that cannot work.
    """
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            f"{url!r} is not an http(s) address; give the gateway's address, "
            "for example https://bridge.example.org/mcp"
        )
    if parts.username or parts.password or parts.query or parts.fragment:
        raise ValueError(
            "the address must hold no user name, password, query or token; "
            "the token is read from the environment variable"
        )
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token_env):
        raise ValueError(
            f"{token_env!r} is not an environment variable name, for example TORCA_MCP_TOKEN"
        )
    full = urlunsplit(parts._replace(path=parts.path if parts.path not in ("", "/") else "/mcp"))
    header = shlex.quote("Authorization: Bearer ${" + token_env + "}")
    return f"claude mcp add --transport http torca {shlex.quote(full)} --header {header}"


@app.command("setup-line")
def setup_line_command(
    on: Annotated[
        str | None,
        typer.Option("--on", metavar="HOST", help="The Bridge, as the workstation reaches it."),
    ] = None,
    url: Annotated[
        str | None,
        typer.Option("--url", metavar="URL", help="The gateway's /mcp address, for HTTP."),
    ] = None,
    token_env: Annotated[
        str,
        typer.Option("--token-env", metavar="NAME", help="The variable that holds the token."),
    ] = "TORCA_MCP_TOKEN",  # noqa: S107 - the name of a variable
) -> None:
    """Print the command that adds this server to Claude Code, over SSH (--on) or HTTP (--url)."""
    if url is not None:
        if on is not None:
            typer.echo("error: give --on (SSH) or --url (HTTP), not both", err=True)
            raise typer.Exit(2)
        try:
            typer.echo(http_setup_line(url, token_env))
        except ValueError as error:
            typer.echo(f"error: {error}", err=True)
            raise typer.Exit(2) from None
        return
    typer.echo(setup_line(on))


@contextmanager
def _reporting() -> Iterator[None]:
    try:
        yield
    except control.AgentsError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _when(value: datetime | None) -> str:
    return "-" if value is None else value.isoformat(timespec="seconds")


@token_app.command("add")
def add(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(metavar="NAME", help="A name for the agent.")],
    repo: Annotated[
        list[str] | None,
        typer.Option(
            "--repo",
            metavar="NAME",
            help="A repository the token may add tickets to (repeatable). "
            "Default: every repository known now.",
        ),
    ] = None,
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Create an agent token and print it once. It cannot be shown again."""
    chosen = options(ctx)
    with _reporting():
        added = control.add_token(
            None if chosen.config is None else str(chosen.config), name, repo or []
        )
    # The token goes to stdout only: never through logging or redact().
    if json_output or chosen.json_output:
        emit_json(added)
        return
    typer.echo(added.token)
    if not chosen.quiet:
        repos = ", ".join(added.repos) or "none"
        typer.echo(
            f"token {added.prefix}… for {added.name} (repositories: {repos}): "
            "store it now, it is not shown again",
            err=True,
        )


@token_app.command("list")
def list_(ctx: typer.Context, json_output: Annotated[bool, _JSON] = False) -> None:
    """List the agent tokens (name, prefix, created, created by, last used, revoked)."""
    chosen = options(ctx)
    with _reporting():
        found = control.list_tokens(None if chosen.config is None else str(chosen.config))
    if json_output or chosen.json_output:
        emit_json(found)
        return
    if not found.tokens:
        if not chosen.quiet:
            typer.echo("no agent tokens")
        return
    typer.echo("NAME\tPREFIX\tCREATED\tCREATED BY\tLAST USED\tREVOKED")
    for t in found.tokens:
        typer.echo(
            redact(
                f"{t.name}\t{t.prefix}\t{_when(t.created_at)}\t{t.created_by or '-'}"
                f"\t{_when(t.last_used_at)}\t{_when(t.revoked_at)}"
            )
        )


@token_app.command("revoke")
def revoke(
    ctx: typer.Context,
    target: Annotated[
        str,
        typer.Argument(
            metavar="NAME-OR-PREFIX",
            help="The token's name, or its prefix (torca_a_ and 4 characters).",
        ),
    ],
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Revoke an agent token. Calls with it are refused within the cache time."""
    chosen = options(ctx)
    with _reporting():
        result = control.revoke_tokens(
            None if chosen.config is None else str(chosen.config), target
        )
    if json_output or chosen.json_output:
        emit_json(result)
    elif not chosen.quiet:
        for t in result.revoked:
            typer.echo(f"revoked {t.prefix} ({t.name})")
