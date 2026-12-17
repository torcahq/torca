"""``torca hosts``: the worker hosts of the Bridge. ``torca hosts token`` manages gateway tokens,
``torca hosts forget`` removes a host that left."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.control import hosts as control
from torca.redact import redact

app = typer.Typer(no_args_is_help=True, help="The worker hosts of the Bridge.")
token_app = typer.Typer(no_args_is_help=True, help="Per-host gateway tokens.")
app.add_typer(token_app, name="token")

_JSON = typer.Option("--json", help="Print JSON.")


@contextmanager
def _reporting() -> Iterator[None]:
    try:
        yield
    except control.HostsError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _when(value: datetime | None) -> str:
    return "-" if value is None else value.isoformat(timespec="seconds")


@app.command("forget")
def forget(
    ctx: typer.Context,
    host: Annotated[str, typer.Argument(metavar="NAME", help="The worker host's name.")],
    force: Annotated[bool, typer.Option("--force", help="Forget a host seen recently.")] = False,
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Delete the report and worker record of a host that left."""
    chosen = options(ctx)
    with _reporting():
        result = control.forget_host(chosen.config, host, force=force)
    if json_output or chosen.json_output:
        emit_json(result)
    elif not chosen.quiet:
        typer.echo(f"forgot {result.host} (last seen {_when(result.last_seen)})")


@token_app.command("add")
def add(
    ctx: typer.Context,
    host: Annotated[str, typer.Argument(metavar="HOST", help="The worker host's name.")],
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Create a token for HOST and print it once. It cannot be shown again."""
    chosen = options(ctx)
    with _reporting():
        added = control.add_token(chosen.config, host)
    # The token goes to stdout only: never through logging or redact().
    if json_output or chosen.json_output:
        emit_json(added)
        return
    typer.echo(added.token)
    if not chosen.quiet:
        typer.echo(
            f"token {added.prefix}… for {added.host}: store it now, it is not shown again",
            err=True,
        )


@token_app.command("list")
def list_(ctx: typer.Context, json_output: Annotated[bool, _JSON] = False) -> None:
    """List the tokens (host, prefix, created, last used, revoked). Never shows a token."""
    chosen = options(ctx)
    with _reporting():
        found = control.list_tokens(chosen.config)
    if json_output or chosen.json_output:
        emit_json(found)
        return
    if not found.tokens:
        if not chosen.quiet:
            typer.echo("no tokens")
        return
    typer.echo("HOST\tPREFIX\tCREATED\tLAST USED\tREVOKED")
    for t in found.tokens:
        typer.echo(
            f"{t.host}\t{t.prefix}\t{_when(t.created_at)}\t{_when(t.last_used_at)}"
            f"\t{_when(t.revoked_at)}"
        )


@token_app.command("revoke")
def revoke(
    ctx: typer.Context,
    target: Annotated[
        str,
        typer.Argument(
            metavar="HOST|PREFIX",
            help="A host (revokes all its tokens) or a token prefix (torca_h_ and 4 characters).",
        ),
    ],
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Revoke the tokens of HOST, or the token with PREFIX. Calls with them are refused at once."""
    chosen = options(ctx)
    with _reporting():
        result = control.revoke_tokens(chosen.config, target)
    if json_output or chosen.json_output:
        emit_json(result)
    elif not chosen.quiet:
        for t in result.revoked:
            typer.echo(f"revoked {t.prefix} ({t.host})")
