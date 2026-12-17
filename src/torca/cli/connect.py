"""``torca connect``: connect torca to outside services."""

import sys
from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.control import connect as control
from torca.redact import redact

app = typer.Typer(help="Connect torca to outside services.", no_args_is_help=True)


def _read_token(from_stdin: bool) -> str:
    if from_stdin:
        try:
            return typer.get_text_stream("stdin").read()
        except UnicodeDecodeError:
            # The decode error would quote the input.
            raise typer.BadParameter("standard input is not UTF-8 text") from None
    if not sys.stdin.isatty():
        raise typer.BadParameter(
            "standard input is not a terminal; pass --token-stdin to read the token from it",
            param_hint="--token-stdin",
        )
    token: str = typer.prompt(
        "GitHub token", hide_input=True, default="", show_default=False, err=True
    )
    return token


@app.command()
def github(
    ctx: typer.Context,
    name: Annotated[str, typer.Option(help="Name of the [publishers.<name>] table.")] = "gh",
    token_stdin: Annotated[
        bool, typer.Option("--token-stdin", help="Read the token from standard input.")
    ] = False,
    api_url: Annotated[
        str | None,
        typer.Option("--api-url", metavar="URL", help="API address of a GitHub Enterprise server."),
    ] = None,
    repo: Annotated[
        list[str] | None,
        typer.Option("--repo", metavar="OWNER/NAME", help="A repository to check; repeatable."),
    ] = None,
    force: Annotated[
        bool,
        typer.Option(
            "--force", help="Replace the stored token; an existing table is left as it is."
        ),
    ] = False,
    keyring: Annotated[
        bool,
        typer.Option("--keyring", help="Store the token in the OS keyring, not in a file."),
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print the result as JSON.")] = False,
) -> None:
    """Store a GitHub token for the Bridge and add the connection to torca.toml."""
    chosen = options(ctx)
    token = _read_token(token_stdin)
    try:
        view = control.connect_github(
            token,
            config_path=chosen.config,
            name=name,
            api_url=api_url,
            repos=repo or (),
            force=force,
            keyring=keyring,
        )
    except control.InvalidInput as error:
        raise typer.BadParameter(str(error)) from None
    except OSError as error:
        typer.echo(redact(f"error: cannot write the connection: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output or chosen.json_output:
        emit_json(view)
        return
    for warning in view.warnings:
        typer.echo(f"warning: {warning}", err=True)
    if chosen.quiet:
        return
    typer.echo(f"connected {view.name}: token stored in {view.secret_path}")
    if view.checked_repos:
        typer.echo(f"checked: {', '.join(view.checked_repos)}")
    typer.echo(
        "next, in a project that uses torca repos and promote:\n"
        f'  promote_via = "{view.name}"\n'
        '  publisher = "<repos publisher>"\n'
        "workers on repos projects need no token."
    )
