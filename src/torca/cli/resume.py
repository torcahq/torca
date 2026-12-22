"""``torca resume``: lift pauses."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.cli.pause import CONTEXT, describe, parse_scope, reporting_errors
from torca.control import pauses as control

app = typer.Typer()


@app.callback(invoke_without_command=True, context_settings=CONTEXT, subcommand_metavar="")
def resume(
    ctx: typer.Context,
    scope: Annotated[
        str | None,
        typer.Argument(metavar="SCOPE", help="all, project:P, host:H, runner:R or queue:Q."),
    ] = None,
    every: Annotated[bool, typer.Option("--all", help="Lift every pause (the default).")] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Lift the pause of one scope, or every pause when no scope is given."""
    chosen = options(ctx)
    if scope is not None and every:
        raise typer.BadParameter("give SCOPE or --all, not both", param_hint="--all")
    wanted = None if scope is None else parse_scope(scope)
    with reporting_errors():
        result = control.resume(chosen.config, wanted)
    if json_output or chosen.json_output:
        emit_json(result)
        return
    if chosen.quiet:
        return
    for view in result.removed:
        typer.echo(f"resumed: {describe(view)}")
    if not result.removed:
        typer.echo("there were no pauses")
    for view in result.remaining:
        typer.echo(f"still paused: {describe(view)}")
