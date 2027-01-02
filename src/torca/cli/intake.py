"""``torca intake``: start a dispatcher pass, or show why tickets wait."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.cli.pause import reporting_errors
from torca.control import intake as control
from torca.redact import redact

app = typer.Typer()


@app.callback(invoke_without_command=True, subcommand_metavar="")
def intake(
    ctx: typer.Context,
    now: Annotated[bool, typer.Option("--now", help="Start an intake pass on the Bridge.")] = False,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Show what a pass would do and why each ticket waits."),
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Start ready tickets now (--now), or say why each one waits (--dry-run)."""
    if now == dry_run:
        raise typer.BadParameter("give exactly one of --now and --dry-run")
    chosen = options(ctx)
    as_json = json_output or chosen.json_output
    with reporting_errors():
        if now:
            triggered = control.trigger_now(chosen.config)
            if as_json:
                emit_json(triggered)
            elif not chosen.quiet:
                typer.echo(f"intake run started: {triggered.run_name} ({triggered.run_id})")
            return
        try:
            view = control.dry_run(chosen.config)
        except control.TrackerDown as error:
            typer.echo(redact(f"error: {error}"), err=True)
            raise typer.Exit(1) from None
    if as_json:
        emit_json(view)
        return
    for item in view.tickets:
        # Named only when the tickets are in more than one queue (``control.dry_run``).
        queue = f"  [queue {item.queue}]" if item.queue else ""
        typer.echo(f"{item.ticket}  {'would start' if item.would_start else item.reason}{queue}")
    if not view.tickets:
        typer.echo("no ready tickets")
