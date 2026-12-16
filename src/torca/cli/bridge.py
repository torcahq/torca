"""``torca bridge``: set up the Prefect objects and run the Bridge."""

from typing import Annotated

import typer

from torca import paths
from torca.bridge import BridgeRunning, bridge_lock
from torca.cli.common import emit_json, options
from torca.config.load import load_config
from torca.control import bridge as control

app = typer.Typer(help="Set up and run the Bridge.", no_args_is_help=True)


def _lines(view: control.ApplyView) -> str:
    prefix = "would " if view.dry_run else ""
    return "\n".join(
        f"{prefix}{c.action:<9} {c.kind} {c.name}" + (f" ({c.detail})" if c.detail else "")
        for c in view.changes
    )


@app.command()
def apply(
    ctx: typer.Context,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Print the changes without making them.")
    ] = False,
) -> None:
    """Create or update the work pool, route queues, job deployment and variables. Idempotent."""
    chosen = options(ctx)
    view = control.apply(chosen.config, dry_run=dry_run)
    if chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        typer.echo(_lines(view))


@app.command()
def run(ctx: typer.Context) -> None:
    """Apply, then serve the intake, reconcile and report flows in this process (foreground)."""
    chosen = options(ctx)

    def applied(view: control.ApplyView) -> None:
        if not chosen.quiet:
            typer.echo(_lines(view), err=chosen.json_output)
            typer.echo("serving intake, reconcile and report; press Ctrl-C to stop", err=True)

    data = paths.data_dir(load_config(chosen.config).bridge.data_dir)
    try:
        with bridge_lock(data):
            control.run(chosen.config, applied)
    except BridgeRunning as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from None
