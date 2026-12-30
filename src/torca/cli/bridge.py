"""``torca bridge``: set up the Prefect objects and run the Bridge."""

from pathlib import Path
from typing import Annotated

import typer

from torca import paths
from torca.bridge import BridgeRunning, bridge_lock
from torca.cli.common import emit_json, options
from torca.config.load import load_config, log_settings_notices
from torca.control import bridge as control
from torca.redact import redact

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
def upgrade(
    ctx: typer.Context,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Print the steps only.")] = False,
) -> None:
    """Back up, migrate the store and apply. Install the new torca and stop ``bridge run`` first."""
    chosen = options(ctx)

    def backed_up(folder: Path) -> None:
        # Shown at once, even with --quiet or --json: a later step may fail.
        typer.echo(f"backup: {folder}", err=chosen.json_output)

    try:
        view = control.upgrade(chosen.config, backed_up, dry_run=dry_run)
    except (BridgeRunning, control.UpgradeFailed) as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    if chosen.json_output:
        emit_json(view)
    elif chosen.quiet:
        return
    elif view.dry_run:
        for number, step in enumerate(view.steps, start=1):
            typer.echo(f"{number}. would {step}")
    else:
        before, after = view.schema_before, view.schema_after
        moved = f"{after} (unchanged)" if before == after else f"{before} -> {after}"
        typer.echo(f"store schema: {moved}")
        typer.echo(_lines(control.ApplyView(dry_run=False, changes=view.changes)))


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
            log_settings_notices(chosen.config, chosen.host_config)
            control.run(chosen.config, applied)
    except BridgeRunning as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from None
