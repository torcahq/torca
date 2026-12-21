"""``torca janitor``: archive and delete old finished job folders on this host, once."""

from typing import Annotated

import typer
from pydantic import BaseModel

from torca import paths, prefect_io
from torca.cli.common import emit_json, options
from torca.config.load import load_host_config
from torca.control import PolicyRefused
from torca.host.janitor import archive_settings, plan_cleanup, purge_console, run_cleanup
from torca.host.watchkeeper import AlreadyRunning, Watchkeeper

app = typer.Typer()


class JanitorView(BaseModel):
    """What one pass did (or, with ``dry_run``, would do)."""

    dry_run: bool
    folders: list[str]


@app.callback(invoke_without_command=True, subcommand_metavar="")
def janitor(
    ctx: typer.Context,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="List the folders; delete nothing.")
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Delete the folders of jobs that finished more than `job_keep_days` ago."""
    chosen = options(ctx)
    host = load_host_config(chosen.host_config)
    # For its lock, scratch folder and running jobs only: it is never started, so Prefect is
    # not configured and torca.toml is not read.
    keeper = Watchkeeper(
        host,
        io=prefect_io,
        read_routes=dict,
        api_url=host.bridge.api_url,
        prefect_home=paths.data_dir() / "prefect",
        state_dir=paths.state_dir(),
    )
    try:
        if not dry_run:  # a dry run changes nothing, so it also works beside a running worker
            keeper.acquire_instance_lock()
        try:
            active = [job.job_key for job in keeper.running_jobs()]
            purge_console(
                keeper.scratch.expanduser(),
                keeper.clock.time(),
                keeper.host.janitor.console_keep_days,
                active,
                dry_run=dry_run,
            )
            planned = plan_cleanup(
                keeper.scratch.expanduser(),
                keeper.clock.time(),
                keeper.host.janitor.job_keep_days,
                active,
            )
            done = run_cleanup(
                planned,
                dry_run,
                archive=archive_settings(keeper.host, keeper.state_dir),
                now=keeper.clock.time(),
            )
        finally:
            keeper.release_instance_lock()
    except AlreadyRunning as exc:
        raise PolicyRefused(f"{exc}; it runs the janitor itself") from None

    view = JanitorView(dry_run=dry_run, folders=[str(path) for path in done])
    if json_output or chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        for folder in view.folders:
            typer.echo(folder)
        verb = "would delete" if dry_run else "deleted"
        typer.echo(f"{verb} {len(view.folders)} job folder(s)")
    if len(done) < len(planned):
        typer.echo(f"error: {len(planned) - len(done)} folder(s) could not be deleted", err=True)
        raise typer.Exit(1)
