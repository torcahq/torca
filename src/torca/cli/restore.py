"""``torca restore``: put the store of a backup folder back."""

import shlex
from pathlib import Path
from typing import Annotated

import typer

from torca import paths
from torca import restore as core
from torca.cli.common import emit_json, options
from torca.cli.pause import CONTEXT
from torca.config.load import load_config
from torca.control import ViewModel
from torca.redact import redact

app = typer.Typer()


class RestoreView(ViewModel):
    """The result of ``restore``."""

    store: str
    previous_store: str | None
    config_archive: str
    config_command: str
    bundle_commands: list[str]


@app.callback(invoke_without_command=True, context_settings=CONTEXT, subcommand_metavar="")
def restore(
    ctx: typer.Context,
    backup: Annotated[Path, typer.Argument(metavar="DIR", help="A backup folder.")],
    yes: Annotated[bool, typer.Option("--yes", help="Do it. Without this, only say what.")] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Restore the Bridge's store from a backup. Stop the Bridge first."""
    chosen = options(ctx)
    data = paths.data_dir(load_config(chosen.config, store=False).bridge.data_dir)
    try:
        plan = core.check(backup, data)
        command = shlex.join(
            ["tar", "-xzf", str(plan.config_archive), "-C", str(paths.config_dir())]
        )
        if not yes:
            typer.echo(
                f"would restore the backup of {plan.created_at.isoformat()} "
                f"(torca {plan.torca_version}) to {plan.store}\n"
                f"an existing store is kept as {plan.store.name}.before-restore-<UTC time>\n"
                f"the config is not restored: {plan.config_archive}\n"
                "nothing changed; run again with --yes to restore",
                err=True,
            )
            raise typer.Exit(1)
        previous = core.restore(plan)
    except (core.RestoreError, OSError) as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    view = RestoreView(
        store=str(plan.store),
        previous_store=None if previous is None else str(previous),
        config_archive=str(plan.config_archive),
        config_command=command,
        bundle_commands=[
            shlex.join(["git", "fetch", str(bundle), "refs/heads/*:refs/heads/*"])
            for bundle in plan.bundles
        ],
    )
    if json_output or chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    typer.echo(f"restored {view.store}")
    if previous is not None:
        typer.echo(f"the previous store is {previous}")
    typer.echo(
        f"the config was not restored; it is in {view.config_archive}\nto restore it: {command}"
    )
    if view.bundle_commands:
        typer.echo("result branches were not restored; run each command in a fresh entry:")
        for fetch in view.bundle_commands:
            typer.echo(fetch)
