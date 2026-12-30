"""``torca backup``: a dated backup of the store and the config folder."""

import sqlite3
from pathlib import Path
from typing import Annotated

import typer

from torca import backup as logic
from torca import paths
from torca.cli.common import emit_json, options
from torca.config.load import load_config
from torca.redact import redact

app = typer.Typer()


@app.callback(invoke_without_command=True, subcommand_metavar="")
def backup(
    ctx: typer.Context,
    to: Annotated[
        Path | None,
        typer.Option("--to", metavar="DIR", help="Where to write; default <data dir>/backups."),
    ] = None,
    keep: Annotated[
        int,
        typer.Option("--keep", metavar="N", min=1, help="How many backups to keep in that folder."),
    ] = logic.DEFAULT_KEEP,
    json_output: Annotated[bool, typer.Option("--json", help="Print the manifest.")] = False,
) -> None:
    """Back up the store and the config folder, secrets included."""
    chosen = options(ctx)
    cfg = load_config(chosen.config)
    data = paths.data_dir(cfg.bridge.data_dir)
    try:
        folder, manifest = logic.create_backup(
            data,
            paths.config_dir(),
            target=None if to is None else to.expanduser(),
            keep=keep,
            repos_dir=paths.repos_dir(cfg.bridge.data_dir, cfg.legacy_repos_path),
        )
    except (logic.BackupError, OSError, sqlite3.Error) as error:
        typer.echo(redact(f"error: backup failed: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output or chosen.json_output:
        emit_json(manifest)
    else:
        typer.echo(folder)
