"""``torca metrics``: Prometheus text on stdout or in a textfile (``docs/metrics.md``)."""

import os
from pathlib import Path
from typing import Annotated

import typer

from torca import metrics
from torca.cli.common import options
from torca.config.load import load_config
from torca.control import pauses
from torca.store import Store

app = typer.Typer()


def _write_atomic(path: Path, text: str) -> None:
    """Write ``PATH.tmp`` and rename it, so a reader never sees half a file."""
    partial = path.with_name(f"{path.name}.tmp")
    try:
        partial.write_text(text, encoding="utf-8")
        partial.chmod(0o644)  # node_exporter usually runs as another user
        os.replace(partial, path)
    except OSError:
        partial.unlink(missing_ok=True)
        raise


@app.callback(invoke_without_command=True, subcommand_metavar="")
def command(
    ctx: typer.Context,
    textfile: Annotated[
        Path | None,
        typer.Option(
            "--textfile",
            metavar="PATH",
            help="Write to PATH (through PATH.tmp) instead of standard output.",
        ),
    ] = None,
) -> None:
    """Print metrics in the Prometheus text format."""
    config = load_config(options(ctx).config)
    store = Store.in_data_dir(config.bridge.data_dir)
    text = metrics.render(metrics.collect(config, store, pauses.connect(config)))
    if textfile is None:
        typer.echo(text, nl=False)
        return
    try:
        _write_atomic(textfile, text)
    except OSError as error:
        typer.echo(f"error: cannot write {textfile}: {error}", err=True)
        raise typer.Exit(1) from None
