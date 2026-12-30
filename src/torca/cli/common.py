"""What the command modules share: the global options and JSON output.

It is separate from :mod:`torca.cli.main`, which imports every command module.
"""

import json
from dataclasses import dataclass
from pathlib import Path

import typer
from pydantic import BaseModel

from torca import __version__


@dataclass(frozen=True)
class CliOptions:
    """The options given before the command name."""

    config: Path | None = None
    host_config: Path | None = None
    json_output: bool = False
    verbose: int = 0
    quiet: bool = False


def options(ctx: typer.Context) -> CliOptions:
    """The global options of this invocation."""
    return ctx.ensure_object(CliOptions)


def print_version() -> None:
    """The line of ``--version`` and ``torca version``."""
    typer.echo(f"torca {__version__}")


def emit_json(view: BaseModel) -> None:
    """Print a view model as one JSON document on stdout."""
    typer.echo(json.dumps(view.model_dump(mode="json"), indent=2))
