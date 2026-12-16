"""What the command modules share: the global options, JSON output and the stubs.

It is separate from :mod:`torca.cli.main`, which imports every command module.
"""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import typer
from pydantic import BaseModel
from typer.core import TyperGroup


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


def emit_json(view: BaseModel) -> None:
    """Print a view model as one JSON document on stdout."""
    typer.echo(json.dumps(view.model_dump(mode="json"), indent=2))


class _StubGroup(TyperGroup):
    """A group that takes any arguments, so that every use of it says the same thing."""

    def parse_args(self, ctx: Any, args: list[str]) -> list[str]:  # noqa: ANN401 - click context
        return super().parse_args(ctx, [arg for arg in args if arg == "--help"])


def stub_app(name: str, help_text: str) -> typer.Typer:
    """A command group that is not implemented yet: it exits 1 and says so."""
    app = typer.Typer(cls=_StubGroup, help=help_text)

    @app.callback(invoke_without_command=True)
    def not_implemented() -> None:
        typer.echo(f"torca {name}: not implemented yet", err=True)
        raise typer.Exit(1)

    return app
