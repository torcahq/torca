"""``torca config``: validate and show the configuration."""

from typing import Annotated

import tomli_w
import typer

from torca.cli.common import emit_json, options
from torca.control import ChecksFailed
from torca.control import config as control

app = typer.Typer(help="Check and show the configuration.", no_args_is_help=True)


def _table(failures: list[control.Failure]) -> str:
    rows = [("FILE", "KEY", "PROBLEM")]
    rows += [(failure.file, failure.key or "-", failure.message) for failure in failures]
    file_width, key_width = (max(len(row[column]) for row in rows) for column in (0, 1))
    return "\n".join(
        f"{file:<{file_width}}  {key:<{key_width}}  {text}" for file, key, text in rows
    )


@app.command()
def validate(ctx: typer.Context) -> None:
    """Check torca.toml (with projects/*.toml) and host.toml. Exits 4 on any failure."""
    chosen = options(ctx)
    view = control.validate(chosen.config, chosen.host_config)
    if chosen.json_output:
        emit_json(view)
    elif not view.ok:
        typer.echo(_table(view.failures))
    elif not chosen.quiet:
        typer.echo("configuration is valid")
    if not view.ok:
        raise ChecksFailed(f"{len(view.failures)} configuration problem(s)")


@app.command()
def show(
    ctx: typer.Context,
    resolved: Annotated[
        bool,
        typer.Option("--resolved", help="Fill in what projects inherit from defaults and runners."),
    ] = False,
    project: Annotated[
        str | None, typer.Option("--project", metavar="NAME", help="Show only this project.")
    ] = None,
) -> None:
    """Show the configuration as torca reads it. Secrets appear only as references."""
    chosen = options(ctx)
    view: control.ConfigView | control.ProjectView
    if project is None:
        view = control.show(chosen.config, chosen.host_config, resolved=resolved)
    else:
        view = control.show_project(chosen.config, project, resolved=resolved)
    if chosen.json_output:
        emit_json(view)
    else:
        # TOML has no null: unset keys are left out.
        typer.echo(tomli_w.dumps(view.model_dump(mode="json", exclude_none=True)), nl=False)
