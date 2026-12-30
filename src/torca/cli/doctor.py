"""``torca doctor``: is the Bridge installation ready?"""

from typing import Annotated

import typer

from torca import doctor as control
from torca.cli.common import emit_json, options

app = typer.Typer()


def _table(rows: list[control.DoctorRow]) -> None:
    width = max((len(r.name) for r in rows), default=4)
    for r in rows:
        status = "skip" if r.skipped else "ok" if r.ok else ("FAIL" if r.hard else "warn")
        typer.echo(f"{r.name:<{width}}  {status:<4}  {r.detail}".rstrip())


@app.callback(invoke_without_command=True, subcommand_metavar="")
def doctor(
    ctx: typer.Context,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Check the Bridge installation; exit 3 if Prefect is unreachable, 4 if a check fails."""
    chosen = options(ctx)
    view = control.diagnose(chosen.config, host_config_path=chosen.host_config)
    if json_output or chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        typer.echo(f"bridge: {'ready' if view.ready else 'not ready'}")
        _table(view.checks)
    problem = control.failed(view)
    if problem is not None:
        raise problem
