"""``torca dev``: developer tools.

``torca dev run-job SPEC.json`` runs one job on this machine from a JobSpec file, with no intake
and no Prefect (walking skeleton step 5), and prints its ``JobResult`` as JSON.
"""

from pathlib import Path
from typing import Annotated

import typer

from torca.cli.common import options
from torca.config.load import load_host_config
from torca.core.job import parse_spec, run_job, scratch_path
from torca.core.job_local import LocalPorts
from torca.model import Outcome
from torca.paths import state_dir

app = typer.Typer(help="Developer tools.", no_args_is_help=True)


@app.callback()
def dev() -> None:
    """Developer tools."""


@app.command("run-job")
def run_job_command(
    ctx: typer.Context,
    spec_file: Annotated[
        Path,
        typer.Argument(
            metavar="SPEC.json", help="The JobSpec to run.", exists=True, dir_okay=False
        ),
    ],
    host_config: Annotated[
        Path | None,
        typer.Option(
            "--host-config", metavar="PATH", help="host.toml to use instead of the default one."
        ),
    ] = None,
) -> None:
    """Run one job here from a JobSpec file and print its JobResult as JSON.

    Exits 0 when the outcome is success, 1 otherwise. Nothing is pushed and no pull request is
    opened.
    """
    host_cfg = load_host_config(host_config or options(ctx).host_config)
    raw = spec_file.read_text(encoding="utf-8")
    try:
        spec = parse_spec(raw)
    except Exception:
        spec = None  # run_job declines it with the reason
    state = state_dir()
    scratch = scratch_path(host_cfg)
    ports = LocalPorts(host_cfg, spec=spec, state_dir=state, scratch=scratch)
    result = run_job(raw, ports, host_cfg, state_dir=state, scratch=scratch, api_grace_s=0)
    raise typer.Exit(0 if result.outcome is Outcome.SUCCESS else 1)
