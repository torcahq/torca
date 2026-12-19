"""``torca jobs``: list, show, cancel and read the logs of job runs."""

import contextlib
from collections.abc import Iterator
from datetime import datetime
from typing import Annotated

import typer

from torca.cli.common import CliOptions, emit_json, options
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.control import jobs as control
from torca.control.jobs import LogView
from torca.control.tickets import TicketError
from torca.prefect_io import StateType
from torca.redact import redact

app = typer.Typer(help="Inspect and cancel job runs.", no_args_is_help=True)

JobKeyArg = Annotated[str, typer.Argument(metavar="JOB_KEY", help="The run's job key.")]
JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]

_STATES = [s.value.lower() for s in StateType]


@contextlib.contextmanager
def _failures() -> Iterator[None]:
    try:
        yield
    except (control.JobError, TicketError) as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _config(chosen: CliOptions) -> TorcaConfig:
    return load_config(chosen.config)


def _clean(text: object) -> str:
    """``text`` on one line, without characters that would drive the terminal."""
    if text is None or text == "":
        return "-"
    return "".join(c for c in " ".join(str(text).split()) if c.isprintable())


def _time(value: datetime | None) -> str:
    return "-" if value is None else value.isoformat(timespec="seconds")


def _duration(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"


def _states(values: list[str] | None) -> list[StateType]:
    for value in values or []:
        if value.lower() not in _STATES:
            raise typer.BadParameter(
                f"expected one of {', '.join(_STATES)}, not {value!r}", param_hint="--state"
            )
    return [StateType(value.upper()) for value in values or []]


def _since(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise typer.BadParameter(
            f"--since takes an ISO 8601 time such as 2026-01-31T12:00:00Z, not {value!r}"
        ) from None


@app.command("list")
def list_command(
    ctx: typer.Context,
    state: Annotated[
        list[str] | None,
        typer.Option(metavar="STATE", help="Only runs in this state. Repeatable."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option(metavar="TS", help="Only runs due to start since this time (UTC by default)."),
    ] = None,
    project: Annotated[
        str | None, typer.Option(metavar="P", help="Only runs of this project.")
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    """List job runs, newest first."""
    chosen = options(ctx)
    with _failures():
        view = control.list_jobs(_config(chosen), _states(state), _since(since), project)
    if view.truncated:
        typer.echo("warning: list incomplete: only the newest runs are shown", err=True)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    if not view.jobs:
        typer.echo("no jobs")
        return
    rows = [
        ("JOB KEY", "RUN ID", "TICKET", "PROJECT", "HOST", "STATE", "STARTED", "DURATION", "URL")
    ]
    rows += [
        (
            _clean(j.job_key),
            _clean(j.run_id),
            _clean(j.ticket),
            _clean(j.project),
            _clean(j.host),
            j.state,
            _time(j.started),
            _duration(j.duration_s),
            _clean(j.run_url),
        )
        for j in view.jobs
    ]
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        cells = zip(row, widths, strict=True)
        typer.echo("  ".join(f"{cell:<{width}}" for cell, width in cells).rstrip())


@app.command()
def show(
    ctx: typer.Context,
    ref: Annotated[str, typer.Argument(metavar="JOB_KEY|RUN_ID", help="Job key or run id.")],
    json_output: JsonFlag = False,
) -> None:
    """Show one job run and its result."""
    chosen = options(ctx)
    with _failures():
        view = control.show(_config(chosen), ref)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    cost = None if view.cost_usd is None else f"{view.cost_usd:.2f} USD"
    rows: list[tuple[str, object]] = [
        ("run id", view.run_id),
        ("ticket", view.ticket),
        ("project", view.project),
        ("runner", view.runner),
        ("route", view.route),
        ("host", view.host),
        ("state", view.state),
        ("started", _time(view.started)),
        ("duration", _duration(view.duration_s)),
        ("run", view.run_url),
        ("outcome", view.outcome),
        ("detail", view.detail),
        ("cost", cost),
        ("branch", view.branch),
    ]
    typer.echo(_clean(view.job_key))
    for label, value in rows:
        typer.echo(f"{label}: {_clean(value)}")


@app.command()
def cancel(
    ctx: typer.Context,
    job_key: JobKeyArg,
    release: Annotated[
        bool, typer.Option("--release", help="Put the ticket back to ready, not cancelled.")
    ] = False,
    json_output: JsonFlag = False,
) -> None:
    """Stop a job run by cancelling its ticket."""
    chosen = options(ctx)
    path = None if chosen.config is None else str(chosen.config)
    with _failures():
        view = control.cancel(path, job_key, release=release)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        stopped = f"; cancelled {len(view.cancelled_runs)} run(s)" if view.cancelled_runs else ""
        typer.echo(f"ticket {view.ticket_id} is {view.state.value}{stopped}")


FollowFlag = Annotated[
    bool,
    typer.Option("--follow", "-f", help="Keep printing new lines until the run has ended."),
]


def show_logs(chosen: CliOptions, target: str, *, json_output: bool, follow: bool = False) -> None:
    """``torca jobs logs`` and ``torca logs``: the run's log, once or followed."""
    if follow:
        if json_output or chosen.json_output:
            raise typer.BadParameter("--follow cannot be combined with --json")
        with _failures():
            try:
                for line in control.follow_logs(_config(chosen), target):
                    _print_line(line)
            except KeyboardInterrupt:
                raise typer.Exit(130) from None
        return
    with _failures():
        view = control.logs(_config(chosen), target)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    for line in view.lines:
        _print_line(line)
    if not view.lines:
        typer.echo("no log lines in Prefect")
    typer.echo(f"host: {_clean(view.host)}")
    typer.echo(f"host log path: {_clean(view.host_log_path)}")


def _print_line(line: LogView) -> None:
    # Keep the line breaks of tracebacks; drop what would drive the terminal.
    message = "".join(c for c in line.message if c.isprintable() or c in "\n\t")
    typer.echo(f"{_time(line.timestamp)} {line.level:<7} {message}")


@app.command()
def logs(
    ctx: typer.Context,
    job_key: JobKeyArg,
    json_output: JsonFlag = False,
    follow: FollowFlag = False,
) -> None:
    """Print a job run's Prefect logs and the path of its log files on the host.

    With --follow, print new lines until the run ends; JOB_KEY may then be a ticket number (its
    newest run).
    """
    show_logs(options(ctx), job_key, json_output=json_output, follow=follow)
