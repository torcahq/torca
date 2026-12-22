"""``torca pause``: stop new work from starting."""

import contextlib
from collections.abc import Iterator
from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.config.schema import parse_duration
from torca.contracts.base import ContractSizeError
from torca.control import pauses as control
from torca.model import PauseScope
from torca.prefect_io import PrefectError, PrefectUnavailable
from torca.redact import redact

#: The command takes a scope, not subcommands, so options may follow the scope.
CONTEXT = {"allow_interspersed_args": True}

app = typer.Typer()


@contextlib.contextmanager
def reporting_errors() -> Iterator[None]:
    """Exit 1 with a message when Prefect refuses a call. Unreachable stays exit code 3."""
    try:
        yield
    except PrefectUnavailable:
        raise
    except (PrefectError, ContractSizeError) as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def parse_scope(text: str) -> PauseScope:
    try:
        return PauseScope.parse(text)
    except ValueError as error:
        raise typer.BadParameter(str(error), param_hint="SCOPE") from None


def describe(view: control.PauseView) -> str:
    """One line of text for a pause."""
    until = "resumed" if view.until is None else view.until.isoformat(timespec="seconds")
    text = f"{view.scope} until {until} ({view.reason}, by {view.set_by})"
    if view.note:
        text += f": {view.note}"
    return text if view.active else f"{text} [expired]"


def _duration(text: str) -> int:
    try:
        seconds = parse_duration(text)
    except ValueError:
        seconds = 0
    if not 0 < seconds <= 366 * 86400:
        raise typer.BadParameter('expected a time such as "30m", "6h" or "2d"', param_hint="--for")
    return seconds


@app.callback(invoke_without_command=True, context_settings=CONTEXT, subcommand_metavar="")
def pause(
    ctx: typer.Context,
    scope: Annotated[
        str, typer.Argument(metavar="SCOPE", help="all, project:P, host:H, runner:R or queue:Q.")
    ] = "all",
    duration: Annotated[
        str | None,
        typer.Option("--for", metavar="D", help='Hold this long, for example "30m" or "6h".'),
    ] = None,
    reason: Annotated[str, typer.Option("--reason", metavar="R", help="Why.")] = "",
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Stop new work from starting. Running jobs continue."""
    chosen = options(ctx)
    if len(reason) > control.MAX_REASON_CHARS:
        raise typer.BadParameter(
            f"at most {control.MAX_REASON_CHARS} characters", param_hint="--reason"
        )
    with reporting_errors():
        result = control.pause(
            chosen.config,
            parse_scope(scope),
            duration_s=None if duration is None else _duration(duration),
            reason=reason,
        )
    if result.warning:
        typer.echo(f"warning: {result.warning}", err=True)
    if json_output or chosen.json_output:
        emit_json(result)
    elif not chosen.quiet:
        typer.echo(f"paused: {describe(result.pause)}")
