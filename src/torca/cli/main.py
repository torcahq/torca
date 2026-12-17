"""Entry point of the ``torca`` command: global options, command groups and exit codes."""

import logging
import sys
from enum import IntEnum
from pathlib import Path
from typing import Annotated, Any

import typer
from typer.core import TyperGroup

from torca.cli import (
    backup,
    bridge,
    config,
    connect,
    dev,
    doctor,
    down,
    intake,
    pause,
    promote,
    remote,
    repos,
    restore,
    resume,
    review,
    status,
    ticket,
    ticket_guide,  # noqa: F401 - adds "ticket guide"
    up,
    worker,
)
from torca.cli.common import CliOptions
from torca.config.load import ConfigError
from torca.control import (
    ChecksFailed,
    NotFound,
    PartialSuccess,
    PolicyRefused,
    PrefectUnavailable,
)
from torca.redact import redact


class ExitCode(IntEnum):
    """The exit codes of every command (SPEC §7)."""

    OK = 0
    FAILED = 1
    USAGE = 2  # also an invalid configuration
    PREFECT_UNAVAILABLE = 3
    CHECKS_FAILED = 4
    POLICY_REFUSED = 5
    NOT_FOUND = 6
    PARTIAL_SUCCESS = 7
    INTERRUPTED = 130


_EXIT_CODES: dict[type[Exception], ExitCode] = {
    ConfigError: ExitCode.USAGE,
    PrefectUnavailable: ExitCode.PREFECT_UNAVAILABLE,
    ChecksFailed: ExitCode.CHECKS_FAILED,
    PolicyRefused: ExitCode.POLICY_REFUSED,
    NotFound: ExitCode.NOT_FOUND,
    PartialSuccess: ExitCode.PARTIAL_SUCCESS,
}


class _ExitCodeGroup(TyperGroup):
    """Turns the errors of any command below it into a message and an exit code."""

    def invoke(self, ctx: Any) -> Any:  # noqa: ANN401 - click context and command result
        try:
            return super().invoke(ctx)
        except KeyboardInterrupt:
            raise typer.Exit(ExitCode.INTERRUPTED) from None
        except tuple(_EXIT_CODES) as error:
            typer.echo(redact(f"error: {error}"), err=True)
            code = next(code for kind, code in _EXIT_CODES.items() if isinstance(error, kind))
            raise typer.Exit(code) from None


class _RedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return redact(super().format(record))


def _configure_logging(verbose: int, quiet: bool) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(_RedactingFormatter("%(levelname)s %(name)s: %(message)s"))
    # Does nothing when the program that imports us has set up logging already.
    logging.basicConfig(handlers=[handler])
    level = logging.ERROR if quiet else (logging.WARNING, logging.INFO, logging.DEBUG)[verbose]
    logging.getLogger("torca").setLevel(level)


app = typer.Typer(
    cls=_ExitCodeGroup,
    no_args_is_help=True,
    # Local variables in a traceback could hold secrets.
    pretty_exceptions_show_locals=False,
)


@app.callback()
def main(
    ctx: typer.Context,
    config_path: Annotated[
        Path | None,
        typer.Option(
            "--config", metavar="PATH", help="torca.toml to use instead of the default one."
        ),
    ] = None,
    host_config_path: Annotated[
        Path | None,
        typer.Option(
            "--host-config", metavar="PATH", help="host.toml to use instead of the default one."
        ),
    ] = None,
    json_output: Annotated[
        bool, typer.Option("--json", help="Print machine-readable JSON.")
    ] = False,
    verbose: Annotated[
        int,
        typer.Option("--verbose", "-v", count=True, help="Log more (-vv for debugging output)."),
    ] = 0,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Log errors only.")] = False,
    on: Annotated[
        str | None,
        typer.Option("--on", metavar="HOST", help="Run the command on the Bridge over SSH."),
    ] = None,
) -> None:
    """Ticket orchestration for AI coding agents."""
    if verbose and quiet:
        raise typer.BadParameter("--verbose and --quiet cannot be used together")
    if (host := remote.bridge_host(on)) is not None:
        raise typer.Exit(remote.run(host, sys.argv[1:], sys.stdin))
    ctx.obj = CliOptions(config_path, host_config_path, json_output, min(verbose, 2), quiet)
    _configure_logging(min(verbose, 2), quiet)


for _name, _module in {
    "bridge": bridge,
    "worker": worker,
    "ticket": ticket,
    "pause": pause,
    "resume": resume,
    "status": status,
    "intake": intake,
    "dev": dev,
    "config": config,
    "doctor": doctor,
    "backup": backup,
    "restore": restore,
    "connect": connect,
    "repos": repos,
    "up": up,
    "down": down,
    "review": review,
    "promote": promote,
}.items():
    app.add_typer(_module.app, name=_name)
