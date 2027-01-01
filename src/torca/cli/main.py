"""Entry point of the ``torca`` command: global options, command groups and exit codes."""

import importlib
import logging
import pkgutil
import re
import sys
from enum import IntEnum
from pathlib import Path
from typing import Annotated, Any

import typer
from typer.core import TyperGroup

from torca.cli import remote
from torca.cli.common import CliOptions, print_version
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

    def parse_args(self, ctx: Any, args: list[str]) -> list[str]:  # noqa: ANN401 - click context
        """Refuse ``-v`` before a command: up to 1.7 it meant "log more", and printing the version
        with exit code 0 would hide that an old script or unit file starts nothing any more."""
        rest = self.make_parser(ctx).parse_args(list(args))[1]
        given = args[: len(args) - len(rest)]
        if rest and any(re.fullmatch(r"-[a-zA-Z]*v[a-zA-Z]*", arg) for arg in given):
            ctx.fail(f"-v prints the version now. To log more: torca --verbose {rest[0]} ...")
        return super().parse_args(ctx, args)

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
    # Inherited by every command and group below.
    context_settings={"help_option_names": ["-h", "--help"]},
    # Local variables in a traceback could hold secrets.
    pretty_exceptions_show_locals=False,
)


def _long_help(args: list[str]) -> list[str]:
    """``-h`` as ``--help``: a Bridge up to 1.7 knows only the long form."""
    end = args.index("--") if "--" in args else len(args)
    return ["--help" if arg == "-h" else arg for arg in args[:end]] + args[end:]


def _print_version(value: bool) -> None:
    if value:
        print_version()
        raise typer.Exit()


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
        typer.Option(
            "--verbose", count=True, help="Log more (give it twice for debugging output)."
        ),
    ] = 0,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Log errors only.")] = False,
    on: Annotated[
        str | None,
        typer.Option("--on", metavar="HOST", help="Run the command on the Bridge over SSH."),
    ] = None,
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            "-v",
            "-V",
            callback=_print_version,
            is_eager=True,
            help="Print the version and exit.",
        ),
    ] = False,
) -> None:
    """Ticket orchestration for AI coding agents."""
    if verbose and quiet:
        raise typer.BadParameter("--verbose and --quiet cannot be used together")
    # `torca version` is about this computer, like --version; only --on asks the Bridge.
    local = on is None and ctx.invoked_subcommand == "version"
    if not local and (host := remote.bridge_host(on)) is not None:
        raise typer.Exit(remote.run(host, _long_help(sys.argv[1:]), sys.stdin))
    ctx.obj = CliOptions(config_path, host_config_path, json_output, min(verbose, 2), quiet)
    _configure_logging(min(verbose, 2), quiet)


def command_modules() -> dict[str, Any]:
    """Every module of :mod:`torca.cli` that defines ``app`` is a top-level command of that name.

    A new command is a new module: no list here to edit, so parallel changes do not collide.
    A module may set ``NAMES``, several names for the same group (the first is the documented one).
    Helpers without ``app`` (``common``) and this module are skipped, and so is a module whose
    ``app`` is another command's (``ticket_guide`` imports ``ticket.app`` to add ``ticket guide``;
    importing it is enough).
    """
    import torca.cli as package

    found: dict[str, Any] = {}
    for info in sorted(pkgutil.iter_modules(package.__path__), key=lambda i: i.name):
        if info.name in ("main",) or info.name.startswith("_"):
            continue
        module = importlib.import_module(f"torca.cli.{info.name}")
        command = getattr(module, "app", None)
        if isinstance(command, typer.Typer) and all(m.app is not command for m in found.values()):
            for name in getattr(module, "NAMES", (info.name.replace("_", "-"),)):
                found[name] = module
    return found


for _name, _module in command_modules().items():
    _names = getattr(_module, "NAMES", (_name,))
    # A group with several names shows the others as the older name of the first.
    _help = (
        _module.app.info.help if _name == _names[0] else f"The older name of 'torca {_names[0]}'."
    )
    app.add_typer(_module.app, name=_name, help=_help)
