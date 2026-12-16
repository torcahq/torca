"""``torca repos``: git over SSH for torca repos on the Bridge."""

import os
import shutil
import sys
from pathlib import Path
from typing import Annotated

import typer

from torca import codestore_serve as logic
from torca import paths
from torca.cli.common import options
from torca.config.load import load_config

app = typer.Typer(no_args_is_help=True)

_ALLOW = typer.Option(
    "--allow",
    metavar="NAME[,NAME…]",
    help="Only these repos (comma-separated; may be repeated). Default: every repo.",
)
_ROOT = typer.Option("--root", metavar="DIR", help="The repos folder; default <data dir>/repos.")


def _refuse(message: str) -> typer.Exit:
    typer.echo(message, err=True)
    return typer.Exit(1)


@app.command()
def serve(
    ctx: typer.Context,
    allow: Annotated[list[str] | None, _ALLOW] = None,
    root: Annotated[Path | None, _ROOT] = None,
) -> None:
    """Run git fetch or push for SSH_ORIGINAL_COMMAND (the forced command of a worker key)."""
    try:
        names = logic.parse_allow(allow)
    except logic.Refused as refused:
        raise _refuse(f"torca repos serve: refused: {refused}") from None
    if root is None:
        root = paths.data_dir(load_config(options(ctx).config).bridge.data_dir) / "repos"
    code = logic.serve(os.environ.get("SSH_ORIGINAL_COMMAND"), root.expanduser(), names)
    raise typer.Exit(code)


@app.command()
def authorize(
    key_file: Annotated[
        Path | None,
        typer.Option("--key-file", metavar="FILE", help="The worker's public key file (.pub)."),
    ] = None,
    key: Annotated[
        str | None,
        typer.Option("--key", metavar="KEY", help='The public key itself, "ssh-ed25519 AAAA…".'),
    ] = None,
    allow: Annotated[list[str] | None, _ALLOW] = None,
    root: Annotated[Path | None, _ROOT] = None,
) -> None:
    """Print the authorized_keys line that limits a worker key to git on torca repos."""
    if (key_file is None) == (key is None):
        raise _refuse("error: give exactly one of --key-file and --key")
    try:
        text = logic.read_key_file(key_file.expanduser()) if key_file else (key or "")
        line = logic.authorized_keys_line(_executable(), text, logic.parse_allow(allow), root)
    except logic.Refused as refused:
        raise _refuse(f"error: {refused}") from None
    typer.echo(line)


def _executable() -> str:
    """The absolute path of the ``torca`` command."""
    found = shutil.which("torca")
    return os.path.abspath(found) if found else str(Path(sys.argv[0]).resolve())
