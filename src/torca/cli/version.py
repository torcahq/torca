"""``torca version``: the same line as ``torca --version``."""

import typer

from torca.cli.common import print_version

app = typer.Typer()


@app.callback(invoke_without_command=True, subcommand_metavar="")
def version() -> None:
    """Print the version and exit."""
    print_version()
