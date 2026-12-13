"""Entry point of the ``torca`` command. A placeholder: there are no commands yet."""

import typer

app = typer.Typer(no_args_is_help=True)


@app.callback()
def main() -> None:
    """Ticket orchestration for AI coding agents."""
