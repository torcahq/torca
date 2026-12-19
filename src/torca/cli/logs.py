"""``torca logs``: a ticket's newest run log, once or followed (``--follow``)."""

from typing import Annotated

import typer

from torca.cli.common import options
from torca.cli.jobs import FollowFlag, JsonFlag, show_logs

app = typer.Typer(
    help="Print or follow a run's log.",
    invoke_without_command=True,
    context_settings={"allow_interspersed_args": True},  # so that `logs 7 --follow` works
)


@app.callback()
def logs(
    ctx: typer.Context,
    target: Annotated[
        str,
        typer.Argument(
            metavar="TICKET", help="A ticket's number (its newest run) or a run's job key."
        ),
    ],
    follow: FollowFlag = False,
    json_output: JsonFlag = False,
) -> None:
    """Print the log of a ticket's newest run, or follow it until the run has ended."""
    show_logs(options(ctx), target, json_output=json_output, follow=follow)
