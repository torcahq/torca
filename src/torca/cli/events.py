"""``torca events``: read the history out of the Bridge store."""

import json
import re
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import Annotated

import typer

from torca.cli.common import options
from torca.control import events as control
from torca.redact import redact
from torca.store import StoreError

app = typer.Typer(help="Read the event history.", no_args_is_help=True)


def _since(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        if days := re.fullmatch(r"([0-9]+)d", value):
            return datetime.now(UTC) - timedelta(days=int(days[1]))
        when = datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        raise typer.BadParameter(
            f"--since takes days such as 7d or an ISO 8601 time, not {value!r}"
        ) from None
    return when if when.tzinfo is not None else when.replace(tzinfo=UTC)


@app.command()
def export(
    ctx: typer.Context,
    since: Annotated[
        str | None,
        typer.Option(metavar="7d|TS", help="Only events since then (ISO times: UTC by default)."),
    ] = None,
    ticket: Annotated[
        int | None,
        typer.Option(metavar="ID", min=1, max=2**63 - 1, help="Only events of this ticket."),
    ] = None,
    kind: Annotated[
        str | None,
        typer.Option(metavar="K", help="Only this event type or ticket event kind."),
    ] = None,
    actor: Annotated[
        str | None,
        typer.Option(
            metavar="A",
            help="Only rows whose source or ticket creator is A; A ending in ':' is a prefix.",
        ),
    ] = None,
) -> None:
    """Print the events and ticket histories as JSON lines, oldest first."""
    try:
        view = control.export(
            options(ctx).config, since=_since(since), ticket=ticket, kind=kind, actor=actor
        )
    except (StoreError, sqlite3.Error, OSError) as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    for event in view.events:
        typer.echo(json.dumps(event.model_dump(mode="json")))
