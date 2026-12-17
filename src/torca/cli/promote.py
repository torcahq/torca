"""``torca promote``: push waiting results from torca repos to GitHub and open their PRs."""

from pathlib import Path
from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.control import PartialSuccess
from torca.control import promote as control
from torca.redact import redact

# A group (as every command module is) that still takes options after the ticket ids.
app = typer.Typer(context_settings={"allow_interspersed_args": True})


def _clean(text: str) -> str:
    """``text`` on one line, without characters that would drive the terminal."""
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def _line(row: control.PromoteRow) -> str:
    head = f"#{row.id}  {row.status}"
    if row.status in ("promoted", "reused") and row.pr_url:
        return f"{head}  {_clean(row.pr_url)}"
    return f"{head}  {_clean(row.reason or '')}".rstrip()


@app.callback(invoke_without_command=True, subcommand_metavar="")
def promote(
    ctx: typer.Context,
    ticket_ids: Annotated[
        list[int] | None, typer.Argument(metavar="ID", help="The tickets to promote.")
    ] = None,
    all_waiting: Annotated[
        bool,
        typer.Option(
            "--all", help="Every in_review ticket with a result branch and no pull request."
        ),
    ] = False,
    batch: Annotated[
        str | None,
        typer.Option(
            metavar="NAME", help="Every ticket of this story-file batch, as one pull request."
        ),
    ] = None,
    project: Annotated[
        str | None, typer.Option(metavar="P", help="Only tickets of this project.")
    ] = None,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Say what would be done; push and open nothing.")
    ] = False,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Push waiting results from torca repos to GitHub and open their pull requests."""
    if bool(ticket_ids) + all_waiting + (batch is not None) != 1:
        raise typer.BadParameter("give ticket IDs, --all or --batch")
    chosen = options(ctx)
    if batch is not None:
        _promote_batch(chosen.config, batch, project, dry_run, json_output or chosen.json_output)
        return
    try:
        view = control.promote_tickets(
            None if chosen.config is None else str(chosen.config),
            ticket_ids or (),
            all_waiting=all_waiting,
            project=project,
            dry_run=dry_run,
            source=control.cli_source(),
        )
    except control.PromoteFailed as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        for row in view.tickets:
            typer.echo(_line(row))
    statuses = [row.status for row in view.tickets]
    if view.token_rejected:
        raise control.TokenRejected(f"GitHub rejected the token; {control.TOKEN_HINT}")
    if "failed" in statuses:
        failed = statuses.count("failed")
        raise PartialSuccess(f"{failed} of {len(statuses)} ticket(s) failed")
    if all(status == "skipped" for status in statuses):
        raise control.NotPromotable("nothing to promote")


def _promote_batch(
    config: Path | None, batch: str, project: str | None, dry_run: bool, json_output: bool
) -> None:
    try:
        view = control.promote_batch_tickets(
            None if config is None else str(config),
            batch,
            project=project,
            dry_run=dry_run,
            source=control.cli_source(),
        )
    except control.PromoteFailed as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output:
        emit_json(view)
    elif view.pr_url:
        ids = " ".join(f"#{i}" for i in view.tickets)
        typer.echo(f"batch {_clean(view.batch)}  promoted  {_clean(view.pr_url)}  ({ids})")
    else:
        typer.echo(f"batch {_clean(view.batch)}  dry_run  {_clean(view.reason or '')}")
