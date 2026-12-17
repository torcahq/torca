"""``torca review``: the results waiting in torca repos."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.control import review as control
from torca.redact import redact

app = typer.Typer()


def _clean(text: str) -> str:
    """``text`` on one line, without characters that would drive the terminal."""
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def _block(text: str) -> str:
    """``text`` indented, without characters that would drive the terminal."""
    kept = "".join(c for c in text if c.isprintable() or c in "\n\t")
    return "\n".join(f"  {line}" for line in kept.strip("\n").splitlines())


def _behind(item: control.ReviewItem) -> str:
    return "?" if item.behind is None else str(item.behind)


def _print_list(view: control.ReviewListView) -> None:
    if not view.tickets:
        typer.echo("nothing is waiting for review")
    for t in view.tickets:
        typer.echo(f"#{t.id}  {_clean(t.title)}")
        typer.echo(
            f"  project: {_clean(t.project)}  branch: {_clean(t.branch or '-')}  "
            f"behind: {_behind(t)}  verify: {t.verify}  "
            f"PR: {_clean(t.pr_url or 'not promoted')}"
        )
        if t.problem:
            typer.echo(f"  problem: {_clean(t.problem)}")


def _print_detail(view: control.ReviewDetailView) -> None:
    typer.echo(f"#{view.id}  {_clean(view.title)}")
    rows = (
        ("project", view.project),
        ("branch", view.branch or "-"),
        ("base", view.base_branch),
        ("behind", _behind(view)),
        ("verify", view.verify),
        ("pull request", view.pr_url or "not promoted"),
        ("problem", view.problem),
    )
    for name, value in rows:
        if value is not None:
            typer.echo(f"{name}: {_clean(value)}")
    for flag in view.flags:
        typer.echo(f"flag: {_clean(flag)}")
    if view.diff_stat:
        typer.echo(f"diffstat:\n{_block(view.diff_stat)}")
    if view.summary:
        typer.echo(f"summary (untrusted text written by the agent):\n{_block(view.summary)}")


# Options may follow the ID, which a command group does not allow by default.
@app.callback(invoke_without_command=True, context_settings={"allow_interspersed_args": True})
def review(
    ctx: typer.Context,
    ticket_id: Annotated[
        int | None, typer.Argument(metavar="[ID]", help="The ticket's number.")
    ] = None,
    project: Annotated[
        str | None, typer.Option(metavar="P", help="List only this project.")
    ] = None,
    merged: Annotated[
        bool, typer.Option("--merged", help="You merged the branch: mark the ticket done.")
    ] = False,
    commit: Annotated[
        str | None,
        typer.Option(metavar="SHA", help="With --merged: check that this commit has the branch."),
    ] = None,
    reject: Annotated[
        bool, typer.Option("--reject", help="Reject the result: the ticket is blocked.")
    ] = False,
    note: Annotated[str | None, typer.Option(metavar="TEXT", help="With --reject: why.")] = None,
    requeue: Annotated[
        bool, typer.Option("--requeue", help="With --reject: queue the ticket again.")
    ] = False,
    json_output: Annotated[
        bool, typer.Option("--json", help="Print machine-readable JSON.")
    ] = False,
) -> None:
    """List the results waiting for review, show one, mark it merged or reject it."""
    if merged and reject:
        raise typer.BadParameter("--merged and --reject cannot be used together")
    if commit is not None and not merged:
        raise typer.BadParameter("--commit needs --merged")
    if (note is not None or requeue) and not reject:
        raise typer.BadParameter("--note and --requeue need --reject")
    if reject and not (note or "").strip():
        raise typer.BadParameter("--reject needs --note TEXT")
    if ticket_id is None and (merged or reject):
        raise typer.BadParameter("--merged and --reject need a ticket ID")
    if ticket_id is not None and project is not None:
        raise typer.BadParameter("--project is for the list: give no ID")

    chosen = options(ctx)
    as_json = json_output or chosen.json_output
    config = None if chosen.config is None else str(chosen.config)
    try:
        if ticket_id is None:
            listed = control.list_waiting(config, project)
            emit_json(listed) if as_json else _print_list(listed)
        elif merged or reject:
            done = (
                control.mark_merged(config, ticket_id, commit=commit)
                if merged
                else control.reject(config, ticket_id, note or "", requeue=requeue)
            )
            if as_json:
                emit_json(done)
            else:
                typer.echo(f"ticket {done.id} is {done.state.value}")
        else:
            shown = control.show(config, ticket_id)
            emit_json(shown) if as_json else _print_detail(shown)
    except control.ReviewError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
