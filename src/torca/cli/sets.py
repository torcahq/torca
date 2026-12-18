"""The commands that ``torca group`` and ``torca release`` share."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.cli.ticket import JsonFlag, _clean, _config, _failures
from torca.control import sets as control

#: Printed under every count, because the tracker may have more items than torca has tickets.
NOTE = "Counts only tickets torca has; the tracker they came from may have more."


def _progress(view: control.SetView) -> str:
    return f"{view.done} of {view.total} done"


def _cost(view: control.SetView) -> str:
    return "-" if view.cost_usd is None else f"${view.cost_usd:.2f}"


def make_app(kind: control.SetKind) -> typer.Typer:
    app = typer.Typer(help=f"Progress and cost per {kind} of tickets.", no_args_is_help=True)

    @app.command("list", help=f"List every {kind} that a ticket names, last changed first.")
    def list_command(
        ctx: typer.Context,
        project: Annotated[
            str | None, typer.Option(metavar="P", help="Count only tickets of this project.")
        ] = None,
        json_output: JsonFlag = False,
    ) -> None:
        chosen = options(ctx)
        with _failures():
            view = control.list_sets(_config(chosen), kind, project)
        if json_output or chosen.json_output:
            emit_json(view)
            return
        if not view.sets:
            typer.echo(f"no {kind}s; one appears when a ticket names it (ticket add --{kind} KEY)")
            return
        rows = [(kind.upper(), "PROGRESS", "CANCELLED", "COST", "OPEN PRS", "PROJECTS")]
        rows += [
            (
                _clean(s.key),
                _progress(s),
                str(s.cancelled),
                _cost(s),
                str(len(s.open_prs)),
                _clean(", ".join(s.projects)),
            )
            for s in view.sets
        ]
        widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
        for row in rows:
            cells = (f"{c:<{w}}" for c, w in zip(row, widths, strict=True))
            typer.echo("  ".join(cells).rstrip())
        typer.echo(NOTE)

    @app.command("show", help=f"Show one {kind} and its tickets.")
    def show_command(
        ctx: typer.Context,
        key: Annotated[str, typer.Argument(metavar="KEY", help=f"The {kind}'s name.")],
        json_output: JsonFlag = False,
    ) -> None:
        chosen = options(ctx)
        with _failures():
            view = control.show_set(_config(chosen), kind, key)
        if json_output or chosen.json_output:
            emit_json(view)
            return
        typer.echo(f"{kind} {_clean(view.key)}: {_progress(view)}")
        states = ", ".join(f"{n} {state}" for state, n in view.states.items())
        known = f" ({view.costed} of {view.total + view.cancelled} tickets have a cost)"
        typer.echo(f"tickets: {states}")
        typer.echo(f"cost: {_cost(view)}{known}")
        typer.echo(f"projects: {_clean(', '.join(view.projects))}")
        typer.echo(f"open pull requests: {_clean(' '.join(view.open_prs)) or 'none'}")
        for t in view.tickets:
            typer.echo(f"{t.id:>5}  {t.state.value:<9}  {_clean(t.project):<12}  {_clean(t.title)}")
        typer.echo(NOTE)

    return app
