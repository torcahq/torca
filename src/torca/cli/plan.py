"""``torca plan``: what starts next, and where, as the last intake pass worked it out."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.control import forecast as control

app = typer.Typer()


def _clean(text: str) -> str:
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def about(eta_s: float | None) -> str:
    """When a ticket likely starts, marked ``~`` as it is a guess."""
    if eta_s is None:
        return "-"
    minutes = round(eta_s / 60)
    if minutes < 1:
        return "~now"
    if minutes < 60:
        return f"~{minutes} min"
    hours, rest = divmod(minutes, 60)
    return f"~{hours} h {rest} min" if rest else f"~{hours} h"


def render(view: control.ForecastView) -> str:
    """The forecast as text: the line, then the ready tickets not in it."""
    if view.at is None:
        return "no forecast yet: the Bridge has not run an intake pass"
    lines = [f"forecast of the intake pass at {view.at.isoformat(timespec='seconds')}"]
    if view.old:
        lines.append("the last pass could not work out a forecast; this one is older")
    if view.line:
        rows = [("POS", "TICKET", "PROJECT", "LIKELY HOST", "ABOUT WHEN")]
        rows += [
            (
                str(t.position),
                str(t.ticket_id),
                _clean(t.project) or "-",
                _clean(t.likely_host or "") or "-",
                about(t.eta_s),
            )
            for t in view.line
        ]
        widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
        lines += [
            "  ".join(f"{c:<{w}}" for c, w in zip(row, widths, strict=True)).rstrip()
            for row in rows
        ]
        hours = view.horizon_s / 3600
        lines.append(
            f"times from the pass are guesses (~); hosts too, as workers pull their runs; "
            f"looking {hours:g} h ahead"
        )
        if view.cut:
            lines.append(f"only the first {view.placed} tickets are shown")
    else:
        lines.append("nothing is expected to start in the next hours")
    if view.waiting:
        lines.append("")
        lines.append("not in line:")
        lines += [
            f"  {t.ticket_id}  {_clean(t.project) or '-'}  {_clean(t.reason or 'no reason stored')}"
            for t in view.waiting
        ]
    return "\n".join(lines)


@app.callback(invoke_without_command=True, subcommand_metavar="")
def plan(
    ctx: typer.Context,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """Show what starts next and on which machine, as the last intake pass forecast it."""
    chosen = options(ctx)
    view = control.forecast(chosen.config)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        typer.echo(render(view))
