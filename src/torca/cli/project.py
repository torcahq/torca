"""``torca project``: a project's queue, share and limit (docs/ticket-queues.md)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from typing import Annotated

import typer

from torca import project_store
from torca.cli.common import CliOptions, emit_json, options
from torca.control import projects as control
from torca.control.queues import QueueError
from torca.redact import redact

app = typer.Typer(
    help="Projects and their ticket queue (the queue decides share and limit: torca queue set).",
    no_args_is_help=True,
)

ALIAS_NOTE = "note: `torca project` is now `torca repo`; the alias stays for this release"


JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]
ProjectArg = Annotated[str, typer.Argument(metavar="PROJECT", help="A project of torca.toml.")]
_RESET = {
    "weight": "weight",
    "max-running": "max_running",
    "queue": "queue",
}  # the first two are refused


@contextlib.contextmanager
def _failures() -> Iterator[None]:
    try:
        yield
    except QueueError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _config(chosen: CliOptions) -> str | None:
    return None if chosen.config is None else str(chosen.config)


def _clean(text: str) -> str:
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def _limit(value: int | None) -> str:
    return "-" if value is None else str(value)


def _table(rows: Sequence[tuple[str, ...]]) -> None:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        typer.echo("  ".join(f"{c:<{w}}" for c, w in zip(row, widths, strict=True)).rstrip())


@app.command("list", help="List the projects with their queue (* = set, not by route).")
def list_command(ctx: typer.Context, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    if not chosen.quiet and not (json_output or chosen.json_output):
        typer.echo(ALIAS_NOTE, err=True)
    with _failures():
        view = control.list_projects(_config(chosen))
    if json_output or chosen.json_output:
        emit_json(view)
        return
    rows = [("NAME", "QUEUE", "RUNNING", "READY", "HELD")]
    rows += [
        (
            _clean(p.name),
            _clean(p.queue_name or "-") + ("*" if p.queue_set else ""),
            str(p.running),
            str(p.ready),
            str(p.held),
        )
        for p in view.projects
    ]
    _table(rows)
    if not chosen.quiet:
        typer.echo(view.note)


@app.command("show", help="Show one project: its queue, its tickets and its history.")
def show_command(ctx: typer.Context, project: ProjectArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    if not chosen.quiet and not (json_output or chosen.json_output):
        typer.echo(ALIAS_NOTE, err=True)
    with _failures():
        view = control.show_project(_config(chosen), project)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    p = view.project
    queue = "-" if p.queue is None else f"{_clean(p.queue_name or '')} ({p.queue})"
    lines = [
        ("name", _clean(p.name)),
        ("queue", queue + (" (set)" if p.queue_set else " (by route)")),
        ("tickets", f"{p.running} running, {p.ready} ready, {p.held} held"),
    ]
    for label, value in lines:
        typer.echo(f"{label + ':':<13}{value}")
    for e in view.events:
        typer.echo(
            f"  {e.ts.isoformat(timespec='seconds')} {e.what} by {_clean(e.actor)}: "
            f"{_clean(str(e.old))} -> {_clean(str(e.new))}"
        )
    typer.echo(view.note)


def _max_running(value: str | None) -> int | project_store.Keep | None:
    if value is None:
        return project_store.KEEP
    try:
        return project_store.parse_max_running(value)
    except project_store.ProjectSettingError as error:
        raise typer.BadParameter(str(error), param_hint="--max-running") from None


def _weight(value: int | None) -> int | project_store.Keep:
    if value is None:
        return project_store.KEEP
    try:
        return project_store.check_weight(value)
    except project_store.ProjectSettingError as error:
        raise typer.BadParameter(str(error), param_hint="--weight") from None


def _resets(values: list[str] | None) -> list[str]:
    out: list[str] = []
    for value in values or []:
        if value not in _RESET:
            raise typer.BadParameter(
                f"expected one of {', '.join(_RESET)}, not {value!r}", param_hint="--reset"
            )
        out.append(_RESET[value])
    return out


@app.command("set", help="Set a project's queue; --reset queue goes back to its route's.")
def set_command(
    ctx: typer.Context,
    project: ProjectArg,
    queue: Annotated[
        str | None,
        typer.Option("--queue", metavar="Q", help="Same as `torca queue assign Q --project P`."),
    ] = None,
    weight: Annotated[
        int | None,
        typer.Option("--weight", metavar="N", help="Refused: use `torca queue set --weight`."),
    ] = None,
    max_running: Annotated[
        str | None,
        typer.Option(
            "--max-running", metavar="N|none", help="Refused: use `torca queue set --max-running`."
        ),
    ] = None,
    reset: Annotated[
        list[str] | None,
        typer.Option(
            "--reset",
            metavar="queue",
            help="Forget the queue set: the route decides again. Repeatable.",
        ),
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    resets = _resets(reset)
    if queue is None and weight is None and max_running is None and not resets:
        raise typer.BadParameter("give --queue or --reset queue")
    with _failures():
        view = control.set_project(
            _config(chosen),
            project,
            queue=queue,
            weight=_weight(weight),
            max_running=_max_running(max_running),
            reset=resets,
        )
    if json_output or chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    p = view.project
    if view.old_name is not None and view.old_name not in (p.queue, p.queue_name):
        typer.echo(f"note: {view.old_name} is now called {p.queue_name}", err=True)
    if not view.changed:
        typer.echo(f"project {_clean(p.name)}: no change")
        return
    typer.echo(f"project {_clean(p.name)}: queue {_clean(p.queue_name or '-')}")
