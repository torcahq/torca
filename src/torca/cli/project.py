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
    help="Projects: their ticket queue, share (weight) and limit (max running).",
    no_args_is_help=True,
)

JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]
ProjectArg = Annotated[str, typer.Argument(metavar="PROJECT", help="A project of torca.toml.")]
_RESET = {"weight": "weight", "max-running": "max_running", "queue": "queue"}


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


def _mark(p: control.ProjectView, name: str) -> str:
    return "*" if name in p.stored else ""


@app.command("list", help="List the projects with the values in effect (* = set, not the file).")
def list_command(ctx: typer.Context, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.list_projects(_config(chosen))
    if json_output or chosen.json_output:
        emit_json(view)
        return
    rows = [("NAME", "QUEUE", "WEIGHT", "LIMIT", "RUNNING", "READY", "HELD")]
    rows += [
        (
            _clean(p.name),
            _clean(p.queue_name or "-") + ("*" if p.queue_set else ""),
            str(p.weight) + _mark(p, "weight"),
            _limit(p.max_running) + _mark(p, "max_running"),
            str(p.running),
            str(p.ready),
            str(p.held),
        )
        for p in view.projects
    ]
    _table(rows)
    if not chosen.quiet:
        typer.echo(view.note)


def _value(p: control.ProjectView, name: str, effect: int | None, file: int | None) -> str:
    stored = p.stored.get(name)
    if stored is None:
        return f"{_limit(effect)} (torca.toml)"
    when = stored.set_at.isoformat(timespec="seconds")
    return (
        f"{_limit(effect)} (set by {_clean(stored.set_by)} at {when}; torca.toml: {_limit(file)})"
    )


@app.command("show", help="Show one project: the values in effect, in the file, and who set them.")
def show_command(ctx: typer.Context, project: ProjectArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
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
        ("weight", _value(p, "weight", p.weight, p.file_weight)),
        ("max running", _value(p, "max_running", p.max_running, p.file_max_running)),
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


@app.command("set", help="Set a project's queue, weight or max running; --reset goes back.")
def set_command(
    ctx: typer.Context,
    project: ProjectArg,
    queue: Annotated[
        str | None,
        typer.Option("--queue", metavar="Q", help="Same as `torca queue assign Q --project P`."),
    ] = None,
    weight: Annotated[
        int | None,
        typer.Option("--weight", metavar="N", help="Share against other projects (1 or more)."),
    ] = None,
    max_running: Annotated[
        str | None,
        typer.Option(
            "--max-running", metavar="N|none", help="Most jobs running at once; none: no limit."
        ),
    ] = None,
    reset: Annotated[
        list[str] | None,
        typer.Option(
            "--reset",
            metavar="weight|max-running|queue",
            help="Take a set value away: torca.toml (or the route) decides again. Repeatable.",
        ),
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    resets = _resets(reset)
    if queue is None and weight is None and max_running is None and not resets:
        raise typer.BadParameter("give --queue, --weight, --max-running or --reset")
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
    typer.echo(
        f"project {_clean(p.name)}: queue {_clean(p.queue_name or '-')}, weight {p.weight}, "
        f"max running {_limit(p.max_running)}"
    )
