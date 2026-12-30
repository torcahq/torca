"""``torca queue``: ticket queues that people make, name and change (docs/ticket-queues.md)."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from typing import Annotated

import typer

from torca import queues as rules
from torca.bases import check_base
from torca.cli.common import CliOptions, emit_json, options
from torca.control import queues as control
from torca.machines import MachinesError, format_machines, parse_machines
from torca.redact import redact

app = typer.Typer(
    help="Ticket queues: named lines of ready tickets (not Prefect's work queues).",
    no_args_is_help=True,
)

JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]
QueueArg = Annotated[str, typer.Argument(metavar="QUEUE", help="A name, an old name or an id.")]
PriorityOpt = Annotated[
    str | None, typer.Option("--priority", metavar="P", help="high, normal or low.")
]
WeightOpt = Annotated[
    int | None,
    typer.Option("--weight", metavar="N", help="Share against other queues (1 or more)."),
]
MaxRunningOpt = Annotated[
    str | None,
    typer.Option("--max-running", metavar="N|none", help="Most tickets running at once."),
]
DefaultOpt = Annotated[bool, typer.Option("--default", help="Make it the default queue.")]
MachinesOpt = Annotated[
    str | None,
    typer.Option(
        "--machines",
        metavar="any|host:H,label:L,...",
        help="The machines it may use: any, or hosts and labels (a host matches by either).",
    ),
]
BaseOpt = Annotated[
    str | None,
    typer.Option(
        "--base",
        metavar="BRANCH|none",
        help="The base branch of its tickets that name none; 'none' clears it.",
    ),
]


def _base(value: str | None) -> str | None:
    """``"keep"`` when not given, ``None`` for ``none``, else the branch."""
    if value is None:
        return "keep"
    if value == "none":
        return None
    try:
        return check_base(value)
    except ValueError as error:
        raise typer.BadParameter(str(error), param_hint="--base") from None


def _machines(value: str | None) -> tuple[str, ...] | str | None:
    """``"keep"`` when not given, ``None`` for ``any``, else the selectors."""
    if value is None:
        return "keep"
    try:
        return parse_machines(value)
    except MachinesError as error:
        raise typer.BadParameter(str(error), param_hint="--machines") from None


@contextlib.contextmanager
def _failures() -> Iterator[None]:
    try:
        yield
    except control.QueueError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _config(chosen: CliOptions) -> str | None:
    return None if chosen.config is None else str(chosen.config)


def _clean(text: str) -> str:
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def _priority(value: str | None) -> str | None:
    if value is not None and value not in rules.PRIORITIES:
        raise typer.BadParameter(
            f"expected one of {', '.join(rules.PRIORITIES)}", param_hint="--priority"
        )
    return value


def _max_running(value: str | None) -> int | str | None:
    if value is None:
        return "keep"
    try:
        return rules.parse_max_running(value)
    except rules.QueueRuleError as error:
        raise typer.BadParameter(str(error), param_hint="--max-running") from None


def _limit(value: int | None) -> str:
    return "-" if value is None else str(value)


def _notice(old_name: str | None, view: control.QueueView, chosen: CliOptions) -> None:
    if old_name is not None and old_name != view.name and old_name != view.id:
        typer.echo(f"note: {old_name} is now called {view.name}", err=True)


def _table(rows: Sequence[tuple[str, ...]]) -> None:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        typer.echo("  ".join(f"{c:<{w}}" for c, w in zip(row, widths, strict=True)).rstrip())


def _report(chosen: CliOptions, json_output: bool, view: control.QueueChangeView) -> None:
    _notice(view.old_name, view.queue, chosen)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    q = view.queue
    if not view.changed:
        typer.echo(f"queue {q.name} ({q.id}): no change")
        return
    text = {
        "add": "made",
        "set": "changed",
        "rename": "renamed",
        "rm": "deleted",
        "restore": "restored",
        "assign": "assigned",
        "close": "closed",
        "reopen": "reopened",
    }[view.action]
    typer.echo(f"queue {q.name} ({q.id}): {text}")
    for key, values in sorted(view.detail.items()):
        if isinstance(values, list) and values:
            typer.echo(f"  {key}: {', '.join(_clean(str(v)) for v in values)}")


@app.command("list", help="List the open queues (--all: the closed ones too).")
def list_command(
    ctx: typer.Context,
    json_output: JsonFlag = False,
    all_queues: Annotated[
        bool, typer.Option("--all", help="Also the queues that are closed, marked 'closed'.")
    ] = False,
) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.list_queues(_config(chosen), all_queues=all_queues)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    rows = [
        ("NAME", "PRIORITY", "SHARE", "LIMIT", "MACHINES", "PROJECTS", "RUNNING", "READY", "HELD")
    ]
    rows += [
        (
            q.name + (" (default)" if q.default else "") + (" (closed)" if q.closed_at else ""),
            q.priority,
            "-" if q.closed_at else f"{q.share_pct:g}%",
            _limit(q.max_running),
            _clean(format_machines(q.machines)),
            _clean(", ".join(q.projects)) or "-",
            str(q.running),
            str(q.ready),
            str(q.held),
        )
        for q in view.queues
    ]
    _table(rows)
    if not chosen.quiet:
        typer.echo(f"rule: {view.rule}. {view.note}")


@app.command("show", help="Show one queue, its old names and its history.")
def show_command(ctx: typer.Context, queue: QueueArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.show_queue(_config(chosen), queue)
    _notice(view.old_name, view.queue, chosen)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    q = view.queue
    lines = [
        ("id", q.id),
        ("name", q.name + (" (default)" if q.default else "")),
        ("priority", q.priority),
        ("weight", f"{q.weight} ({q.share_pct:g}% share)"),
        ("max running", _limit(q.max_running)),
        ("route", q.route or "-"),
        ("made by", "a hand-over" if q.origin == "handover" else "a person"),
        ("machines", _clean(format_machines(q.machines))),
        ("base", _clean(q.base or "-")),
        ("projects", _clean(", ".join(q.projects)) or "-"),
        ("tickets", f"{q.running} running, {q.ready} ready, {q.held} held"),
        ("created", f"{q.created_at.isoformat(timespec='seconds')} by {_clean(q.created_by)}"),
        ("changed", f"{q.changed_at.isoformat(timespec='seconds')} by {_clean(q.changed_by)}"),
    ]
    if q.closed_at is not None:
        lines.append(("closed", q.closed_at.isoformat(timespec="seconds")))
    if q.deleted_at is not None:
        lines.append(("deleted", q.deleted_at.isoformat(timespec="seconds")))
    for name, until in view.aliases.items():
        lines.append(("old name", f"{name} (until {until.date()})"))
    for label, value in lines:
        typer.echo(f"{label + ':':<13}{value}")
    for e in view.events:
        typer.echo(
            f"  {e.ts.isoformat(timespec='seconds')} {e.what} by {_clean(e.actor)}: "
            f"{_clean(str(e.old))} -> {_clean(str(e.new))}"
        )
    typer.echo(view.note)


@app.command("add", help="Make a queue; without a name one is made up.")
def add_command(
    ctx: typer.Context,
    name: Annotated[str | None, typer.Argument(metavar="[NAME]")] = None,
    priority: PriorityOpt = None,
    weight: WeightOpt = None,
    max_running: MaxRunningOpt = None,
    default: DefaultOpt = False,
    machines: MachinesOpt = None,
    base: BaseOpt = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    limit = _max_running(max_running)
    bound = _machines(machines)
    branch = _base(base)
    with _failures():
        view = control.add_queue(
            _config(chosen),
            name,
            priority=_priority(priority) or "normal",
            weight=1 if weight is None else weight,
            max_running=None if limit == "keep" else limit,  # type: ignore[arg-type]
            default=default,
            machines=None if bound == "keep" else bound,
            base=None if branch == "keep" else branch,
        )
    _report(chosen, json_output, view)


@app.command("set", help="Change a queue's settings.")
def set_command(
    ctx: typer.Context,
    queue: QueueArg,
    priority: PriorityOpt = None,
    weight: WeightOpt = None,
    max_running: MaxRunningOpt = None,
    default: DefaultOpt = False,
    machines: MachinesOpt = None,
    base: BaseOpt = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    if (
        priority is None
        and weight is None
        and max_running is None
        and not default
        and machines is None
        and base is None
    ):
        raise typer.BadParameter(
            "give --priority, --weight, --max-running, --default, --machines or --base"
        )
    limit = _max_running(max_running)
    bound = _machines(machines)
    with _failures():
        view = control.set_queue(
            _config(chosen),
            queue,
            priority=_priority(priority),
            weight=weight,
            max_running=limit,  # type: ignore[arg-type]
            default=default,
            machines=bound,
            base=_base(base),
        )
    _report(chosen, json_output, view)


@app.command("rename", help="Rename a queue; the old name keeps working for 30 days.")
def rename_command(
    ctx: typer.Context,
    old: QueueArg,
    new: Annotated[str, typer.Argument(metavar="NEW")],
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.rename_queue(_config(chosen), old, new)
    _report(chosen, json_output, view)


@app.command("rm", help="Delete a queue; its projects and moved tickets go to the default queue.")
def rm_command(ctx: typer.Context, queue: QueueArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.delete_queue(_config(chosen), queue)
    _report(chosen, json_output, view)


@app.command(
    "close", help="Close a queue (not the default queue; none of its tickets may be unfinished)."
)
def close_command(ctx: typer.Context, queue: QueueArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.close_queue(_config(chosen), queue)
    _report(chosen, json_output, view)


@app.command("reopen", help="Open a closed queue again, with the settings it had.")
def reopen_command(ctx: typer.Context, queue: QueueArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.reopen_queue(_config(chosen), queue)
    _report(chosen, json_output, view)


@app.command("restore", help="Bring back a queue deleted in the last 7 days.")
def restore_command(ctx: typer.Context, queue: QueueArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.restore_queue(_config(chosen), queue)
    _report(chosen, json_output, view)


@app.command("assign", help="Put projects in a queue, or move held or ready tickets to it.")
def assign_command(
    ctx: typer.Context,
    queue: QueueArg,
    project: Annotated[
        list[str] | None, typer.Option("--project", metavar="P", help="A project (repeatable).")
    ] = None,
    ticket: Annotated[
        list[int] | None, typer.Option("--ticket", metavar="ID", help="A ticket id (repeatable).")
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    if not project and not ticket:
        raise typer.BadParameter("give --project or --ticket")
    with _failures():
        view = control.assign(_config(chosen), queue, projects=project or [], tickets=ticket or [])
    _report(chosen, json_output, view)
