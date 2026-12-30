"""``torca merger``: see what the merger does and why a pull request waits, and stop it at once
(``docs/merger.md``). The logic is in :mod:`torca.control.merger`; this module only reads the
arguments and prints."""

from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Annotated

import typer
from pydantic import BaseModel

from torca.cli.common import emit_json, options
from torca.config.load import load_config
from torca.config.schema import TorcaConfig
from torca.control import ControlError, NotFound
from torca.control import merger as control
from torca.forges import strip_control
from torca.merger_model import EntryState
from torca.model import ItemState
from torca.redact import redact
from torca.store import Store

if TYPE_CHECKING:
    from torca.core.reconcile import ReconcileDeps

app = typer.Typer(no_args_is_help=True, help="See, pause and run the merger.")

JsonOption = Annotated[bool, typer.Option("--json", help="Print JSON.")]
ProjectArg = Annotated[str | None, typer.Argument(metavar="[PROJECT]", help="One project only.")]
RefArg = Annotated[
    str, typer.Argument(metavar="PR", help="PROJECT#NUMBER or the pull request's address.")
]


def bridge_deps(config: TorcaConfig, store: Store) -> ReconcileDeps:
    """The Bridge's services for ``torca merger pass`` (as the reconcile flow builds them)."""
    from torca import paths, prefect_io
    from torca.codestore import CodeStore
    from torca.core.reconcile import ReconcileDeps
    from torca.trackers.tickets import TicketsTracker, tracker_name

    bridge = config.bridge
    return ReconcileDeps(
        config=config,
        tracker=TicketsTracker(tracker_name(config), store=store, torca_config=config),
        store=store,
        prefect=prefect_io,
        code_store=CodeStore(
            paths.repos_dir(bridge.data_dir, config.repos.path),
            installation=control.installation_of(config),
        ),
    )


deps_factory: Callable[[TorcaConfig, Store], ReconcileDeps] = bridge_deps
"""Builds the services of ``torca merger pass``; tests replace it."""


def _open(ctx: typer.Context) -> tuple[TorcaConfig, Store]:
    config = load_config(options(ctx).config)
    return config, Store.in_data_dir(config.bridge.data_dir)


def _now(store: Store) -> datetime:
    return store.clock()


def _json(ctx: typer.Context, flag: bool) -> bool:
    return flag or options(ctx).json_output


@contextlib.contextmanager
def _errors() -> Iterator[None]:
    """A refusal is exit 1 with its message; not found stays exit 6, a bad PR usage (2)."""
    try:
        yield
    except NotFound:
        raise
    except ControlError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None
    except ValueError as error:
        raise typer.BadParameter(str(error), param_hint="PR") from None


def _out(ctx: typer.Context, flag: bool, view: BaseModel, text: Callable[[], str]) -> None:
    if _json(ctx, flag):
        emit_json(view)
    elif not options(ctx).quiet:
        typer.echo(strip_control(text()))


def _age(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 86400}d{seconds % 86400 // 3600}h"


def _table(rows: Sequence[Sequence[str]]) -> str:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    return "\n".join(
        "  ".join(f"{cell:<{w}}" for cell, w in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def _short(sha: str | None) -> str:
    return sha[:7] if sha else "-"


def _when(at: datetime | None) -> str:
    return "-" if at is None else at.isoformat(timespec="seconds")


# ----------------------------------------------------------------------------------- render


def render_status(view: control.MergerStatusView) -> str:
    if not view.lanes:
        return "merger: no project has it on"
    parts: list[str] = []
    for lane in view.lanes:
        parts.append(lane.line)
        if lane.paused:
            reason = f": {lane.pause_reason}" if lane.pause_reason else ""
            parts.append(f"  paused since {_when(lane.paused_at)} by {lane.paused_by}{reason}")
        if lane.running is not None:
            run = lane.running
            parts.append(f"  test run {run.id}: {run.kind} of {_short(run.sha)}, {run.state}")
        if lane.api_remaining is not None:
            limit = "-" if lane.api_limit is None else str(lane.api_limit)
            parts.append(
                f"  GitHub calls left: {lane.api_remaining} of {limit},"
                f" until {_when(lane.api_resets_at)}"
            )
        parts += [_cause_status(cause) for cause in lane.causes]
        parts += [f"  {number}" for number in lane.numbers]
    return "\n".join(parts)


def _cause_status(cause: control.CauseLine) -> str:
    if cause.state == "needs_you":
        why = f": {cause.needs_you_reason}" if cause.needs_you_reason else ""
        return (
            f"  cause {cause.id} needs you{why}. Next: {cause.next[0]} (one more fix attempt)"
            f" or {cause.next[1]} (dealt with by hand); torca merger cause {cause.id} shows it"
        )
    ticket = "" if cause.fix_ticket_id is None else f", fix ticket {cause.fix_ticket_id}"
    return (
        f"  cause {cause.id}: {cause.state}, attempt {cause.attempts}{ticket}"
        f" ({' or '.join(cause.next)})"
    )


def _pr(project: str, number: int, kind: str) -> str:
    return f"{project}#{number}" + (" (fix)" if kind == "fix" else "")


def _entries(lines: Sequence[control.EntryLine]) -> str:
    if not lines:
        return "no pull requests"
    rows = [("PR", "TICKET", "STATE", "AGE", "TITLE", "WHY")]
    rows += [
        (
            _pr(e.project, e.pr_number, e.kind),
            "-" if e.ticket_id is None else str(e.ticket_id),
            e.state,
            _age(e.age_s),
            e.title[:40],
            e.why,
        )
        for e in lines
    ]
    return _table(rows)


def render_entry(view: control.EntryDetail) -> str:
    lines = [
        f"{view.project}#{view.pr_number}  {view.title}",
        f"  address: {view.pr_url}",
        f"  state:   {view.label}",
        f"  why:     {view.why}",
        f"  kind:    {view.kind}"
        + (" (a fix pull request of the merger)" if view.kind == "fix" else "")
        + ("" if view.ticket_id is None else f", ticket {view.ticket_id}")
        + ("" if view.cause_id is None else f", cause {view.cause_id}"),
        f"  branch:  {view.head_branch} at {_short(view.head_sha)} into {view.base}",
        f"  seen:    {_when(view.first_seen_at)}",
    ]
    if view.held_by:
        lines.append(f"  held:    by {view.held_by} since {_when(view.held_at)}")
    if view.release_command:
        lines.append(f"  release: {view.release_command}")
    if view.paths_released_sha:
        lines.append(
            f"  paths:   released for {_short(view.paths_released_sha)} by"
            f" {view.paths_released_by} at {_when(view.paths_released_at)}"
        )
    if view.merged_at:
        lines.append(f"  merged:  {_when(view.merged_at)} as {_short(view.merge_sha)}")
    if view.proof is None:
        lines.append("  proof:   none")
    else:
        p = view.proof
        lines.append(
            f"  proof:   {p.passed} tests passed on {_short(p.commit)} at {_when(p.at)}"
            f" ({p.job_key})"
        )
    lines.append("  history:")
    for h in view.history:
        move = (
            f" {h.from_state or 'new'} → {h.state}" if h.state and h.from_state != h.state else ""
        )
        reason = f": {h.reason}" if h.reason else ""
        lines.append(f"    {_when(h.at)}  {h.what}{move}{reason}")
    return "\n".join(lines)


def _runs(view: control.RunsView) -> str:
    if not view.runs:
        return "no test runs"
    rows = [("ID", "PROJECT", "KIND", "COMMIT", "STATE", "TRIES", "QUEUED", "FINISHED")]
    rows += [
        (
            str(r.id),
            r.project,
            r.kind,
            _short(r.sha),
            r.state,
            str(r.tries),
            _when(r.queued_at),
            _when(r.finished_at),
        )
        for r in view.runs
    ]
    return _table(rows)


def render_run(view: control.RunDetail) -> str:
    lines = [
        f"test run {view.id}: {view.kind} of {view.project} at {_short(view.sha)}, {view.state}",
        f"  tries {view.tries}, covers {view.covers} merged pull requests",
        f"  queued {_when(view.queued_at)}, started {_when(view.started_at)},"
        f" finished {_when(view.finished_at)}",
    ]
    if view.failing:
        lines.append("  failing:")
        lines += [f"    {name}" for name in view.failing]
    if view.output_tail:
        lines.append("  output (end):")
        lines += [f"    {line}" for line in view.output_tail.splitlines()]
    return "\n".join(lines)


def render_pass(view: control.PassView) -> str:
    if not view.projects:
        return "merger: no project has it on"
    head = "dry run: nothing was written" if view.dry_run else "merger pass"
    lines = [f"{head} ({', '.join(view.projects)})"]
    lines += [f"  {'would: ' if view.dry_run else ''}{a}" for a in view.actions] or [
        "  nothing to do"
    ]
    lines += [f"  notice{' (not sent)' if view.dry_run else ''}: {n}" for n in view.notices]
    lines += [f"  skipped: {s}" for s in view.skipped]
    return "\n".join(lines)


def _causes(view: control.CausesView) -> str:
    if not view.causes:
        return "no causes"
    rows = [("ID", "PROJECT", "STATE", "FAILING", "ATTEMPTS", "FIX TICKET", "SINCE")]
    rows += [
        (
            str(c.id),
            c.project,
            c.state if c.closed_as is None else f"{c.state} ({c.closed_as})",
            c.failing[:50],
            str(c.attempts),
            "-" if c.fix_ticket_id is None else str(c.fix_ticket_id),
            _when(c.since),
        )
        for c in view.causes
    ]
    return _table(rows)


def render_cause(view: control.CauseDetail) -> str:
    state = view.state if view.closed_as is None else f"{view.state} ({view.closed_as})"
    lines = [
        f"cause {view.id} of {view.project}: {state}",
        f"  failing:  {view.failing}",
        f"  since:    {_when(view.since)}"
        + ("" if view.closed_at is None else f", closed {_when(view.closed_at)}"),
        f"  attempts: {view.attempts}",
        f"  commits:  green {_short(view.green_sha)}, red {_short(view.red_sha)}"
        + ("" if view.culprit_sha is None else f", culprit {_short(view.culprit_sha)}"),
    ]
    if view.needs_you_reason:
        lines.append(f"  needs you: {view.needs_you_reason}")
    if view.fix_ticket is None:
        lines.append("  fix ticket: none")
    else:
        t = view.fix_ticket
        lines.append(f"  fix ticket: {t.id} ({t.state}) {t.title}")
    lines.append("  merged in the range:" if view.pulls else "  merged in the range: none")
    for p in view.pulls:
        ticket = "" if p.ticket_id is None else f", ticket {p.ticket_id}"
        lines.append(f"    {_pr(view.project, p.pr_number, p.kind)}  {p.state}{ticket}  {p.title}")
        lines += [f"      {name}" for name in p.files]
    lines.append("  runs:" if view.runs else "  runs: none")
    lines += [
        f"    {r.id}  {r.kind} of {_short(r.sha)}, {r.state} at {_when(r.finished_at)}"
        for r in view.runs
    ]
    if view.next:
        lines.append(f"  next:     {' or '.join(view.next)}")
    return "\n".join(lines)


_ENDED = (ItemState.DONE.value, ItemState.CANCELLED.value)
"""Ticket states in which nothing more happens."""


def _cause_change(what: str, view: control.CauseChange) -> str:
    c = view.cause
    if not view.changed:
        return f"cause {c.id} was closed already ({c.closed_as or '-'} at {_when(c.closed_at)})"
    if what == "retry":
        return (
            f"cause {c.id}: fix attempt {c.attempts}, ticket {c.fix_ticket_id}; the head of"
            f" {c.project} is tested again"
        )
    text = f"cause {c.id}: closed by a person; the head of {c.project} is tested again"
    ticket = view.fix_ticket
    if ticket is not None and ticket.state not in _ENDED:
        text += f"\nits fix ticket {ticket.id} ({ticket.state}) goes on: closing does not stop it"
    return text


# --------------------------------------------------------------------------------- commands


@app.command("status")
def status_cmd(
    ctx: typer.Context, project: ProjectArg = None, json_output: JsonOption = False
) -> None:
    """Each lane: state, pause, head and last green commit, pull requests, the running test."""
    config, store = _open(ctx)
    with _errors():
        view = control.status(config, store, project, now=_now(store))
    _out(ctx, json_output, view, lambda: render_status(view))


@app.command("list")
def list_cmd(
    ctx: typer.Context,
    project: ProjectArg = None,
    state: Annotated[
        list[EntryState] | None,
        typer.Option("--state", metavar="S", help="Only pull requests in this state (repeat)."),
    ] = None,
    json_output: JsonOption = False,
) -> None:
    """The pull requests the merger follows, with why each one waits."""
    config, store = _open(ctx)
    with _errors():
        view = control.list_entries(config, store, project, states=state, now=_now(store))
    _out(ctx, json_output, view, lambda: _entries(view.entries))


@app.command("show")
def show_cmd(ctx: typer.Context, ref: RefArg, json_output: JsonOption = False) -> None:
    """One pull request with its proof and history."""
    config, store = _open(ctx)
    with _errors():
        view = control.show(config, store, ref, now=_now(store))
    _out(ctx, json_output, view, lambda: render_entry(view))


@app.command("runs")
def runs_cmd(
    ctx: typer.Context,
    project: ProjectArg = None,
    limit: Annotated[int, typer.Option("--limit", min=1, help="Most runs shown.")] = 20,
    json_output: JsonOption = False,
) -> None:
    """The test runs, newest first."""
    config, store = _open(ctx)
    with _errors():
        view = control.list_runs(config, store, project, limit=limit)
    _out(ctx, json_output, view, lambda: _runs(view))


@app.command("run")
def run_cmd(
    ctx: typer.Context,
    run_id: Annotated[int, typer.Argument(metavar="ID", help="The run's id.")],
    json_output: JsonOption = False,
) -> None:
    """One test run with its failing tests and the end of its output."""
    _config, store = _open(ctx)
    with _errors():
        view = control.show_run(store, run_id)
    _out(ctx, json_output, view, lambda: render_run(view))


@app.command("pause")
def pause_cmd(
    ctx: typer.Context,
    project: ProjectArg = None,
    reason: Annotated[str, typer.Option("--reason", metavar="TEXT", help="Why.")] = "",
    json_output: JsonOption = False,
) -> None:
    """Stop merging (one project, or all). Tickets keep being built; a running test finishes."""
    config, store = _open(ctx)
    with _errors():
        view = control.pause_lanes(config, store, project, reason=reason, now=_now(store))
    _out(ctx, json_output, view, lambda: _changed("paused", view))


@app.command("resume")
def resume_cmd(
    ctx: typer.Context, project: ProjectArg = None, json_output: JsonOption = False
) -> None:
    """Merge again (one project, or every paused one); the next pass carries on."""
    config, store = _open(ctx)
    with _errors():
        view = control.resume_lanes(config, store, project, now=_now(store))
    _out(ctx, json_output, view, lambda: _changed("resumed", view))


def _changed(what: str, view: control.MergerStatusView) -> str:
    if not view.lanes:
        return f"{what}: nothing"
    return "\n".join(f"{what}: {lane.project}" for lane in view.lanes)


@app.command("hold")
def hold_cmd(ctx: typer.Context, ref: RefArg, json_output: JsonOption = False) -> None:
    """Keep one pull request out of the merges without stopping the lane."""
    config, store = _open(ctx)
    with _errors():
        view = control.hold_ref(config, store, ref, now=_now(store))
    _out(ctx, json_output, view, lambda: f"{view.project}#{view.pr_number}: {view.label}")


@app.command("release")
def release_cmd(
    ctx: typer.Context,
    ref: RefArg,
    head: Annotated[
        str | None,
        typer.Option(
            "--head",
            metavar="SHA",
            help="The head commit you looked at; needed when it waits because of hold_paths.",
        ),
    ] = None,
    json_output: JsonOption = False,
) -> None:
    """Let a held pull request be merged again (the next pass judges it).

    One that waits because of the files it changes (hold_paths) is let go for the commit in
    --head only; `torca merger show` prints the exact command."""
    config, store = _open(ctx)
    with _errors():
        view = control.release_ref(config, store, ref, now=_now(store), head=head)
    _out(ctx, json_output, view, lambda: f"{view.project}#{view.pr_number}: {view.label}")


@app.command("test")
def head_test_cmd(
    ctx: typer.Context,
    project: Annotated[str, typer.Argument(metavar="PROJECT")],
    json_output: JsonOption = False,
) -> None:
    """Test the head of the project's base branch now; the next pass starts the run."""
    config, store = _open(ctx)
    with _errors():
        view = control.test_project(config, store, project)
    _out(
        ctx,
        json_output,
        view,
        lambda: f"test run {view.id}: {view.kind} of {_short(view.sha)}, {view.state}",
    )


@app.command("pass")
def pass_cmd(
    ctx: typer.Context,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run", help="Tell what it would do; it reads the forge, writes nothing."
        ),
    ] = False,
    json_output: JsonOption = False,
) -> None:
    """Run one merger pass now."""
    config, store = _open(ctx)
    with _errors():
        view = control.run_pass(deps_factory(config, store), dry_run=dry_run)
    _out(ctx, json_output, view, lambda: render_pass(view))
    if view.skipped:
        raise typer.Exit(1)


CauseArg = Annotated[int, typer.Argument(metavar="ID", help="The cause's id.")]


@app.command("causes")
def causes_cmd(
    ctx: typer.Context,
    project: ProjectArg = None,
    all_causes: Annotated[
        bool, typer.Option("--all", help=f"Also the newest {control.CLOSED_LISTED} closed ones.")
    ] = False,
    json_output: JsonOption = False,
) -> None:
    """What broke the base branch: the open causes."""
    config, store = _open(ctx)
    with _errors():
        view = control.list_causes(config, store, project, closed=all_causes)
    _out(ctx, json_output, view, lambda: _causes(view))


@app.command("cause")
def cause_cmd(ctx: typer.Context, cause_id: CauseArg, json_output: JsonOption = False) -> None:
    """One cause: its commits, the pull requests merged in the range, its runs and fix ticket."""
    _config, store = _open(ctx)
    with _errors():
        view = control.show_cause(store, cause_id)
    _out(ctx, json_output, view, lambda: render_cause(view))


@app.command("retry")
def retry_cmd(ctx: typer.Context, cause_id: CauseArg, json_output: JsonOption = False) -> None:
    """One more fix attempt of a cause that needs a person; the head is tested again."""
    config, store = _open(ctx)
    with _errors():
        view = control.retry_cause(config, store, cause_id)
    _out(ctx, json_output, view, lambda: _cause_change("retry", view))


@app.command("close")
def close_cmd(
    ctx: typer.Context,
    cause_id: CauseArg,
    reason: Annotated[str, typer.Option("--reason", metavar="TEXT", help="Why.")] = "",
    json_output: JsonOption = False,
) -> None:
    """Close a cause a person dealt with; the head is tested again.

    Its fix ticket is left as it is."""
    _config, store = _open(ctx)
    with _errors():
        view = control.close_cause(store, cause_id, reason=reason)
    _out(ctx, json_output, view, lambda: _cause_change("close", view))
