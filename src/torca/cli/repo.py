"""``torca repo``: the repository profiles of torca.toml, and folding one into another."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from typing import Annotated

import typer

from torca.cli.common import CliOptions, emit_json, options
from torca.control import repos as control
from torca.control.queues import QueueError
from torca.redact import redact

app = typer.Typer(
    help="Repository profiles ([repos.<name>] in torca.toml): list, show, fold one into another.",
    no_args_is_help=True,
)

JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]
RepoArg = Annotated[str, typer.Argument(metavar="REPO", help="A repository profile of torca.toml.")]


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


def _table(rows: Sequence[tuple[str, ...]]) -> None:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for row in rows:
        typer.echo("  ".join(f"{c:<{w}}" for c, w in zip(row, widths, strict=True)).rstrip())


@app.command("list", help="List the repository profiles with their tickets running, ready, held.")
def list_command(ctx: typer.Context, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.list_repos(_config(chosen))
    if json_output or chosen.json_output:
        emit_json(view)
        return
    rows = [("NAME", "RUNNING", "READY", "HELD", "REPOSITORY")]
    rows += [
        (_clean(r.name), str(r.running), str(r.ready), str(r.held), _clean(r.address))
        for r in view.repos
    ]
    _table(rows)


@app.command("show", help="Show one repository profile and the tickets it holds.")
def show_command(ctx: typer.Context, repo: RepoArg, json_output: JsonFlag = False) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.show_repo(_config(chosen), repo)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    r = view.repo
    lines = [
        ("name", _clean(r.name)),
        ("repository", _clean(r.address)),
        ("publisher", _clean(r.publisher)),
        ("base", _clean(r.base_branch)),
        ("queue", "-" if view.queue is None else f"{_clean(view.queue_name or '')} ({view.queue})"),
        ("tickets", f"{r.running} running, {r.ready} ready, {r.held} held"),
    ]
    for label, value in lines:
        typer.echo(f"{label + ':':<13}{value}")


@app.command(
    "fold",
    help="Move the held and ready tickets of one profile into another profile of the same "
    "repository, and into a queue.",
)
def fold_command(
    ctx: typer.Context,
    old: Annotated[str, typer.Argument(metavar="OLD", help="The profile to empty.")],
    into: Annotated[
        str, typer.Option("--into", metavar="REPO", help="The profile that takes over.")
    ],
    queue: Annotated[str, typer.Option("--queue", metavar="Q", help="The queue they go to.")],
    base: Annotated[
        str | None, typer.Option("--base", metavar="BRANCH", help="Set this base on each ticket.")
    ] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Only list what would move.")] = False,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    with _failures():
        view = control.fold_repo(
            _config(chosen), old, into=into, queue=queue, base=base, dry_run=dry_run
        )
    if json_output or chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    verb = "would move" if view.dry_run else "moved"
    typer.echo(
        f"{verb} {len(view.moved)} ticket(s) from {_clean(old)} to {_clean(into)}, queue "
        f"{_clean(view.queue)}"
    )
    for t in view.moved:
        typer.echo(f"  #{t.id}  {t.state}  {_clean(t.title)}")
    if view.left:
        typer.echo(f"left alone ({len(view.left)}): run again when they have ended")
        for t in view.left:
            typer.echo(f"  #{t.id}  {t.state}  {_clean(t.title)}")
