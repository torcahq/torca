"""``torca repo``: the repositories of the store (add, set, list, show, remove), and folding one
profile into another."""

from __future__ import annotations

import contextlib
import tomllib
from collections.abc import Iterator, Sequence
from typing import Annotated

import typer
from pydantic import JsonValue

from torca.cli.common import CliOptions, emit_json, options
from torca.control import repos as control
from torca.control.queues import QueueError
from torca.redact import redact

app = typer.Typer(
    help="Repositories (kept in the store; no entry in torca.toml is needed): add, set, list, "
    "show, remove, fold one into another.",
    no_args_is_help=True,
)

JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]
RepoArg = Annotated[str, typer.Argument(metavar="REPO", help="The name of a repository.")]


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


def _value(text: str) -> JsonValue:
    """``text`` as a TOML value (``true``, ``30``, ``["a"]``, ``{commands = ["x"]}``), else the
    text itself."""
    try:
        value: JsonValue = tomllib.loads(f"v = {text}")["v"]
    except tomllib.TOMLDecodeError:
        return text
    return value


def _pairs(items: list[str] | None) -> dict[str, JsonValue]:
    found: dict[str, JsonValue] = {}
    for item in items or []:
        key, equals, value = item.partition("=")
        if not equals or not key.strip():
            raise typer.BadParameter(f"--set takes KEY=VALUE, not {redact(item)!r}")
        found[key.strip()] = _value(value)
    return found


SetOption = Annotated[
    list[str] | None,
    typer.Option(
        "--set",
        metavar="KEY=VALUE",
        help="Any setting of a repository profile (docs/configuration.md), such as "
        "--set open_pr=false or --set 'verify={commands = [\"pytest\"]}'. Repeatable.",
    ),
]


def _known(route: str | None, base: str | None, publisher: str | None) -> dict[str, JsonValue]:
    given = {"route": route, "base_branch": base, "publisher": publisher}
    return {k: v for k, v in given.items() if v is not None}


@app.command(
    "add",
    help="Register a repository by its address (https://example.org/owner/name or owner/name). "
    "An address that is registered already is shown, not changed.",
)
def add_command(
    ctx: typer.Context,
    address: Annotated[str, typer.Argument(metavar="ADDRESS", help="The repository's address.")],
    name: Annotated[
        str | None,
        typer.Option(
            "--name", metavar="NAME", help="A short name for it (default: made from the address)."
        ),
    ] = None,
    publisher: Annotated[
        str | None,
        typer.Option(
            metavar="P", help="The publisher that pushes to it, when more than one could."
        ),
    ] = None,
    route: Annotated[
        str | None, typer.Option(metavar="R", help="The route: which computers take its tickets.")
    ] = None,
    base: Annotated[
        str | None,
        typer.Option(
            metavar="BRANCH",
            help="The branch its pull requests go to (default: the remote's default branch).",
        ),
    ] = None,
    set_: SetOption = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    values = {**_pairs(set_), **_known(route, base, publisher)}
    with _failures():
        view = control.add_repo(_config(chosen), address, name=name, values=values)
    if json_output or chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        verb = "added" if view.created else "exists already:"
        typer.echo(f"{verb} {_clean(view.repo.name)}  {_clean(view.repo.address)}")


@app.command("set", help="Change settings of a repository; writing the same value changes nothing.")
def set_command(
    ctx: typer.Context,
    repo: RepoArg,
    address: Annotated[str | None, typer.Option(metavar="ADDRESS", help="Its new address.")] = None,
    publisher: Annotated[
        str | None,
        typer.Option(
            metavar="P", help="The publisher that pushes to it, when more than one could."
        ),
    ] = None,
    route: Annotated[
        str | None, typer.Option(metavar="R", help="The route: which computers take its tickets.")
    ] = None,
    base: Annotated[
        str | None, typer.Option(metavar="BRANCH", help="The branch its pull requests go to.")
    ] = None,
    set_: SetOption = None,
    unset: Annotated[
        list[str] | None,
        typer.Option("--unset", metavar="KEY", help="Take a setting back to its default."),
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    chosen = options(ctx)
    values = {**_pairs(set_), **_known(route, base, publisher)}
    if address is not None:
        values["repo"] = address
    if not values and not unset:
        raise typer.BadParameter("nothing to change: give an option, --set or --unset")
    with _failures():
        view = control.set_repo(_config(chosen), repo, values, unset=tuple(unset or ()))
    if json_output or chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        if not view.changed:
            typer.echo(f"{_clean(repo)}: nothing changed")
        for key, change in view.changed.items():
            typer.echo(
                f"{_clean(repo)}: {_clean(key)} {redact(str(change['old']))} -> "
                f"{redact(str(change['new']))}"
            )


@app.command("remove", help="Remove a repository; refused while it has open tickets.")
def remove_command(ctx: typer.Context, repo: RepoArg) -> None:
    chosen = options(ctx)
    with _failures():
        control.remove_repo(_config(chosen), repo)
    if not chosen.quiet:
        typer.echo(f"removed {_clean(repo)}")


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
        ("base", _clean(r.base_branch or "the default branch (not read yet)")),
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
