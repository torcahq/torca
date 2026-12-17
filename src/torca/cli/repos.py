"""``torca repos``: the entries of torca repos, and git over SSH to them."""

import contextlib
import os
import shutil
import sqlite3
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer
from pydantic import BaseModel

from torca import codestore_retention as retention
from torca import codestore_serve as logic
from torca import paths
from torca.cli.common import emit_json, options
from torca.codestore import CodeStoreError
from torca.config.load import load_config
from torca.control import repos as control
from torca.redact import redact
from torca.store import Store, StoreError

app = typer.Typer(no_args_is_help=True)

_ALLOW = typer.Option(
    "--allow",
    metavar="NAME[,NAME…]",
    help="Only these repos (comma-separated; may be repeated). Default: every repo.",
)
_ROOT = typer.Option(
    "--root", metavar="DIR", help="The repos folder; default [repos] path, else <data dir>/repos."
)
_JSON = typer.Option("--json", help="Print JSON.")


def _refuse(message: str) -> typer.Exit:
    typer.echo(message, err=True)
    return typer.Exit(1)


@app.command()
def serve(
    ctx: typer.Context,
    allow: Annotated[list[str] | None, _ALLOW] = None,
    root: Annotated[Path | None, _ROOT] = None,
) -> None:
    """Run git fetch or push for SSH_ORIGINAL_COMMAND (the forced command of a worker key)."""
    try:
        names = logic.parse_allow(allow)
    except logic.Refused as refused:
        raise _refuse(f"torca repos serve: refused: {refused}") from None
    if root is None:
        cfg = load_config(options(ctx).config)
        root = paths.repos_dir(cfg.bridge.data_dir, cfg.repos.path)
    code = logic.serve(os.environ.get("SSH_ORIGINAL_COMMAND"), root.expanduser(), names)
    raise typer.Exit(code)


@app.command()
def authorize(
    key_file: Annotated[
        Path | None,
        typer.Option("--key-file", metavar="FILE", help="The worker's public key file (.pub)."),
    ] = None,
    key: Annotated[
        str | None,
        typer.Option("--key", metavar="KEY", help='The public key itself, "ssh-ed25519 AAAA…".'),
    ] = None,
    allow: Annotated[list[str] | None, _ALLOW] = None,
    root: Annotated[Path | None, _ROOT] = None,
) -> None:
    """Print the authorized_keys line that limits a worker key to git on torca repos."""
    if (key_file is None) == (key is None):
        raise _refuse("error: give exactly one of --key-file and --key")
    try:
        text = logic.read_key_file(key_file.expanduser()) if key_file else (key or "")
        line = logic.authorized_keys_line(_executable(), text, logic.parse_allow(allow), root)
    except logic.Refused as refused:
        raise _refuse(f"error: {refused}") from None
    typer.echo(line)


def _executable() -> str:
    """The absolute path of the ``torca`` command."""
    found = shutil.which("torca")
    return os.path.abspath(found) if found else str(Path(sys.argv[0]).resolve())


@contextlib.contextmanager
def _reporting_errors() -> Iterator[None]:
    """Exit 1 with a message when the store or the repos folder cannot be read."""
    try:
        yield
    except control.ReposError as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from None


def _short(commit: str | None) -> str:
    return commit[:12] if commit else "-"


def _table(rows: list[tuple[str, ...]]) -> str:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    return "\n".join(
        "  ".join(f"{cell:<{width}}" for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


@app.command("list")
def list_(ctx: typer.Context, json_output: Annotated[bool, _JSON] = False) -> None:
    """List the projects of torca repos, their entries and waiting result branches."""
    chosen = options(ctx)
    with _reporting_errors():
        view = control.list_entries(chosen.config)
    if json_output or chosen.json_output:
        emit_json(view)
    elif not view.entries:
        typer.echo('no project has a "repos" publisher')
    else:
        rows: list[tuple[str, ...]] = [
            ("PROJECT", "EXISTS", "BASE", "COMMIT", "RESULTS", "WAITING", "ORIGIN", "PATH")
        ]
        rows += [
            (
                e.project,
                "yes" if e.exists else "no",
                e.base_branch,
                _short(e.base_commit),
                str(e.result_branches),
                str(e.waiting),
                e.origin or "-",
                e.path,
            )
            for e in view.entries
        ]
        typer.echo(_table(rows))
    failed = [e for e in view.entries if e.error]
    for entry in failed:
        typer.echo(f"error: {entry.project}: {entry.error}", err=True)
    if failed:
        raise typer.Exit(7)


@app.command()
def fetch(
    ctx: typer.Context,
    projects: Annotated[
        list[str] | None,
        typer.Argument(metavar="[PROJECT]...", help="Default: every project of torca repos."),
    ] = None,
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Create each project's entry if needed and refresh its base branch from origin."""
    chosen = options(ctx)
    with _reporting_errors():
        view = control.fetch(chosen.config, projects or ())
    if json_output or chosen.json_output:
        emit_json(view)
    elif not view.projects:
        typer.echo('no project has a "repos" publisher')
    elif not chosen.quiet:
        for row in view.projects:
            if row.ok:
                new = " (new entry)" if row.created else ""
                typer.echo(f"{row.project}: {row.base_branch} at {_short(row.commit)}{new}")
    failed = [row for row in view.projects if not row.ok]
    for row in failed:
        typer.echo(f"error: {row.project}: {row.error}", err=True)
    if failed:
        raise typer.Exit(7)


@app.command()
def url(
    ctx: typer.Context,
    project: Annotated[str, typer.Argument(metavar="PROJECT")],
    local: Annotated[
        bool, typer.Option("--local", help="Print the path on this machine instead.")
    ] = False,
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Print the URL workers clone the project's entry from."""
    chosen = options(ctx)
    try:
        view = control.url(chosen.config, project, local=local)
    except control.NoSshHost as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(2) from None
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        typer.echo(view.url)


class _PruneRow(BaseModel):
    project: str
    pruned: list[str]
    changed: dict[str, str]


class _PruneView(BaseModel):
    dry_run: bool
    keep_days: int
    projects: list[_PruneRow]


@app.command()
def prune(
    ctx: typer.Context,
    project: Annotated[
        str | None,
        typer.Option("--project", metavar="P", help="Only this project. Default: every project."),
    ] = None,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Print what would be pruned; delete nothing.")
    ] = False,
    json_output: Annotated[bool, _JSON] = False,
) -> None:
    """Delete result branches of done or cancelled tickets older than [repos] keep_days."""
    chosen = options(ctx)
    cfg = load_config(chosen.config)
    projects = (
        {project: control._require(cfg, project)} if project else retention.repos_projects(cfg)
    )
    keep_days = cfg.repos.keep_days
    now = datetime.now(UTC)
    try:
        tickets = Store.in_data_dir(cfg.bridge.data_dir).list_tickets(retention.PRUNABLE_STATES)
        code_store = control._code_store(cfg)
    except (StoreError, sqlite3.Error, OSError, ValueError) as error:
        raise _refuse(f"error: {redact(str(error))}") from None
    rows: list[_PruneRow] = []
    failed: list[str] = []
    for name, config in projects.items():
        try:
            result = retention.prune_entry(
                code_store, name, config, now, keep_days, tickets=tickets, dry_run=dry_run
            )
        except (CodeStoreError, OSError) as error:
            failed.append(f"error: {name}: {redact(str(error))}")
            continue
        rows.append(_PruneRow(project=name, pruned=result.pruned, changed=result.changed))
    view = _PruneView(dry_run=dry_run, keep_days=keep_days, projects=rows)
    if json_output or chosen.json_output:
        emit_json(view)
    elif not projects:
        typer.echo('no project has a "repos" publisher')
    elif not chosen.quiet:
        if keep_days == 0:
            typer.echo("[repos] keep_days = 0: result branches are never pruned")
        verb = "would prune" if dry_run else "pruned"
        for row in rows:
            for branch in row.pruned:
                typer.echo(f"{row.project}: {verb} {branch}")
            for branch, reason in row.changed.items():
                typer.echo(f"{row.project}: kept {branch}: {reason}")
            if not row.pruned and not row.changed:
                typer.echo(f"{row.project}: nothing to prune")
    for line in failed:
        typer.echo(line, err=True)
    if failed:
        raise typer.Exit(7)
