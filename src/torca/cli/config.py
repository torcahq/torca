"""``torca config``: validate, show and migrate the configuration."""

from pathlib import Path
from typing import Annotated

import tomli_w
import typer

from torca.cli.common import emit_json, options
from torca.config import migrate as migration
from torca.config.load import ConfigError, settings_notices
from torca.control import ChecksFailed, ViewModel
from torca.control import config as control
from torca.redact import redact

app = typer.Typer(help="Check, show and migrate the configuration.", no_args_is_help=True)


def _table(failures: list[control.Failure], title: str = "PROBLEM") -> str:
    rows = [("FILE", "KEY", title)]
    rows += [(failure.file, failure.key or "-", failure.message) for failure in failures]
    file_width, key_width = (max(len(row[column]) for row in rows) for column in (0, 1))
    return "\n".join(
        f"{file:<{file_width}}  {key:<{key_width}}  {text}" for file, key, text in rows
    )


_KINDS: tuple[migration.Kind, ...] = ("torca", "host")


def _with_versions(
    view: control.ValidationView, paths: dict[migration.Kind, Path | None]
) -> control.ValidationView:
    """``view`` with the files of an older or newer format added."""
    found: list[control.Failure] = []
    for kind in _KINDS:
        source, _ = migration.config_file(kind, paths[kind])
        try:
            document = migration.read_document(source)
        except ConfigError:
            continue  # Absent, or the loader has reported it.
        try:
            migration.check_version(document, kind, source)
        except ConfigError as error:
            # The loader has its own say about a version that is not an integer.
            reported = {(failure.file, failure.key) for failure in view.failures}
            found.extend(
                control.Failure(file=str(source), key=key, message=message)
                for key, message in error.problems
                if (str(source), key) not in reported
            )
    if not found:
        return view
    return control.ValidationView(
        ok=False, failures=[*found, *view.failures], warnings=view.warnings
    )


@app.command()
def validate(ctx: typer.Context) -> None:
    """Check torca.toml (with the files of projects/) and host.toml. Exits 4 on any failure."""
    chosen = options(ctx)
    view = _with_versions(
        control.validate(chosen.config, chosen.host_config),
        {"torca": chosen.config, "host": chosen.host_config},
    )
    if chosen.json_output:
        emit_json(view)
    else:
        if view.warnings and not chosen.quiet:
            typer.echo(_table(view.warnings, "WARNING"))
        if not view.ok:
            typer.echo(_table(view.failures))
        elif not chosen.quiet:
            typer.echo("configuration is valid")
    if not view.ok:
        raise ChecksFailed(f"{len(view.failures)} configuration problem(s)")


@app.command()
def show(
    ctx: typer.Context,
    resolved: Annotated[
        bool,
        typer.Option("--resolved", help="Fill in what projects inherit from defaults and runners."),
    ] = False,
    project: Annotated[
        str | None, typer.Option("--project", metavar="NAME", help="Show only this project.")
    ] = None,
) -> None:
    """Show the configuration as torca reads it. Secrets appear only as references."""
    chosen = options(ctx)
    view: control.ConfigView | control.ProjectView
    if project is None:
        view = control.show(chosen.config, chosen.host_config, resolved=resolved)
    else:
        view = control.show_project(chosen.config, project, resolved=resolved)
    if chosen.json_output:
        emit_json(view)
    else:
        # TOML has no null: unset keys are left out.
        typer.echo(tomli_w.dumps(view.model_dump(mode="json", exclude_none=True)), nl=False)


class _Migrated(ViewModel):
    file: str
    result: migration.MigrateResult


class _MigrationView(ViewModel):
    written: bool
    files: list[_Migrated]


@app.command()
def migrate(
    ctx: typer.Context,
    write: Annotated[
        bool,
        typer.Option("--write", help="Change the files, after copying each to <file>.bak-<n>."),
    ] = False,
) -> None:
    """Convert torca.toml, projects/*.toml and host.toml from an older torca: \\[projects.<name>]
    becomes \\[repos.<name>]. Shows the changes without --write."""
    chosen = options(ctx)
    paths = {"torca": chosen.config, "host": chosen.host_config}
    found: list[tuple[Path, migration.Kind]] = []
    for kind in _KINDS:
        source, named = migration.config_file(kind, paths[kind])
        if named or source.exists():
            found.append((source, kind))
            if kind == "torca":  # the profiles of projects/ beside it are renamed too
                found.extend(
                    (file, kind) for file in sorted((source.parent / "projects").glob("*.toml"))
                )
    # All files are checked before the first is written: a refusal leaves both as they were.
    results = [migration.migrate(source, kind) for source, kind in found]
    if write:
        results = [migration.migrate(source, kind, write=True) for source, kind in found]
    # A diff quotes lines of the file, which may hold a secret pasted by mistake.
    files = [
        _Migrated(file=str(source), result=r.model_copy(update={"diff": redact(r.diff)}))
        for (source, _), r in zip(found, results, strict=True)
    ]
    if not chosen.quiet:
        # After a write: only what is still there. On stderr, so --json stays one document.
        for notice in settings_notices(chosen.config, chosen.host_config):
            typer.echo(redact(notice), err=True)
    if chosen.json_output:
        emit_json(_MigrationView(written=write, files=files))
        return
    for item in files:
        old, new = item.result.old, item.result.new
        if item.result.diff and old == new:
            typer.echo(item.result.diff, nl=False)
            verb = "renamed" if write else "would rename"
            typer.echo(f"{item.file}: {verb} [projects.*] to [repos.*]")
        elif old != new:
            typer.echo(item.result.diff, nl=False)
            verb = "migrated" if write else "would migrate"
            typer.echo(f"{item.file}: {verb} from version {old} to {new}")
        elif not chosen.quiet:
            typer.echo(f"{item.file}: already at version {new}")
    if not files and not chosen.quiet:
        typer.echo("no configuration files")
    if not write and any(item.result.diff for item in files):
        typer.echo("run `torca config migrate --write` to apply")
