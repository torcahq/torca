"""``torca up`` and ``torca down``: start and stop the whole Bridge on one machine."""

from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.cli.pause import CONTEXT
from torca.control import up as control
from torca.redact import redact

app = typer.Typer()
down_app = typer.Typer()


WEB_OFF = "web app: not connected. See your tickets in a browser with torca webOS: {url}"
WEBOS_URL = "https://github.com/torcahq/torca-webos"


def _web_line(view: control.UpView) -> str:
    if view.web_url is None:
        return WEB_OFF.format(url=WEBOS_URL)
    if view.web == "waiting":
        return redact(f"web app: {view.web_url} has not answered yet; still trying")
    sending = view.web in ("started", "running")
    return redact(
        f"web app: connected to {view.web_url}, {'sending' if sending else 'not sending'}"
    )


def _print_up(view: control.UpView, foreground: bool) -> None:
    if view.config_written:
        typer.echo(f"wrote {view.config}")
    typer.echo(f"Prefect server: {view.server} ({view.api_url})")
    typer.echo(f"Bridge: {view.bridge}")
    typer.echo(f"worker: {view.worker}")
    if view.gateway != "disabled":
        typer.echo(f"gateway: {view.gateway}")
    typer.echo(_web_line(view))
    typer.echo(f"logs and pid files: {view.logs}")
    for note in view.notes:
        typer.echo(f"note: {note}", err=True)
    typer.echo(f"dashboard: {view.dashboard_url}")
    if view.join_command is not None:
        typer.echo(f"on other hosts:  {view.join_command}")
    if foreground:
        typer.echo("running in the foreground; press Ctrl-C to stop", err=True)


@app.callback(invoke_without_command=True, context_settings=CONTEXT, subcommand_metavar="")
def up(
    ctx: typer.Context,
    bind: Annotated[
        str | None,
        typer.Option(
            metavar="HOST:PORT",
            help="Where the Prefect server listens (default: from \\[prefect] api_url, "
            "else 127.0.0.1:4210).",
        ),
    ] = None,
    external: Annotated[
        str | None,
        typer.Option(metavar="URL", help="Use this Prefect server; start none."),
    ] = None,
    no_worker: Annotated[
        bool, typer.Option("--no-worker", help="Do not start a worker on this machine.")
    ] = False,
    no_web: Annotated[
        bool,
        typer.Option("--no-web", help="Do not start the web connector (torca web run)."),
    ] = False,
    foreground: Annotated[
        bool,
        typer.Option("--foreground", help="Stay in the foreground and stop everything on Ctrl-C."),
    ] = False,
) -> None:
    """Start the Prefect server, the Bridge, a worker and (if connected) the web connector."""
    chosen = options(ctx)

    def ready(view: control.UpView) -> None:
        if chosen.json_output:
            emit_json(view)
        elif not chosen.quiet:
            _print_up(view, foreground)

    def progress(message: str) -> None:
        if not chosen.quiet:
            typer.echo(redact(message), err=True)

    try:
        control.up(
            chosen.config,
            chosen.host_config,
            bind=bind,
            external=external,
            worker=not no_worker,
            foreground=foreground,
            web=not no_web,
            on_ready=ready,
            progress=progress,
        )
    except control.StartError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


@down_app.callback(invoke_without_command=True, context_settings=CONTEXT, subcommand_metavar="")
def down(ctx: typer.Context) -> None:
    """Stop the web connector, worker, Bridge and Prefect server that `torca up` started."""
    chosen = options(ctx)
    view = control.down(chosen.config)
    if chosen.json_output:
        emit_json(view)
        return
    for note in view.notes:
        typer.echo(f"note: {note}", err=True)
    if not chosen.quiet:
        gateway = f"gateway: {view.gateway}\n" if view.gateway == "stopped" else ""
        web = "web app: stopped\n" if view.web == "stopped" else ""
        typer.echo(
            f"{web}worker: {view.worker}\n{gateway}Bridge: {view.bridge}\n"
            f"Prefect server: {view.server}"
        )
