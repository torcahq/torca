"""``torca web`` (older name ``torca cloud``): connect this Bridge to a torca web app."""

import functools
import os
import signal
import sys
from types import FrameType
from typing import Annotated, Any

import httpx
import typer

from torca.cli.common import CliOptions, emit_json, options
from torca.cloud import allowlist, loop
from torca.cloud.client import CloudClient
from torca.config.load import load_config, log_settings_notices
from torca.config.schema import CLOUD_SCOPES, CLOUD_SHARES
from torca.config.secrets import SecretError
from torca.control import cloud as control
from torca.redact import redact
from torca.store import Store, StoreError, is_read_only, set_read_only

NAMES = ("web", "cloud")
"""The names of this group; the first is the documented one, the others work without a warning."""

NEXT_STEP = "Next: start sending with 'torca web run', or run 'torca up', which starts it too."

app = typer.Typer(
    help="Connect this Bridge to a torca web app (your own torca webOS, or a hosted one).",
    no_args_is_help=True,
)

URL_VAR = "TORCA_CLOUD_URL"
"""Where ``connect`` finds the service address when ``--url`` is not given."""

service_factory: control.ServiceFactory = control.HttpCloudService
"""How the commands reach the service; tests replace it with a stub."""

run_transport: httpx.BaseTransport | None = None
"""The transport of ``run``; tests put the in-memory fake service here."""


def is_terminal() -> bool:
    """True when the user can answer questions (standard input is a terminal)."""
    return sys.stdin.isatty()


def _read_token(token: str | None, interactive: bool) -> str:
    if token is not None and token != "-":  # noqa: S105 - "-" means standard input
        typer.echo(
            "warning: a token given on the command line is now in your shell history; "
            "use --token - next time",
            err=True,
        )
        return token
    if interactive:
        value: str = typer.prompt(
            "Connection token", hide_input=True, default="", show_default=False, err=True
        )
        return value
    if token is None:
        raise typer.BadParameter(
            "standard input is not a terminal; pass --token - to read the token from it",
            param_hint="--token",
        )
    try:
        return typer.get_text_stream("stdin").read()
    except UnicodeDecodeError:
        # The decode error would quote the input.
        raise typer.BadParameter("standard input is not UTF-8 text") from None


def _url(url: str | None, chosen: CliOptions) -> str:
    if url:
        return url
    if os.environ.get(URL_VAR):
        return os.environ[URL_VAR]
    cloud = load_config(chosen.config).cloud
    if cloud is not None:
        return cloud.url
    raise typer.BadParameter(f"name the service with --url or {URL_VAR}", param_hint="--url")


def _ask_accept(scopes: list[str]) -> list[str]:
    accepted = []
    for scope in (s for s in CLOUD_SCOPES if s in scopes):
        if scope == "author":
            typer.echo(f"warning: {control.AUTHOR_WARNING}", err=True)
        if typer.confirm(
            f"Allow the service to {control.SCOPE_WORDS[scope]}? (accept {scope})",
            default=False,
            err=True,
        ):
            accepted.append(scope)
    return accepted


def _ask_share(accepted: list[str]) -> list[str]:
    shared = []
    for section in CLOUD_SHARES:
        if section == "config" and "config" not in accepted:
            continue
        if section == "logs":
            typer.echo(control.LOGS_NOTE, err=True)
        if typer.confirm(
            f"Share {control.SHARE_WORDS[section]}? (share {section})",
            default=section != "prefect",
            err=True,
        ):
            shared.append(section)
    return shared


def _print(view: control.CloudView, chosen: CliOptions, json_output: bool) -> None:
    if json_output or chosen.json_output:
        emit_json(view)
        return
    for warning in view.warnings:
        typer.echo(f"warning: {warning}", err=True)
    if chosen.quiet:
        return
    if not view.connected:
        typer.echo("not connected to a torca web app")
        return
    name = view.bridge_name or view.bridge_id or "?"
    typer.echo(f"connected to {view.url} as {name}")
    typer.echo(f"token: {view.token_ref}")
    if view.token_scopes:
        typer.echo(f"allowed by the token (at connect): {', '.join(view.token_scopes)}")
    typer.echo(f"allowed by this Bridge (accept): {', '.join(view.accept) or 'none'}")
    typer.echo(f"shared: state{''.join(f', {s}' for s in view.share)}")


JsonOption = Annotated[bool, typer.Option("--json", help="Print the result as JSON.")]


def _event_writer(data_dir: str | None) -> loop.EventWriter:
    """Writes the events of requests to the Bridge's store, opened (writable) on first use.

    The connector only reads the store otherwise, but for the change a ticket request makes: an
    event row naming who asked, so it is opened only when a request ran.
    """
    opened: list[Store] = []

    def write(type_: str, data: dict[str, Any], dedup_key: str) -> None:
        if not opened:
            before = is_read_only()
            set_read_only(False)
            try:
                opened.append(Store.in_data_dir(data_dir))
            finally:
                set_read_only(before)
        opened[0].append_event(type_, data=data, dedup_key=dedup_key)

    return write


@app.command()
def connect(
    ctx: typer.Context,
    url: Annotated[
        str | None,
        typer.Option("--url", metavar="URL", help=f"Service address (https); else ${URL_VAR}."),
    ] = None,
    token: Annotated[
        str | None,
        typer.Option("--token", metavar="TOKEN|-", help="The connection token; - reads stdin."),
    ] = None,
    accept: Annotated[
        list[str] | None,
        typer.Option(
            "--accept",
            metavar="SCOPES",
            help="Scopes to accept, e.g. tickets,config; asked when not given (none without "
            "a terminal).",
        ),
    ] = None,
    share: Annotated[
        list[str] | None,
        typer.Option(
            "--share",
            metavar="SECTIONS",
            help="Sections to share, e.g. tickets,logs; asked when not given (none without "
            "a terminal).",
        ),
    ] = None,
    json_output: JsonOption = False,
) -> None:
    """Check a connection token with the torca web app, store it, write the cloud table."""
    chosen = options(ctx)
    interactive = is_terminal()
    value = _read_token(token, interactive)
    address = _url(url, chosen)
    try:
        answer = control.say_hello(
            value, url=address, config_path=chosen.config, service_factory=service_factory
        )
        if not (json_output or chosen.json_output or chosen.quiet):
            name = answer.bridge_name or answer.bridge_id
            typer.echo(f"Bridge {name}: the token allows", err=True)
            for scope in answer.scopes:
                typer.echo(f"  {scope}: {control.SCOPE_WORDS.get(scope, scope)}", err=True)
        if accept is not None or not interactive:
            accepted = control.parse_names(accept or [], CLOUD_SCOPES, "scope")
        else:
            accepted = _ask_accept(answer.scopes)
        if share is not None or not interactive:
            shared = control.parse_names(share or [], CLOUD_SHARES, "section")
        else:
            shared = _ask_share(accepted)
        view = control.connect_cloud(
            value,
            answer,
            url=address,
            accept=accepted,
            share=shared,
            config_path=chosen.config,
        )
    except control.InvalidInput as error:
        raise typer.BadParameter(str(error)) from None
    except OSError as error:
        typer.echo(redact(f"error: cannot write the connection: {error}"), err=True)
        raise typer.Exit(1) from None
    _print(view, chosen, json_output)
    if not (json_output or chosen.json_output or chosen.quiet):
        typer.echo(NEXT_STEP)


@app.command()
def status(ctx: typer.Context, json_output: JsonOption = False) -> None:
    """Show the cloud table of torca.toml: the service, the token reference, accept and share."""
    chosen = options(ctx)
    _print(control.cloud_status(chosen.config), chosen, json_output)


def _policy(ctx: typer.Context, kind: str, names: list[str], remove: bool, json: bool) -> None:
    chosen = options(ctx)
    try:
        view = control.set_policy(
            "accept" if kind == "accept" else "share",
            names,
            remove=remove,
            config_path=chosen.config,
        )
    except control.InvalidInput as error:
        raise typer.BadParameter(str(error)) from None
    _print(view, chosen, json)


RemoveOption = Annotated[bool, typer.Option("--remove", help="Remove the names instead.")]


@app.command("accept")
def accept_cmd(
    ctx: typer.Context,
    scopes: Annotated[
        list[str], typer.Argument(metavar="SCOPE...", help="tickets, author, config")
    ],
    remove: RemoveOption = False,
    json_output: JsonOption = False,
) -> None:
    """Allow (or with --remove forbid) the service a scope. Changes only this Bridge's file."""
    _policy(ctx, "accept", scopes, remove, json_output)


@app.command("share")
def share_cmd(
    ctx: typer.Context,
    sections: Annotated[
        list[str], typer.Argument(metavar="SECTION...", help="tickets, logs, config, prefect")
    ],
    remove: RemoveOption = False,
    json_output: JsonOption = False,
) -> None:
    """Share (or with --remove stop sharing) a section. Changes only this Bridge's file."""
    _policy(ctx, "share", sections, remove, json_output)


@app.command()
def disconnect(ctx: typer.Context, json_output: JsonOption = False) -> None:
    """Say bye to the service, delete the token file and remove the cloud table from torca.toml."""
    chosen = options(ctx)
    try:
        view = control.disconnect(config_path=chosen.config, service_factory=service_factory)
    except OSError as error:
        typer.echo(redact(f"error: cannot remove the connection: {error}"), err=True)
        raise typer.Exit(1) from None
    if json_output or chosen.json_output:
        emit_json(view)
        return
    for warning in view.warnings:
        typer.echo(f"warning: {warning}", err=True)
    if not chosen.quiet:
        typer.echo(f"disconnected from {view.url}")


@app.command()
def run(ctx: typer.Context) -> None:
    """Push this Bridge's state to the torca web app until stopped (push only).

    Says hello, sends what changed at the interval the service sets, and says bye on SIGTERM or
    Ctrl-C. Stops on a refused token (401) until 'torca web connect' is run again.
    """
    chosen = options(ctx)
    try:
        prepared = loop.prepare(chosen.config)
    except SecretError as error:
        typer.echo(redact(f"error: cannot read the connection token: {error}"), err=True)
        raise typer.Exit(1) from None
    log_settings_notices(chosen.config, chosen.host_config)
    # The connector only reads the Bridge's store: never create, migrate or write it from here.
    set_read_only()
    try:
        with loop.connector_lock(prepared.state_dir):
            client = CloudClient(prepared.settings.url, prepared.token, transport=run_transport)
            with client:
                try:
                    store = Store.in_data_dir(prepared.data_dir)
                except StoreError as error:
                    typer.echo(f"error: {error}", err=True)
                    raise typer.Exit(1) from None
                connector = loop.Connector(
                    prepared.settings,
                    client=client,
                    store=store,
                    state_path=loop.state_path(prepared.state_dir),
                    record_event=(
                        _event_writer(prepared.data_dir)
                        if prepared.settings.host_actions
                        or prepared.settings.ticket_actions
                        or prepared.settings.queue_actions
                        else None
                    ),
                    event_filter=functools.partial(
                        allowlist.reduce_event_row,
                        shared=frozenset({"state", *prepared.settings.share}),
                    ),
                )

                def on_signal(_signum: int, _frame: FrameType | None) -> None:
                    connector.stop()

                previous = {sig: signal.signal(sig, on_signal) for sig in _STOP_SIGNALS}
                try:
                    if not chosen.quiet:
                        typer.echo(f"pushing to {prepared.settings.url}; Ctrl-C stops", err=True)
                    outcome = connector.run()
                finally:
                    for sig, handler in previous.items():
                        signal.signal(sig, handler)
    except loop.AlreadyRunning as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(1) from None
    if outcome.code:
        typer.echo(redact(f"error: {outcome.message}"), err=True)
        raise typer.Exit(outcome.code)
    if not chosen.quiet:
        typer.echo("stopped", err=True)


_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)
