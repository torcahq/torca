"""``torca gateway run``: serve the gateway that worker hosts call (``docs/gateway.md``)."""

import logging
from typing import Annotated

import typer

from torca.cli.common import options
from torca.config.load import load_config, log_settings_notices
from torca.control import pauses
from torca.store import Store

app = typer.Typer(
    no_args_is_help=True,
    help="The gateway worker hosts call: checks host tokens, forwards the Prefect API.",
)


def split_listen(listen: str) -> tuple[str, int]:
    """``"127.0.0.1:4220"`` or ``"[::1]:4220"`` → ``(host, port)``; ValueError otherwise."""
    host, sep, port = listen.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError(f"listen address {listen!r} is not HOST:PORT")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return host, int(port)


@app.command("run")
def run(
    ctx: typer.Context,
    listen: Annotated[
        str | None,
        typer.Option(
            "--listen",
            metavar="HOST:PORT",
            help="Address to listen on (plain HTTP). \\[gateway] listen.",
        ),
    ] = None,
) -> None:
    """Serve the gateway until Ctrl-C. TLS ends in front of it, in a reverse proxy or tunnel."""
    chosen = options(ctx)
    config = load_config(chosen.config)
    try:
        host, port = split_listen(listen or config.gateway.listen)
    except ValueError as error:
        typer.echo(f"error: {error}", err=True)
        raise typer.Exit(2) from None
    prefect_url = config.gateway.prefect_url or config.prefect.api_url
    try:
        # Imported here: the server packages are the `gateway` extra.
        import uvicorn

        from torca.gateway.app import create_app, store_verifier
        from torca.gateway.github_token import Lender
        from torca.gateway.metrics_route import metrics_text
        from torca.gateway.proxy import MAX_BODY_BYTES
    except ImportError as error:
        typer.echo(f"error: {error.name} is missing; install torca-cli[gateway]", err=True)
        raise typer.Exit(1) from None

    log_settings_notices(chosen.config, chosen.host_config)
    store = Store.in_data_dir(config.bridge.data_dir)
    mcp = None
    if config.gateway.mcp:
        from torca.mcp.server import sdk_available

        if sdk_available():
            from torca.gateway.app import bearer_token, store_agent_verifier
            from torca.gateway.mcp_route import build_endpoint

            config_path = None if chosen.config is None else str(chosen.config)
            origins = config.gateway.mcp_origins
            mcp = lambda authorize: build_endpoint(  # noqa: E731
                config_path, authorize, bearer_token, origins
            )
        else:
            typer.echo(
                "warning: [gateway] mcp is on, but the MCP SDK is not installed, so /mcp is not "
                "served; install torca-cli with the `mcp` extra, for example "
                "`uv tool install 'torca-cli[gateway,mcp]'`",
                err=True,
            )
    if not chosen.quiet and chosen.verbose == 0:
        # The access log is on by default; the CLI's redacting handler writes it.
        logging.getLogger("torca.gateway").setLevel(logging.INFO)
    uvicorn.run(
        create_app(
            store_verifier(store),
            prefect_url,
            metrics=metrics_text(config, store, pauses.connect(config)),
            claims=store,
            lender=Lender(config, store),
            mcp=mcp,
            agent_verify=store_agent_verifier(store) if mcp is not None else None,
        ),
        host=host,
        port=port,
        access_log=False,  # the app logs each request with the host name instead
        server_header=False,
        ws_max_size=MAX_BODY_BYTES,
        log_config=None,  # keep the CLI's handler: uvicorn's own config would replace it
        log_level="warning" if chosen.quiet else "info",
    )
