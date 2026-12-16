"""``torca worker``: run this machine as a worker (``run``; ``join`` and ``check`` come later)."""

from __future__ import annotations

import signal
import threading
from pathlib import Path
from types import FrameType
from typing import Annotated

import typer

from torca import paths, prefect_io
from torca.cli.common import CliOptions, emit_json, options
from torca.config.load import load_config, load_host_config
from torca.control import PolicyRefused, PrefectUnavailable
from torca.host.watchkeeper import AlreadyRunning, Watchkeeper

app = typer.Typer(help="Run this machine as a worker.", no_args_is_help=True)


def build_watchkeeper(config: Path | None = None, host_config: Path | None = None) -> Watchkeeper:
    """A Watchkeeper for this host, from ``host.toml`` and ``torca.toml`` (runners, lease)."""
    host = load_host_config(host_config)
    cfg = load_config(config)
    state = paths.state_dir()
    home = paths.data_dir() / "prefect"
    prefect_io.configure(host.bridge.api_url, home, state_dir=state)
    return Watchkeeper(
        host,
        io=prefect_io,
        read_routes=lambda: prefect_io.read_routes(cfg.prefect.pool),
        api_url=host.bridge.api_url,
        prefect_home=home,
        state_dir=state,
        runners=cfg.runners,
        pool=cfg.prefect.pool,
        lease_timeout_s=cfg.reconcile.lease_timeout_s,
    )


@app.command()
def run(
    ctx: typer.Context,
    once: Annotated[
        bool,
        typer.Option(
            "--once",
            help="Clean up after a crash, check the host, publish one host report and exit "
            "(no worker is started).",
        ),
    ] = False,
) -> None:
    """Run the Watchkeeper: keep a Prefect worker running while this host is healthy."""
    chosen = options(ctx)
    keeper = build_watchkeeper(chosen.config, chosen.host_config)
    try:
        _run(keeper, chosen, once=once)
    except AlreadyRunning as exc:
        raise PolicyRefused(str(exc)) from None


def _run(keeper: Watchkeeper, chosen: CliOptions, *, once: bool) -> None:
    if once:
        report = keeper.run_once()
        if report is None:
            raise PrefectUnavailable("the host report could not be published")
        if chosen.json_output:
            emit_json(report)
        elif not chosen.quiet:
            state = "accepting" if keeper.healthy else "not accepting (a hard check failed)"
            typer.echo(f"host {report.host}: {state}; routes: {', '.join(report.routes) or '-'}")
        return

    stop = threading.Event()

    def on_signal(signum: int, _frame: FrameType | None) -> None:
        stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, on_signal)
    keeper.run(stop)
