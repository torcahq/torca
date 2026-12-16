"""``torca worker``: ``join`` a pool, ``check`` this machine, ``run`` it as a worker."""

from __future__ import annotations

import signal
import threading
from pathlib import Path
from types import FrameType
from typing import Annotated

import typer

from torca import paths, prefect_io
from torca.cli.common import CliOptions, emit_json, options
from torca.config.load import config_paths_for_children, load_config, load_host_config
from torca.control import PolicyRefused, PrefectUnavailable
from torca.control import worker as control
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
        with config_paths_for_children(chosen.config, chosen.host_config):  # for the job runs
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


def _table(rows: list[control.CheckRow]) -> None:
    width = max((len(r.name) for r in rows), default=4)
    for r in rows:
        status = "ok" if r.ok else ("FAIL" if r.hard else "warn")
        typer.echo(f"{r.name:<{width}}  {status:<4}  {r.detail}".rstrip())


@app.command()
def join(
    ctx: typer.Context,
    url: Annotated[
        str, typer.Argument(help="The Bridge's Prefect address, e.g. http://HOST:4210.")
    ],
    no_service: Annotated[
        bool,
        typer.Option(
            "--no-service",
            help="Do not install a service: print the command to run under tmux or systemd.",
        ),
    ] = False,
    name: Annotated[str | None, typer.Option(help="Host name (default: this machine's).")] = None,
    scratch: Annotated[
        Path | None, typer.Option(help="Folder for job workspaces (default: most free space).")
    ] = None,
    limit: Annotated[
        int | None,
        typer.Option(help="Jobs at once (default: cores // 6; required on WSL)."),
    ] = None,
    capability: Annotated[
        list[str] | None, typer.Option("--capability", help="A capability to declare; repeatable.")
    ] = None,
    routes: Annotated[
        list[str] | None, typer.Option("--routes", help="Serve only these routes; repeatable.")
    ] = None,
    force: Annotated[bool, typer.Option("--force", help="Replace an existing host.toml.")] = False,
) -> None:
    """Make this machine a pool host: write host.toml, check it, say how to start it."""
    chosen = options(ctx)
    if not no_service:
        raise typer.BadParameter(
            "installing a service is not available yet; pass --no-service",
            param_hint="--no-service",
        )
    view = control.join(
        url,
        host_config_path=chosen.host_config,
        config_path=chosen.config,
        name=name,
        scratch=scratch,
        limit=limit,
        capability=capability or (),
        routes=routes or (),
        force=force,
    )
    if chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    typer.echo(
        f"wrote {view.host_config} (host {view.host}, limit {view.limit}, scratch {view.scratch})"
    )
    _table(view.checks)
    typer.echo(f"start it with:  {view.run_command}")
    typer.echo(f"as a service, see {view.unit_example}")


@app.command()
def check(
    ctx: typer.Context,
    probe: Annotated[
        bool,
        typer.Option(
            "--probe",
            help="Make one small model call per runner; if it works, clear an expired-login flag.",
        ),
    ] = False,
) -> None:
    """Check this machine (safe while the worker runs); exit 4 if a hard check fails."""
    chosen = options(ctx)
    view = control.check(
        config_path=chosen.config, host_config_path=chosen.host_config, probe=probe
    )
    if chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        typer.echo(f"host {view.host}: {'accepting' if view.accepting else 'not accepting'}")
        _table(view.checks)
        for p in view.probes:
            note = "login works, flag cleared" if p.cleared else p.detail
            typer.echo(f"probe {p.runner}: {'ok' if p.ok else 'FAILED'}  {note}".rstrip())
    problem = control.failed(view)
    if problem is not None:
        raise problem
