"""``torca worker``: ``join`` a pool, ``check`` this machine, ``run`` it as a worker."""

from __future__ import annotations

import signal
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from types import FrameType
from typing import Annotated

import typer

from torca import paths, prefect_io
from torca.cli.common import CliOptions, emit_json, options
from torca.config.load import (
    config_paths_for_children,
    load_config,
    load_host_config,
    log_settings_notices,
)
from torca.config.schema import parse_duration
from torca.control import ChecksFailed, ControlError, PolicyRefused, PrefectUnavailable
from torca.control import worker as control
from torca.host import service
from torca.host import upgrade as upgrading
from torca.host.service import System
from torca.host.watchkeeper import DRAIN_FILE, AlreadyRunning, Watchkeeper
from torca.redact import redact_model

app = typer.Typer(help="Run this machine as a worker.", no_args_is_help=True)


def build_watchkeeper(config: Path | None = None, host_config: Path | None = None) -> Watchkeeper:
    """A Watchkeeper for this host, from ``host.toml`` and ``torca.toml`` (runners, lease)."""
    host = load_host_config(host_config)
    cfg = load_config(config)
    state = paths.state_dir()
    home = paths.data_dir() / "prefect"
    token = control.host_token(host)
    prefect_io.configure(host.bridge.api_url, home, state_dir=state, api_key=token)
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
        api_key=token,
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

    log_settings_notices(chosen.config, chosen.host_config)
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
        str,
        typer.Argument(
            help="The Bridge's Prefect address, e.g. http://HOST:4210, or with --token the "
            "gateway's, e.g. https://HOST/api."
        ),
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
    token: Annotated[
        str | None,
        typer.Option(
            "--token",
            help="The host token for the gateway (`torca hosts token add`); `-` reads it from "
            "stdin. Kept in a 0600 file next to host.toml.",
        ),
    ] = None,
) -> None:
    """Make this machine a pool host: write host.toml, check it, say how to start it."""
    chosen = options(ctx)
    if token == "-":  # noqa: S105 - "read it from stdin", not a password
        token = sys.stdin.readline()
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
        token=token,
    )
    if chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    typer.echo(
        f"wrote {view.host_config} (host {view.host}, limit {view.limit}, scratch {view.scratch})"
    )
    if view.token_file:
        typer.echo(f"stored the gateway token in {view.token_file} (mode 0600)")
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


@app.command()
def drain(
    ctx: typer.Context,
    wait: Annotated[
        bool, typer.Option("--wait", help="Return only when the running jobs are finished.")
    ] = False,
    timeout: Annotated[str, typer.Option(help="How long --wait waits, e.g. 30m or 2h.")] = "2h",
    undrain: Annotated[bool, typer.Option("--undrain", help="Take new jobs again.")] = False,
) -> None:
    """Stop taking new jobs and let the running ones finish."""
    chosen = options(ctx)
    if wait and undrain:
        raise typer.BadParameter("cannot be used with --undrain", param_hint="--wait")
    try:
        timeout_s = parse_duration(timeout)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--timeout") from None
    view = control.drain(
        host_config_path=chosen.host_config, wait=wait, timeout_s=timeout_s, undrain=undrain
    )
    if chosen.json_output:
        emit_json(view)
    elif not chosen.quiet:
        state = "draining" if view.draining else "not draining"
        typer.echo(f"host {view.host}: {state}; unfinished jobs: {len(view.running)}")


service_app = typer.Typer(
    help="Run the worker as a service (systemd, or launchd on macOS).", no_args_is_help=True
)
app.add_typer(service_app, name="service")


def service_system() -> System:
    """The machine the service commands act on (tests replace it)."""
    return System()


@service_app.command("install")
def service_install(
    ctx: typer.Context,
    keep_awake: Annotated[
        bool, typer.Option("--keep-awake", help="macOS: run under `caffeinate -s`.")
    ] = False,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Print the file and commands; change nothing.")
    ] = False,
) -> None:
    """Install and start the worker as a service of this user."""
    chosen = options(ctx)
    view = control.service_install(
        system=service_system(),
        config_path=chosen.config,
        host_config_path=chosen.host_config,
        keep_awake=keep_awake,
        dry_run=dry_run,
    )
    if chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet and not dry_run:
        return
    if dry_run:
        typer.echo(f"would write {view.path}:\n\n{view.content}")
        for command in view.commands:
            typer.echo(f"would run: {command}")
        return
    typer.echo(f"wrote {view.path}")
    for command in view.commands:
        typer.echo(f"ran: {command}")
    for hint in view.hints:
        typer.echo(hint)


@service_app.command("uninstall")
def service_uninstall(
    ctx: typer.Context,
    purge: Annotated[
        bool,
        typer.Option(
            "--purge", help="Also remove host.toml, the state folder and this host's report."
        ),
    ] = False,
    yes: Annotated[bool, typer.Option("--yes", help="Do not ask for confirmation.")] = False,
) -> None:
    """Stop the worker service and remove it."""
    chosen = options(ctx)
    system = service_system()
    plan = None
    if purge:
        plan = control.purge_plan(config_path=chosen.config, host_config_path=chosen.host_config)
    if plan is not None and not yes:
        typer.echo(
            f"--purge removes {plan.host_config}, the folder {plan.state_dir} and the variable "
            f"{plan.variable} on {plan.api_url}",
            err=True,
        )
        typer.confirm("Remove them?", abort=True, err=True)
    view = control.service_uninstall(system=system, purge=plan)
    if chosen.json_output:
        emit_json(view)
        return
    if chosen.quiet:
        return
    typer.echo(f"removed {view.path}" if view.removed else f"no service file at {view.path}")
    for item in view.purged:
        typer.echo(f"purged {item}")


# ------------------------------------------------------------------------------------ upgrade


def upgrade_installer() -> upgrading.PackageInstaller:
    """What installs torca on this host (tests replace it). Raises ``UpgradeError``."""
    return upgrading.UvInstaller.from_uv()


def _bridge_minimum(api_url: str, token: str | None) -> str | None:
    try:
        install = control.connect(api_url, token).read_variable(prefect_io.INSTALL_VARIABLE)
    except prefect_io.PrefectError as exc:
        raise PrefectUnavailable(
            f"cannot read the Bridge's minimum worker version from {api_url}: {exc}"
        ) from None
    if not isinstance(install, dict):
        raise PrefectUnavailable(
            f"the Bridge has not published `{prefect_io.INSTALL_VARIABLE}`: "
            "run `torca bridge apply` on it first"
        )
    minimum = install.get("min_worker_version")
    return None if minimum is None else str(minimum)


def _service_present(system: System) -> service.Kind | None:
    try:
        kind = system.kind
    except service.ServiceError:
        return None
    return kind if service.service_path(kind, system).exists() else None


def _upgrade_host(
    chosen: CliOptions,
    system: System,
    kind: service.Kind,
    timeout_s: float,
    installer: upgrading.PackageInstaller,
) -> upgrading.UpgradeHost:
    def guarded(action: Callable[[], object]) -> None:
        try:
            action()
        except ControlError as exc:
            raise upgrading.UpgradeError(str(exc)) from None

    def drain() -> None:
        guarded(
            lambda: control.drain(
                host_config_path=chosen.host_config, wait=True, timeout_s=timeout_s
            )
        )

    def undrain() -> None:
        guarded(lambda: control.drain(host_config_path=chosen.host_config, undrain=True))

    def check() -> str:
        # The command the installer just installed, not the one running this upgrade (a dev
        # venv, `python -m torca` or another install earlier on PATH would check the old code).
        argv = upgrading.check_command(
            installer.executable,
            config=chosen.config.absolute() if chosen.config else None,
            host_config=chosen.host_config.absolute() if chosen.host_config else None,
        )
        return upgrading.run_check(argv)

    return upgrading.UpgradeHost(
        draining=lambda: (paths.state_dir() / DRAIN_FILE).exists(),
        drain=drain,
        undrain=undrain,
        check=check,
        restart=lambda: upgrading.restart_service(kind, system),
    )


@app.command()
def upgrade(
    ctx: typer.Context,
    version: Annotated[
        str | None,
        typer.Option("--version", help="The torca version to install (default: the newest)."),
    ] = None,
    timeout: Annotated[
        str, typer.Option(help="How long to wait for the running jobs, e.g. 30m or 2h.")
    ] = "2h",
) -> None:
    """Drain, install a torca version, check it and restart; roll back if the check fails."""
    chosen = options(ctx)
    try:
        timeout_s = parse_duration(timeout)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--timeout") from None
    system = service_system()
    kind = _service_present(system)
    try:
        upgrading.check_target(version)
    except upgrading.UpgradeError as exc:
        raise PolicyRefused(str(exc)) from None
    if kind is None:
        typer.echo("this host runs no worker service; upgrade it by hand:", err=True)
        for line in upgrading.manual_steps(version):
            typer.echo(f"  {line}", err=True)
        raise PolicyRefused(
            "no worker service on this host (install one with `torca worker service install`)"
        )
    host = load_host_config(chosen.host_config)
    minimum = _bridge_minimum(host.bridge.api_url, control.host_token(host))
    if version is not None and upgrading.below_minimum(version, minimum):
        raise PolicyRefused(f"the Bridge needs torca {minimum} or newer; {version} is lower")
    try:
        installer = upgrade_installer()
    except upgrading.UpgradeError as exc:
        raise PolicyRefused(str(exc)) from None

    def show(step: upgrading.Step) -> None:
        if not chosen.json_output and not chosen.quiet:
            typer.echo(f"{step.name}: {'ok' if step.ok else 'FAILED'}  {step.detail}".rstrip())

    result = upgrading.upgrade(
        version,
        installer=installer,
        host=_upgrade_host(chosen, system, kind, timeout_s, installer),
        state_dir=paths.state_dir(),
        minimum=minimum,
        on_step=show,
    )
    if chosen.json_output:
        emit_json(redact_model(result))
    if result.outcome == "rolled_back":
        raise ChecksFailed(f"{result.target} failed; rolled back to {result.installed}")
    if not result.ok:
        raise ChecksFailed(f"the upgrade to {result.target} failed; see the steps above")
    if not chosen.json_output and not chosen.quiet:
        typer.echo(f"torca {result.installed} is running")
