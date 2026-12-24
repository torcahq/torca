"""``torca status``: pauses, queues, jobs and hosts."""

from collections.abc import Sequence
from typing import Annotated

import typer

from torca.cli.common import emit_json, options
from torca.cli.pause import describe, reporting_errors
from torca.control import status as control

app = typer.Typer()


def _age(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 86400}d{seconds % 86400 // 3600}h"


def _table(rows: Sequence[tuple[str, ...]]) -> str:
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    return "\n".join(
        (
            "  " + "  ".join(f"{cell:<{width}}" for cell, width in zip(row, widths, strict=True))
        ).rstrip()
        for row in rows
    )


def _gb(value: float | None) -> str:
    return "-" if value is None else f"{value:.1f}G"


def _auth(runner: control.RunnerView) -> str:
    if runner.auth_failed_at is not None:
        return f"{runner.name}:login-failed"
    if not runner.authenticated:
        return f"{runner.name}:logged-out"
    return f"{runner.name}:ok" if runner.available else f"{runner.name}:unavailable"


def _jobs(view: control.StatusView) -> str:
    rows = [("TICKET", "PROJECT", "STATE", "PHASE", "HOST", "ROUTE", "AGE")]
    rows += [
        (
            job.ticket or job.job_key,
            job.project or "-",
            job.state,
            job.phase or "-",
            job.host or "-",
            job.route or "-",
            _age(job.age_s),
        )
        for job in view.jobs
    ]
    return _table(rows)


def _pct(value: float | None) -> str:
    return "-" if value is None else f"{value:.0f}%"


def _slots(host: control.HostView) -> str:
    """Used, effective and maximum slots; ``-`` for a maximum an older worker does not report."""
    top = "-" if host.slots_max is None else str(host.slots_max)
    return f"{host.slots_used}/{host.slots_limit}/{top}"


def _state(host: control.HostView) -> str:
    """``free``, or why the host takes no new job (``busy: CPU 72 %``, ``draining`` ...)."""
    return host.reason or host.state


def _hosts(view: control.StatusView) -> str:
    rows = [
        (
            "HOST",
            "ACCEPTING",
            "CPU",
            "MEM",
            "SLOTS U/E/M",
            "SCRATCH FREE",
            "MEM FREE",
            "REPORT AGE",
            "AUTH",
            "STATE",
        )
    ]
    for host in view.hosts:
        accepting = "draining" if host.draining else "yes" if host.accepting else "no"
        rows.append(
            (
                host.host,
                accepting,
                _pct(host.cpu_pct),
                _pct(host.mem_pct),
                _slots(host),
                _gb(host.scratch_free_gb),
                _gb(host.memory_free_gb),
                _age(host.report_age_s) + (" (stale)" if host.stale else ""),
                " ".join(_auth(runner) for runner in host.runners) or "-",
                _state(host),
            )
        )
    return _table(rows)


def _usd(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def render_budgets(view: control.BudgetsView) -> str:
    """The text form of ``status --budgets``."""
    views = view.budgets
    if not views:
        return "Budgets:\n  none configured"
    rows = [("SCOPE", "WINDOW", "JOBS", "USD", "RESUMES AT")]
    rows += [
        (
            b.scope,
            b.window,
            f"{b.jobs}/{b.max_jobs if b.max_jobs is not None else '-'}",
            f"{b.usd:.2f}/{_usd(b.max_usd)}",
            b.resumes_at.isoformat(timespec="minutes") if b.resumes_at else "-",
        )
        for b in views
    ]
    return "Budgets:\n" + _table(rows)


def render(view: control.StatusView) -> str:
    """The text form of ``status``."""
    parts = ["Pauses:"]
    parts += [f"  {describe(pause)}" for pause in view.pauses] or ["  none"]
    parts += ["", "Unstarted runs per route:"]
    parts += [f"  {route.route}: {route.unstarted}" for route in view.routes]
    parts += ["", "Jobs:", _jobs(view) if view.jobs else "  none"]
    if view.truncated:
        parts.append("  (list incomplete: too many runs to read at once)")
    parts += ["", "Hosts:", _hosts(view) if view.hosts else "  no host reports"]
    if view.hosts:
        parts.append("  (SLOTS U/E/M: used, effective and most slots; - : not reported)")
    if view.held_up:
        parts += ["", "Held up by:"]
        parts += [
            f"  ticket {r.ticket} ({r.project}) {r.title}: {r.what}, {r.behind} waiting"
            for r in view.held_up
        ]
        more = (view.held_up_total or 0) - len(view.held_up)
        if more > 0:
            parts.append(f"  and {more} more")
    if view.merger is not None:
        parts += ["", "Merger:"]
        parts += [f"  {line}" for line in view.merger] or ["  no lane yet"]
    return "\n".join(parts)


@app.callback(invoke_without_command=True, subcommand_metavar="")
def status(
    ctx: typer.Context,
    json_output: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
    show_budgets: Annotated[
        bool, typer.Option("--budgets", help="Show what each budget used in its window instead.")
    ] = False,
) -> None:
    """Show pauses, queues, every unfinished job and the hosts."""
    chosen = options(ctx)
    if show_budgets:
        with reporting_errors():
            budgets = control.budgets(chosen.config)
        if json_output or chosen.json_output:
            emit_json(budgets)
        else:
            typer.echo(render_budgets(budgets))
        return
    with reporting_errors():
        view = control.status(chosen.config)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        typer.echo(render(view))
