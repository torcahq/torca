"""Reconcile step ``repos_prune``: prune old result branches from torca repos.

At most once a day per entry, prunes the result branches whose ticket is ``done`` or
``cancelled`` and older than ``[repos] keep_days`` (:mod:`torca.codestore_retention`). Each run
is remembered as the event ``repos.prune`` (``data.entry`` names the entry), also when nothing
was pruned; an entry whose last such event is less than a day old is skipped. Off when the pass
has no code store or ``keep_days = 0``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from torca.codestore import CodeStoreError
from torca.codestore_retention import PRUNABLE_STATES, prune_entry, repos_projects
from torca.core.reconcile_steps import StepContext
from torca.redact import redact
from torca.store import Store

EVENT = "repos.prune"
"""The event that records one run for one entry."""

EVERY = timedelta(days=1)
"""How often an entry is looked at."""


def _last_run(store: Store, entry: str) -> datetime | None:
    with store.read() as db:
        row = db.execute(
            "SELECT max(ts) FROM events WHERE type = ? AND json_extract(data_json, '$.entry') = ?",
            (EVENT, entry),
        ).fetchone()
    return datetime.fromisoformat(row[0]) if row and row[0] else None


def step(ctx: StepContext) -> None:
    deps = ctx.deps
    keep_days = deps.config.repos.keep_days
    if deps.code_store is None or keep_days == 0:
        return
    projects = repos_projects(deps.config)
    if not projects:
        return
    tickets = deps.store.list_tickets(PRUNABLE_STATES)
    failed: list[str] = []
    for name, project in projects.items():
        last = _last_run(deps.store, name)
        if last is not None and ctx.now - last < EVERY:
            continue
        try:
            result = prune_entry(
                deps.code_store, name, project, ctx.now, keep_days, tickets=tickets, dry_run=False
            )
        except (CodeStoreError, OSError) as error:
            failed.append(f"{name}: {redact(str(error))}")
            continue
        deps.store.append_event(
            EVENT, data={"entry": name, "pruned": result.pruned, "changed": result.changed}
        )
        if result.pruned:
            ctx.repair(
                "repos_prune",
                f"{name}:{ctx.now.astimezone(UTC):%Y-%m-%dT%H:%M:%SZ}",
                f"pruned {len(result.pruned)} result branch(es) of done or cancelled tickets "
                f"older than {keep_days} days",
            )
    if failed:
        raise CodeStoreError("; ".join(failed))
