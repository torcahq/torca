"""Pruning old result branches from torca repos (``docs/repos.md``, "Pruning old result branches").

A result branch is ``<prefix>/<id>-<slug>/r<run>`` (:func:`torca.model.branch_name`), where
``<id>`` is the ticket id. Once its ticket is ``done`` or ``cancelled`` and has not changed for
``[repos] keep_days`` days, every run of it (``r1``, ``r2``, …) may go. Nothing else is ever pruned:
not a branch of a ticket in another state, of another project or of no known ticket, not the base
branch, not ``<prefix>/batch/…``.

A branch is deleted with ``git update-ref -d <ref> <old>``: a compare-and-swap against the commit
the plan saw, so a branch that moved since is kept. The entry's ``receive.denyDeletes`` and its
``pre-receive`` hook guard pushes only; they do not apply to this local ref update, and pruning
leaves them as they are, so a worker still cannot delete a branch.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from torca.codestore import CodeStore
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.model import ItemState
from torca.store import Ticket

__all__ = [
    "PRUNABLE_STATES",
    "PruneResult",
    "prune",
    "prune_entry",
    "prune_plan",
    "repos_projects",
]

PRUNABLE_STATES = frozenset({ItemState.DONE, ItemState.CANCELLED})
"""The ticket states whose result branches may be pruned."""

# ``<id>`` or ``<id>-<slug>``, then ``/r<run>``, below the prefix.
_RESULT = re.compile(r"^(?P<id>[0-9]+)(?:-[^/]*)?/r[1-9][0-9]*$")


@dataclass(frozen=True)
class PruneResult:
    """What :func:`prune` did in one entry.

    ``pruned`` lists the deleted branches (with ``dry_run``, those that would be deleted);
    ``changed`` maps a branch that was kept because it no longer pointed at the planned commit
    (or could not be deleted) to the reason.
    """

    entry: str
    dry_run: bool
    pruned: list[str] = field(default_factory=list)
    changed: dict[str, str] = field(default_factory=dict)


def repos_projects(config: TorcaConfig) -> dict[str, ProjectConfig]:
    """The projects whose publisher has ``type = "repos"``, by name (an entry has that name)."""
    return {
        name: project
        for name, project in sorted(config.projects.items())
        if (publisher := config.publishers.get(project.publisher)) and publisher.type == "repos"
    }


def _aware(moment: datetime) -> datetime:
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def _ticket_id(branch: str, prefix: str) -> int | None:
    """The ticket id in ``<prefix>/<id>-<slug>/r<run>``, or None for another shape."""
    if not branch.startswith(f"{prefix}/"):
        return None
    match = _RESULT.fullmatch(branch[len(prefix) + 1 :])
    return int(match["id"]) if match else None


def prune_plan(
    store: CodeStore,
    entry: str,
    project: ProjectConfig,
    now: datetime,
    keep_days: int,
    *,
    tickets: Iterable[Ticket],
    branches: Mapping[str, str] | None = None,
) -> list[str]:
    """The result branches of ``entry`` to prune, sorted.

    A branch under ``project.branch_prefix`` is pruned when its ticket (the id in the branch
    name, see :func:`torca.model.branch_name`, or the ticket whose stored ``branch`` it is)
    belongs to ``entry``'s project, is ``done`` or ``cancelled`` and was last updated more than
    ``keep_days`` days before ``now``; this takes every run of that ticket. ``keep_days == 0``
    prunes nothing. A ticket not in ``tickets`` counts as unknown, and its branches are kept.

    ``branches`` (branch → commit) is what :meth:`CodeStore.result_branches` returned, when the
    caller has already read it.
    """
    if keep_days <= 0:
        return []
    prefix = project.branch_prefix
    if branches is None:
        branches = store.result_branches(entry, prefix)
    cutoff = _aware(now) - timedelta(days=keep_days)
    mine = [t for t in tickets if t.project == entry]
    by_id = {t.id: t for t in mine}
    by_branch = {t.branch: t for t in mine if t.branch}
    batch = f"{prefix}/batch/"
    plan: list[str] = []
    for branch in branches:
        if branch == project.base_branch or branch.startswith(batch):
            continue
        ticket = by_branch.get(branch)
        if ticket is None:
            ticket_id = _ticket_id(branch, prefix)
            ticket = None if ticket_id is None else by_id.get(ticket_id)
        if (
            ticket is not None
            and ticket.state in PRUNABLE_STATES
            and _aware(ticket.updated_at) < cutoff
        ):
            plan.append(branch)
    return sorted(plan)


def prune(
    store: CodeStore, entry: str, branches: Mapping[str, str], *, dry_run: bool
) -> PruneResult:
    """Delete each branch of ``branches`` (branch → the commit it must still point at).

    Each delete is ``git update-ref -d refs/heads/<branch> <old>``, so a branch that moved since
    it was read is kept and listed in ``changed``. With ``dry_run`` nothing is deleted.
    """
    result = PruneResult(entry=entry, dry_run=dry_run)
    for branch, old in sorted(branches.items()):
        ref = f"refs/heads/{branch}"
        CodeStore._full_ref(ref)  # validates the name
        if dry_run:
            result.pruned.append(branch)
            continue
        done = store._git(entry, "update-ref", "-d", ref, old, check=False)
        if done.exit_code == 0:
            result.pruned.append(branch)
        else:
            reason = done.stderr_tail.strip().splitlines()
            result.changed[branch] = reason[-1] if reason else f"exit {done.exit_code}"
    return result


def prune_entry(
    store: CodeStore,
    entry: str,
    project: ProjectConfig,
    now: datetime,
    keep_days: int,
    *,
    tickets: Iterable[Ticket],
    dry_run: bool,
) -> PruneResult:
    """Plan and prune one entry; each delete is checked against the commit the plan saw.

    An entry that does not exist has nothing to prune. Raises :class:`CodeStoreError` when the
    entry cannot be read.
    """
    if not store.exists(entry):
        return PruneResult(entry=entry, dry_run=dry_run)
    branches = store.result_branches(entry, project.branch_prefix)
    plan = prune_plan(store, entry, project, now, keep_days, tickets=tickets, branches=branches)
    return prune(store, entry, {b: branches[b] for b in plan}, dry_run=dry_run)
