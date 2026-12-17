"""Reconcile step ``gate``: the merge gate (``docs/gate.md``, :mod:`torca.core.gate`).

Each pass merges at most one pull request per gated project (``[projects.<p>.gate] enabled``),
the head of its queue, once its CI checks are green; red checks block the ticket. The forge is the
project's ``promote_via`` publisher (:func:`~torca.core.gate.gate_forge`), built once per pass.
Projects without the gate are not touched. A merged ticket stays ``in_review`` until the built-in
check (f) of a later pass sees the pull request merged and marks it ``done``.

Projects with ``mode = "batch"`` run the batch train instead (:mod:`torca.core.train_jobs`).
"""

from __future__ import annotations

from torca.core.gate import GateError, gate_forge, gate_step, gated_projects
from torca.core.reconcile_steps import StepContext
from torca.core.train_jobs import TrainError, batch_projects, train_step
from torca.forges import Forge


def step(ctx: StepContext) -> None:
    """One gate pass; raises :class:`~torca.core.gate.GateError` naming the projects that failed."""
    config = ctx.deps.config
    serial, batch = gated_projects(config), batch_projects(config)
    if not serial and not batch:
        return

    def forge_for(project: str) -> Forge | None:
        return gate_forge(config, project)

    errors: list[str] = []
    if serial:
        try:
            gate_step(ctx, forge_for, ctx.deps.store, ctx.now)
        except GateError as exc:
            errors.append(str(exc))
    if batch:
        try:
            train_step(ctx, forge_for)
        except TrainError as exc:
            errors.append(str(exc))
    if errors:
        raise GateError("; ".join(errors))
