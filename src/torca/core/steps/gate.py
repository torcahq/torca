"""Reconcile step ``gate``: the merge gate (M2-E4-S4b, ``docs/gate.md``).

Runs :func:`torca.core.gate.gate_step` once per pass over the projects with
``[projects.<p>.gate] enabled = true``. The forge of a project is its ``promote_via`` publisher,
built as the pass builds publishers (``deps.publisher``, default
:func:`~torca.core.reconcile.bridge_publisher`, which loads the plug-in with
:func:`torca.plugins.load`), once per publisher and pass. A publisher that cannot be built, or
that is not a forge (it cannot read checks or merge), skips its projects; the step raises at the
end so the pass names them in ``skipped``.
"""

from __future__ import annotations

from typing import cast

from torca import plugins
from torca.core.gate import GateError, gate_step, gated_projects
from torca.core.reconcile import bridge_publisher
from torca.core.reconcile_steps import StepContext
from torca.forges import Forge, is_forge


class GateStepError(Exception):
    """One or more gated projects were skipped this pass."""


def step(ctx: StepContext) -> None:
    deps = ctx.deps
    if not gated_projects(deps.config):
        return
    build = deps.publisher or (lambda name: bridge_publisher(deps.config, name))
    forges: dict[str, Forge | str] = {}  # promote_via -> its forge, or why there is none
    failed: list[str] = []

    def build_forge(via: str) -> Forge | str:
        try:
            publisher = build(via)
        except (plugins.UnknownPluginError, plugins.PluginLoadError) as error:
            return f"promote_via {via!r}: {error}"
        if publisher is None:
            return f"no publisher {via!r} (promote_via)"
        if not is_forge(publisher):
            return f"promote_via {via!r} is not a forge (it cannot merge)"
        return cast(Forge, publisher)

    def forge_for(project: str) -> Forge | None:
        via = deps.config.projects[project].promote_via
        if via is None:
            return None
        if via not in forges:
            forges[via] = build_forge(via)
        forge = forges[via]
        if isinstance(forge, str):
            failed.append(f"{project}: {forge}")
            return None
        return forge

    try:
        gate_step(ctx, forge_for, deps.store, ctx.now)
    except GateError as error:
        failed.append(str(error))
    if failed:
        raise GateStepError("; ".join(failed))
