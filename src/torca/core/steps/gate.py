"""Reconcile step ``gate``: the merge gate (:mod:`torca.core.gate`, ``docs/gate.md``).

Runs :func:`~torca.core.gate.gate_step` for the projects with ``[projects.<p>.gate] enabled``.
The forge of a project is its ``promote_via`` publisher, built as ``torca promote`` builds it
(:func:`torca.plugins.load` with the publisher's write credentials), once per publisher and pass.
A publisher that cannot be loaded, or is not a forge, skips its projects; the step then raises so
the pass names it in ``skipped``.
"""

from __future__ import annotations

from typing import Any, cast

from torca import plugins
from torca.config.schema import TorcaConfig
from torca.core.gate import GateError, gate_step, gated_projects
from torca.core.reconcile_steps import StepContext
from torca.forges import Forge, is_forge
from torca.publishers.github_app import app_kwargs


class _Forges:
    """The forges of the ``promote_via`` publishers, built once per pass."""

    def __init__(self, config: TorcaConfig) -> None:
        self.config = config
        self.built: dict[str, Forge | None] = {}
        self.failed: list[str] = []

    def for_project(self, project: str) -> Forge | None:
        name = self.config.projects[project].promote_via
        if name is None:
            return None
        if name not in self.built:
            self.built[name] = self._build(project, name)
        return self.built[name]

    def _build(self, project: str, name: str) -> Forge | None:
        cfg = self.config.publishers.get(name)
        if cfg is None:
            self.failed.append(f'{project}: no publisher "{name}" (promote_via)')
            return None
        try:
            cls = plugins.load("publisher", cfg.type)
        except (plugins.UnknownPluginError, plugins.PluginLoadError) as error:
            self.failed.append(f'{project}: promote_via "{name}": {error}')
            return None
        if not is_forge(cls):
            self.failed.append(
                f'{project}: promote_via "{name}" has type "{cfg.type}", which is not a forge'
            )
            return None
        kwargs: dict[str, Any] = app_kwargs(cfg)
        if cfg.api_url:
            kwargs["api_url"] = cfg.api_url
        return cast("Forge", cls(**kwargs))


def step(ctx: StepContext) -> None:
    """One gate pass over every gated project."""
    config = ctx.deps.config
    if not gated_projects(config):
        return
    forges = _Forges(config)
    failed: list[str] = []
    try:
        gate_step(ctx, forges.for_project, ctx.deps.store, ctx.now)
    except GateError as error:
        failed.append(str(error))
    failed[:0] = forges.failed
    if failed:
        raise GateError("; ".join(failed))
