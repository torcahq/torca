"""Forward lifecycle events to the ``[[events.sinks]]`` (:mod:`torca.sinks`)."""

from __future__ import annotations

from torca import sinks
from torca.core.reconcile_steps import StepContext


def step(ctx: StepContext) -> None:
    """Send each sink its next batch of events."""
    deps = ctx.deps
    if deps.config.events.sinks:
        sinks.forward(deps.config, deps.store, deps.installation_id())
