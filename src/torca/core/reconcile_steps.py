"""Extra reconcile steps: Bridge-side periodic jobs that plug into the reconcile pass.

The reconcile pass (:mod:`torca.core.reconcile`) is the Bridge's single, serial, retrying loop.
Periodic jobs that are not one of its built-in repairs run there too, as **steps**, without editing
the pass itself.

**Adding a step.** Add a module to the package :mod:`torca.core.steps` that defines::

    def step(ctx: StepContext) -> None: ...

Nothing else needs to change: the pass discovers the package's modules with
:func:`pkgutil.iter_modules` and runs every step once per pass, after its built-in checks, sorted
by module name. A module whose name starts with ``_`` is skipped (use it for shared helpers).

**Error isolation.** Each step is imported lazily and called on its own. If importing or running
it raises, the pass logs it, lists it in :attr:`~torca.core.reconcile.ReconcileOutcome.skipped`
as ``step <module>: <reason>`` and goes on with the next step. A step never stops the pass.

**Rules for a step.**

- **Idempotent.** The pass runs again every ``[reconcile] interval_s`` and after a crash, so a
  second run over the same state must do nothing. Change the state you acted on, or record it
  with ``ctx.repair`` (whose event dedup key is ``<kind>:<ref>``) and check it first.
- **Never block.** No wait longer than one HTTP call with a timeout: no sleeps, polls or retry
  loops. What is not ready now is looked at again next pass.
- **A failed call is not evidence.** Raise (or return) rather than act on an answer from a call
  that failed; the pass reports the step as skipped.

:class:`StepContext` gives a step the pass's I/O (``deps``), its clock reading (``now``) and the
pass's way to send a notice (``notice``) and record a repair (``repair``).
"""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from torca.core.pull_snapshots import PassPulls
    from torca.core.reconcile import ReconcileDeps
    from torca.plugins import Notification

STEPS_PACKAGE = "torca.core.steps"
"""The package whose public modules are the steps."""


@dataclass(frozen=True)
class StepContext:
    """What a step gets from the pass that runs it."""

    deps: ReconcileDeps
    """The pass's I/O: config, tracker, store, Prefect, notifiers."""
    now: datetime
    """The pass's clock reading (timezone-aware); use it rather than reading the clock again."""
    notice: Callable[[Notification], None]
    """Send a notice that the step has decided is due (no cooldown is applied)."""
    repair: Callable[[str, str, str], None]
    """``repair(kind, ref, detail)``: record a repair in the outcome, the log and as the event
    ``reconcile.<kind>`` with dedup key ``<kind>:<ref>``."""
    pulls: PassPulls | None = None
    """The pass's publishers and open pull request snapshots (one read per repository and
    pass, :mod:`torca.core.pull_snapshots`); None outside a pass."""


def step_modules(package: str | None = None) -> list[str]:
    """The dotted module names of the steps in ``package`` (default :data:`STEPS_PACKAGE`),
    sorted by module name.

    Only lists the modules; nothing is imported but the package itself.
    """
    package = package or STEPS_PACKAGE
    pkg = importlib.import_module(package)
    names = sorted(
        info.name for info in pkgutil.iter_modules(pkg.__path__) if not info.name.startswith("_")
    )
    return [f"{package}.{name}" for name in names]


def load_step(module: str) -> Callable[[StepContext], None]:
    """Import ``module`` and return its ``step`` function."""
    step: Callable[[StepContext], None] = importlib.import_module(module).step
    return step
