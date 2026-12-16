"""Named fault hooks for chaos tests (SPEC §12.2, cases C1 and C7).

Production code calls :func:`hit` at the points where a crash would hurt, for example
``hit("intake.after_claim")``. With ``TORCA_FAULTS`` unset (or empty) that is a no-op. A test
sets ``TORCA_FAULTS`` to a JSON object that maps a point name to an action::

    TORCA_FAULTS='{"intake.after_claim": "kill"}'

Actions: ``raise`` (raise :class:`FaultInjected`), ``kill`` (SIGKILL the calling process's own
process group, like a power cut for the whole worker) and ``sleep:<seconds>``. The variable is read
at every call, so a test can change it with ``monkeypatch.setenv``.

``kill`` takes down every process in the caller's group, **including a pytest run that calls it
directly**. Only trigger it in a child started in its own session (``ProcessHost`` does that).
"""

from __future__ import annotations

import json
import os
import signal
import time
from typing import Any

__all__ = ["ENV_VAR", "FaultInjected", "hit"]

ENV_VAR = "TORCA_FAULTS"


class FaultInjected(RuntimeError):
    """Raised by the ``raise`` action."""

    def __init__(self, point: str) -> None:
        super().__init__(f"fault injected at {point}")
        self.point = point


def _plan() -> dict[str, Any]:
    raw = os.environ.get(ENV_VAR, "").strip()
    if not raw:
        return {}
    try:
        plan = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"{ENV_VAR} is not valid JSON: {exc}") from exc
    if not isinstance(plan, dict):
        raise ValueError(f"{ENV_VAR} must be a JSON object of point -> action")
    return plan


def hit(point: str) -> None:
    """Carry out the action planned for ``point``, if any."""
    action = _plan().get(point)
    if action is None:
        return
    if action == "raise":
        raise FaultInjected(point)
    if action == "kill":
        os.killpg(os.getpgrp(), signal.SIGKILL)
        time.sleep(60)  # pragma: no cover - the signal arrives before this
        return  # pragma: no cover
    if isinstance(action, str) and action.startswith("sleep:"):
        try:
            seconds = float(action.removeprefix("sleep:"))
        except ValueError:
            raise ValueError(f"bad fault action {action!r} for {point}") from None
        time.sleep(seconds)
        return
    raise ValueError(f"unknown fault action {action!r} for {point}")
