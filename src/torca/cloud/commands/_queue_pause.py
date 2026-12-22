"""What ``queue.pause`` and ``queue.resume`` share (not a handler)."""

from __future__ import annotations

from collections.abc import Mapping

from torca.cloud.commands._common import same_time
from torca.cloud.registry import HandlerError
from torca.contracts.cloud.messages import RefusalCode
from torca.control import queues as control
from torca.control.queues import QueueView


def live_queue(config_path: str | None, queue_id: str, expect: Mapping[str, object]) -> QueueView:
    """The live queue ``queue_id`` (by id only), checked against ``expect.changed_at``."""
    view = control.show_queue(config_path, queue_id).queue
    if view.id != queue_id or view.deleted_at is not None:
        raise HandlerError(RefusalCode.CHANGED, f"no queue {queue_id!r}")
    changed_at = expect.get("changed_at")
    if changed_at is not None and not same_time(changed_at, view.changed_at):
        raise HandlerError(
            RefusalCode.CHANGED, f"queue {view.name!r} changed after it was shown; nothing was done"
        )
    return view
