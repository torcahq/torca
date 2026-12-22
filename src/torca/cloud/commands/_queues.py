"""What the queue requests share (not a handler: modules starting with ``_`` are skipped)."""

from __future__ import annotations

import contextlib
import logging
import sqlite3
from collections.abc import Iterator, Mapping

from torca import queue_store
from torca.cloud.commands._common import same_time, sentence
from torca.cloud.registry import HandlerError, RequestContext
from torca.contracts.cloud.messages import RefusalCode
from torca.control import ControlError, NotFound
from torca.control.queues import QueueChangeView, QueueError
from torca.prefect_io import PrefectError
from torca.store import StoreError

log = logging.getLogger(__name__)

QUEUE_SETTING = "queue_actions"


@contextlib.contextmanager
def queue_refusals() -> Iterator[None]:
    """A refusal of the queue command (a name that is taken, reserved or not valid, the default
    queue, an unknown or deleted queue, a stale ``expect``) is ``refused`` with the command's
    sentence, code ``changed``. A store, disk or Prefect error stays ``failed``."""
    try:
        yield
    except (ControlError, QueueError) as error:
        cause = error.__cause__
        if isinstance(cause, (StoreError, sqlite3.Error, OSError, PrefectError)) and not isinstance(
            error, NotFound
        ):
            log.warning("a queue request failed: %s", error)
            raise HandlerError(RefusalCode.FAILED, sentence(str(error))) from None
        raise HandlerError(RefusalCode.CHANGED, sentence(str(error))) from None
    except PrefectError as error:
        raise HandlerError(RefusalCode.FAILED, sentence(str(error))) from None


def changed_guard(expect: Mapping[str, object]) -> queue_store.Guard | None:
    """Compares ``expect.changed_at``, when given, with the queue's ``changed_at`` inside the
    transaction of the change."""
    changed_at = expect.get("changed_at")
    if changed_at is None:
        return None

    def guard(queue: queue_store.Queue) -> None:
        if not same_time(changed_at, queue.changed_at):
            raise queue_store.QueueStale(
                f"queue {queue.name!r} changed after it was shown; nothing was changed"
            )

    return guard


def view_result(view: QueueChangeView, **extra: object) -> dict[str, object]:
    """The queue's id and name, whether anything was written, and ``extra`` (what Undo needs)."""
    return {
        "queue": view.queue.id,
        "name": view.queue.name,
        "changed": view.changed,
        "changed_at": view.queue.changed_at.isoformat(),
        **extra,
    }


def record(ctx: RequestContext, type_: str, queue_id: str, changed: bool = True) -> None:
    """The one Bridge event of a queue request that ran."""
    request = ctx.request
    ctx.record_event(
        type_,
        {
            "queue_id": queue_id,
            "changed": changed,
            "request_id": request.id,
            "requested_by": request.created_by,
        },
    )
