"""``queue.resume``: lift the pause of one queue; the same as ``torca resume queue:<q>``."""

from __future__ import annotations

from torca.cloud.commands._queue_pause import live_queue
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals, record
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.queues import ResumeQueueArgs
from torca.control import NotFound, pauses
from torca.model import PauseScope


class ResumeQueue(RequestHandler[ResumeQueueArgs]):
    NAME = ResumeQueueArgs.NAME
    SCOPE = ResumeQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = ResumeQueueArgs

    def run(self, ctx: RequestContext, args: ResumeQueueArgs, expect: Expect) -> dict[str, object]:
        with queue_refusals():
            queue = live_queue(ctx.config_path, args.queue, expect)
            try:
                removed = pauses.resume(
                    ctx.config_path,
                    PauseScope("queue", queue.id),
                    expect_mark=expect.pause_changed_at,
                ).removed
            except NotFound:
                removed = []
        # A pause that had run out was only still listed: lifting it changes nothing.
        lifted = next((p for p in removed if p.active), None)
        record(ctx, "cloud.queue_resumed", queue.id, lifted is not None)
        until = None if lifted is None else lifted.until
        # Undo: ``queue.pause`` with ``until`` when ``changed``, else nothing.
        return {
            "queue": queue.id,
            "name": queue.name,
            "paused": False,
            "changed": lifted is not None,
            "until": None if until is None else until.isoformat(),
        }
