"""``queue.resume``: lift the pause of one queue; the same as ``torca resume queue:<q>``."""

from __future__ import annotations

from collections.abc import Mapping

from torca.cloud.commands._queue_pause import live_queue
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals, record
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.queues import ResumeQueueArgs
from torca.control import pauses
from torca.model import PauseScope


class ResumeQueue(RequestHandler[ResumeQueueArgs]):
    NAME = ResumeQueueArgs.NAME
    SCOPE = ResumeQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = ResumeQueueArgs

    def run(
        self, ctx: RequestContext, args: ResumeQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        with queue_refusals():
            queue = live_queue(ctx.config_path, args.queue, expect)
            done = pauses.resume(ctx.config_path, PauseScope("queue", queue.id))
        record(ctx, "cloud.queue_resumed", queue.id)
        # Undo: ``queue.pause``.
        return {
            "queue": queue.id,
            "name": queue.name,
            "paused": False,
            "removed": len(done.removed),
        }
