"""``queue.pause``: no new ticket of the queue starts; the same as ``torca pause queue:<q>``."""

from __future__ import annotations

from collections.abc import Mapping

from torca.cloud.commands._queue_pause import live_queue
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals, record
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.queues import PauseQueueArgs
from torca.control import pauses
from torca.model import PauseScope


class PauseQueue(RequestHandler[PauseQueueArgs]):
    NAME = PauseQueueArgs.NAME
    SCOPE = PauseQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = PauseQueueArgs

    def run(
        self, ctx: RequestContext, args: PauseQueueArgs, expect: Mapping[str, object]
    ) -> dict[str, object]:
        request = ctx.request
        who = request.created_by
        with queue_refusals():
            queue = live_queue(ctx.config_path, args.queue, expect)
            done = pauses.pause(
                ctx.config_path,
                PauseScope("queue", queue.id),
                reason=f"from torca Cloud: requested by {who} (request {request.id})",
                set_by=who,
            )
        record(ctx, "cloud.queue_paused", queue.id)
        # Undo: ``queue.resume``.
        return {
            "queue": queue.id,
            "name": queue.name,
            "paused": True,
            "since": done.pause.since.isoformat(),
        }
