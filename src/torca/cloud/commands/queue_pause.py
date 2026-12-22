"""``queue.pause``: no new ticket of the queue starts; the same as ``torca pause queue:<q>``.

A queue that is paused already keeps that pause, whoever set it (``changed`` false), so that an
Undo never lifts or changes an earlier pause.
"""

from __future__ import annotations

from torca.cloud.commands._queue_pause import live_queue
from torca.cloud.commands._queues import QUEUE_SETTING, queue_refusals, record
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.queues import PauseQueueArgs
from torca.control import pauses
from torca.model import PauseScope


class PauseQueue(RequestHandler[PauseQueueArgs]):
    NAME = PauseQueueArgs.NAME
    SCOPE = PauseQueueArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = PauseQueueArgs

    def run(self, ctx: RequestContext, args: PauseQueueArgs, expect: Expect) -> dict[str, object]:
        request = ctx.request
        who = request.created_by
        with queue_refusals():
            queue = live_queue(ctx.config_path, args.queue, expect)
            done = pauses.pause(
                ctx.config_path,
                PauseScope("queue", queue.id),
                reason=f"from torca Cloud: requested by {who} (request {request.id})",
                set_by=who,
                until=args.until,
                keep_held=True,
            )
        record(ctx, "cloud.queue_paused", queue.id, not done.kept)
        until = done.pause.until
        # Undo: ``queue.resume`` with ``changed_at`` as ``expect.pause_changed_at`` when
        # ``changed``, else nothing.
        return {
            "queue": queue.id,
            "name": queue.name,
            "paused": True,
            "changed": not done.kept,
            "since": done.pause.since.isoformat(),
            "changed_at": done.pause.changed_at.isoformat(),
            "until": None if until is None else until.isoformat(),
        }
