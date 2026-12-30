"""``project.set``: refused. A project's share, limit and queue are settings of the queue now.

An older web app still sends it; the answer says where the setting went (``queue.set`` for the
weight and ``max_running``, ``queue.assign`` for the queue of a repository), and nothing is
written, so a refusal has no event.
"""

from __future__ import annotations

from torca.cloud.commands._queues import QUEUE_SETTING
from torca.cloud.registry import HandlerError, RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect, RefusalCode
from torca.contracts.cloud.requests.projects import SetProjectArgs

MOVED = (
    "project.set is not available: the setting moved to the queue. Use queue.set for the share "
    "(weight), the limit (max_running), the budget windows and the base branch, and "
    "queue.assign to choose the queue of a repository"
)


class SetProject(RequestHandler[SetProjectArgs]):
    NAME = SetProjectArgs.NAME
    SCOPE = SetProjectArgs.SCOPE
    SETTING = QUEUE_SETTING
    Args = SetProjectArgs

    def run(self, ctx: RequestContext, args: SetProjectArgs, expect: Expect) -> dict[str, object]:
        raise HandlerError(
            RefusalCode.CHANGED,
            MOVED,
            result={
                "moved_to": "queue",
                "use": {"queue.set": ["weight", "max_running", "base"], "queue.assign": ["queue"]},
            },
        )
