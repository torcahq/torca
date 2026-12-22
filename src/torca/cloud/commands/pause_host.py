"""``pause_host``: no new work starts on one worker; the same as ``torca pause host:H``."""

from __future__ import annotations

from typing import Any

from torca.cloud.commands._host import host_errors
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.messages import Expect
from torca.contracts.cloud.requests.host_actions import PauseHostArgs
from torca.control import pauses
from torca.model import PauseScope


class PauseHost(RequestHandler[PauseHostArgs]):
    NAME = PauseHostArgs.NAME
    SCOPE = PauseHostArgs.SCOPE
    SETTING = "host_actions"
    Args = PauseHostArgs

    def run(self, ctx: RequestContext, args: PauseHostArgs, expect: Expect) -> dict[str, Any]:
        request = ctx.request
        who = request.created_by
        with host_errors():
            done = pauses.pause(
                ctx.config_path,
                PauseScope("host", args.host),
                reason=f"from torca Cloud: requested by {who} (request {request.id})",
                set_by=who,
                known_host_only=True,
            )
        ctx.record_event(
            "cloud.host_paused",
            {"host": args.host, "request_id": request.id, "requested_by": who},
        )
        return {
            "host": args.host,
            "paused": True,
            "since": done.pause.since.isoformat(),
            # Undo: ``resume_host`` with this as ``expect.pause_changed_at``.
            "changed_at": done.pause.changed_at.isoformat(),
        }
