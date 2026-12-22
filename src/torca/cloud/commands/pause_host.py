"""``pause_host``: no new work starts on one worker, like ``torca pause host:H``."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.host_actions import PauseHostArgs
from torca.control import pauses
from torca.model import PauseScope


class PauseHost(RequestHandler[PauseHostArgs]):
    NAME = PauseHostArgs.NAME
    SCOPE = PauseHostArgs.SCOPE
    SETTING = "host_actions"
    EVENT = "cloud.host_paused"
    Args = PauseHostArgs

    def run(
        self, ctx: RequestContext, args: PauseHostArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        who = ctx.requested_by
        done = pauses.pause(
            ctx.config_path,
            PauseScope("host", args.host),
            reason=f"from torca Cloud: requested by {who} (request {ctx.request_id})",
            set_by=who,
            known_host_only=True,
        )
        return {"host": args.host, "paused": True, "since": done.pause.since.isoformat()}

    def event_data(self, args: PauseHostArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {"host": args.host}
