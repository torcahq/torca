"""``resume_host``: lift the pause of ``host:<host>`` and no other; ``torca resume host:H``."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.commands._host import host_errors
from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.host_actions import ResumeHostArgs
from torca.control import NotFound, pauses


class ResumeHost(RequestHandler[ResumeHostArgs]):
    NAME = ResumeHostArgs.NAME
    SCOPE = ResumeHostArgs.SCOPE
    SETTING = "host_actions"
    Args = ResumeHostArgs

    def run(
        self, ctx: RequestContext, args: ResumeHostArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        request = ctx.request
        with host_errors():
            try:
                lifted = pauses.resume_host(ctx.config_path, args.host).removed
            except NotFound:
                lifted = []
        ctx.record_event(
            "cloud.host_resumed",
            {"host": args.host, "request_id": request.id, "requested_by": request.created_by},
        )
        return {"host": args.host, "lifted": bool(lifted)}
