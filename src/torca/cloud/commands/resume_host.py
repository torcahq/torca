"""``resume_host``: lift the pause of scope ``host:H`` and no other (``torca resume host:H``)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from torca.cloud.registry import RequestContext, RequestHandler
from torca.contracts.cloud.requests.host_actions import ResumeHostArgs
from torca.control import NotFound, pauses


class ResumeHost(RequestHandler[ResumeHostArgs]):
    NAME = ResumeHostArgs.NAME
    SCOPE = ResumeHostArgs.SCOPE
    SETTING = "host_actions"
    EVENT = "cloud.host_resumed"
    Args = ResumeHostArgs

    def run(
        self, ctx: RequestContext, args: ResumeHostArgs, expect: Mapping[str, Any]
    ) -> dict[str, Any]:
        try:
            lifted = pauses.resume_host(ctx.config_path, args.host).removed
        except NotFound:
            lifted = []
        return {"host": args.host, "lifted": bool(lifted)}

    def event_data(self, args: ResumeHostArgs, result: Mapping[str, Any]) -> dict[str, Any]:
        return {"host": args.host}
