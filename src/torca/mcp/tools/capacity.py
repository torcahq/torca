"""``capacity``: what the installation can take now."""

from typing import TYPE_CHECKING, Any

from torca.control import status as status_control
from torca.mcp.common import read_only, tool_errors

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer


def capacity(config_path: str | None) -> dict[str, Any]:
    """Routes and their waiting jobs, hosts with a fresh report, free slots and active pauses."""
    with tool_errors():
        view = status_control.status(config_path)
    hosts = [
        {
            "host": h.host,
            "accepting": h.accepting and not h.draining,
            "slots_used": h.slots_used,
            "slots_limit": h.slots_limit,
            "free_slots": max(0, h.slots_limit - h.slots_used),
            "runners": [r.name for r in h.runners if r.available and r.authenticated],
        }
        for h in view.hosts
        if not h.stale
    ]
    return {
        "routes": [r.model_dump(mode="json") for r in view.routes],
        "hosts": hosts,
        "free_slots": sum(h["free_slots"] for h in hosts if h["accepting"]),
        "pauses": [p.model_dump(mode="json") for p in view.pauses if p.active],
    }


def register(server: "MCPServer", config_path: str | None) -> None:
    @server.tool(name="capacity", annotations=read_only())
    def capacity_tool() -> dict[str, Any]:
        """Routes and their waiting jobs, hosts with a fresh report, free slots, active pauses."""
        return capacity(config_path)
