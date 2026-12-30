"""The guide: ``torca_guide``, the ``torca://guide`` resource and the ``plan_to_tickets`` prompt."""

from typing import TYPE_CHECKING

from torca.cli.ticket_guide import _text as guide_text
from torca.cli.ticket_guide import guide
from torca.config.load import load_config
from torca.mcp.common import read_only, tool_errors
from torca.mcp.tools.lookup import GUIDE_LINE
from torca.redact import redact_model

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

GUIDE_URI = "torca://guide"


def guide_document(config_path: str | None) -> str:
    """The text of ``torca ticket guide``."""
    with tool_errors():
        return guide_text(redact_model(guide(load_config(config_path)))).rstrip("\n") + (
            "\n\n" + GUIDE_LINE
        )


def plan_prompt(plan: str) -> str:
    """The ``plan_to_tickets`` prompt."""
    return (
        "Turn the plan below into torca tickets.\n\n"
        "1. Call torca_guide (or read torca://guide) to learn the story file format, the "
        "required sections and the projects of this installation.\n"
        "2. Write one torca.tickets/1 story file: one ticket per small, independent change, "
        "each body with every required section, `after` for tickets that need another first.\n"
        "3. Call tickets_validate with the file and fix every error it reports.\n"
        "4. Call capacity if the size of the work matters, then tickets_add.\n"
        "5. Report the batch id: the tickets stay held until a person approves them.\n\n"
        f"The plan:\n\n{plan}"
    )


def register(server: "MCPServer", config_path: str | None) -> None:
    @server.tool(annotations=read_only())
    def torca_guide() -> str:
        """How to write a story file (torca.tickets/1) for this installation."""
        return guide_document(config_path)

    @server.resource(GUIDE_URI, name="guide", mime_type="text/plain")
    def guide_resource() -> str:
        """The story file guide of this installation (same text as torca_guide)."""
        return guide_document(config_path)

    @server.prompt()
    def plan_to_tickets(plan: str) -> str:
        """Turn a plan into held torca tickets with the torca tools."""
        return plan_prompt(plan)
