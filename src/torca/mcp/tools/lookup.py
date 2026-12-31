"""``repos_list``, ``queues_list`` and ``plan_show``: where a ticket can go and what starts next.

Each tool calls one :mod:`torca.control` function, the one the command line uses, and only
shapes the answer. Nothing here writes. The text of a wait reason that names a file comes from
a ticket's ``touches``, written by others: it is returned quoted.
"""

from typing import TYPE_CHECKING, Any

from torca.control import forecast as forecast_control
from torca.control import queues as queues_control
from torca.control import repos as repos_control
from torca.mcp.common import quote_untrusted, read_only, tool_errors

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer

#: The line that ends ``torca_guide``.
GUIDE_LINE = (
    "To look before you write: repos_list (repositories, base branch, defaults), queues_list "
    "(queues, limits, pauses) and plan_show (what starts next and what is held back)."
)


def repos_list(config_path: str | None) -> dict[str, Any]:
    """Every repository with its address, base branch, queue, ticket defaults and pause."""
    with tool_errors():
        view = repos_control.summarize_repos(config_path)
    return view.model_dump(mode="json")


def queues_list(config_path: str | None, tag: list[str] | None = None) -> dict[str, Any]:
    """Every queue with priority, weight, limit, counts, pause, whether it is closed and its tags;
    ``tag``: only queues that have all of these tags."""
    with tool_errors():
        view = queues_control.summarize_queues(config_path, tags=tag or ())
    return view.model_dump(mode="json")


def plan_show(
    config_path: str | None,
    repo: str | None = None,
    queue: str | None = None,
    limit: int = forecast_control.PLAN_LIMIT_DEFAULT,
) -> dict[str, Any]:
    """What the last pass starts next and the held-back tickets with the reason of each."""
    with tool_errors():
        view = forecast_control.plan(config_path, repo=repo, queue=queue, limit=limit)
    out = view.model_dump(mode="json")
    for row in out["held_back"]:
        reason = row["reason"]
        if reason["path"] is not None:  # the file comes from a ticket's text
            reason["path"] = quote_untrusted(reason["path"])
        if reason["text"] is not None:  # overlap names a file; other codes hold failure text
            reason["text"] = quote_untrusted(reason["text"])
    if view.at is None:
        out["note"] = (
            "the Bridge has not run an intake pass yet, so nothing is planned; "
            "try again after the intake has run"
        )
    elif view.stale:
        out["note"] = (
            "the last pass is old (see age_s): the places and the reasons are old too; "
            "ask a person to check that the Bridge is running"
        )
    else:
        out["note"] = None
    return out


def register(server: "MCPServer", config_path: str | None) -> None:
    @server.tool(name="repos_list", annotations=read_only())
    def repos_list_tool() -> dict[str, Any]:
        """Repositories: name, address, base branch, queue, defaults a ticket gets, pause."""
        return repos_list(config_path)

    @server.tool(name="queues_list", annotations=read_only())
    def queues_list_tool(tag: list[str] | None = None) -> dict[str, Any]:
        """Queues: priority, weight, limit, running, ready and held counts, paused, closed, tags.

        `tag` (optional list): only queues that have all of these tags. Tags decide nothing."""
        return queues_list(config_path, tag)

    @server.tool(name="plan_show", annotations=read_only())
    def plan_show_tool(
        repo: str | None = None,
        queue: str | None = None,
        limit: int = forecast_control.PLAN_LIMIT_DEFAULT,
    ) -> dict[str, Any]:
        """The last pass: what starts next and what is held back and why (limit 1 to 100)."""
        return plan_show(config_path, repo, queue, limit)
