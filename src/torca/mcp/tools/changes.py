"""``changes_since``: what changed on tickets since a cursor, with an optional wait.

The tool calls :func:`torca.control.changes.changes_since` and shapes the answer; it writes
nothing. The wait runs in a worker thread and polls the store about once a second, so other tools
and the Bridge's writes are not held up; when the client goes away the wait is stopped.
Text of a change (a note, a pull request address) is written by others: it is quoted.
"""

import threading
from collections.abc import Callable
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any

import anyio

from torca.control import changes as changes_control
from torca.mcp.common import quote_untrusted, read_only, tool_errors, wait_slot

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer


def _shape(view: changes_control.ChangesView) -> dict[str, Any]:
    out = view.model_dump(mode="json", by_alias=True)
    for change in out["changes"]:
        if change["text"] is not None:
            change["text"] = quote_untrusted(change["text"])
    return out


def changes_since(
    config_path: str | None,
    cursor: str | None = None,
    tickets: list[int] | None = None,
    group: str | None = None,
    queue: str | None = None,
    repo: str | None = None,
    batch: str | None = None,
    limit: int = changes_control.LIMIT_DEFAULT,
    wait_s: int = 0,
    stop: threading.Event | None = None,
) -> dict[str, Any]:
    """The changes since ``cursor`` (see :func:`torca.control.changes.changes_since`)."""
    with tool_errors():
        view = changes_control.changes_since(
            config_path,
            cursor=cursor,
            tickets=tickets,
            group=group,
            queue=queue,
            repo=repo,
            batch=batch,
            limit=limit,
            wait_s=wait_s,
            stop=stop,
        )
    return _shape(view)


def register(server: "MCPServer", config_path: str | None) -> None:
    @server.tool(name="changes_since", annotations=read_only())
    async def changes_since_tool(
        cursor: str | None = None,
        tickets: list[int] | None = None,
        group: str | None = None,
        queue: str | None = None,
        repo: str | None = None,
        batch: str | None = None,
        limit: int = changes_control.LIMIT_DEFAULT,
        wait_s: int = 0,
    ) -> dict[str, Any]:
        """What changed since `cursor` (none: start now). One filter of tickets, group, queue,
        repo or batch; limit 1 to 200; wait_s 0 to 50 returns early on a change."""
        stop = threading.Event()
        slot = wait_slot() if wait_s > 0 else nullcontext()
        call: Callable[[], dict[str, Any]] = lambda: changes_since(  # noqa: E731
            config_path, cursor, tickets, group, queue, repo, batch, limit, wait_s, stop
        )
        try:
            with slot:
                return await anyio.to_thread.run_sync(call, abandon_on_cancel=True)
        finally:
            stop.set()  # a client that went away ends the wait
