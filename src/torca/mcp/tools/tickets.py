"""The ticket tools: check and add story files, find, list and show tickets."""

from typing import TYPE_CHECKING, Any

from torca.control import find as find_control
from torca.control import storyimport, ticket_summary
from torca.control import waits as waits_control
from torca.mcp.common import (
    adds,
    allowed_repos,
    mcp_creator,
    quote_untrusted,
    read_only,
    tool_errors,
)
from torca.model import ItemState
from torca.redact import redact, redact_model
from torca.storyfile import StoryFileError

if TYPE_CHECKING:
    from mcp.server.mcpserver import MCPServer


def _problems(error: StoryFileError) -> list[dict[str, str]]:
    return [
        {"ref": p.ref, "field": p.field, "message": redact(p.message), "text": redact(str(p))}
        for p in error.problems
    ]


def _warnings(plan: storyimport.ImportPlan) -> list[dict[str, str]]:
    return [
        {"ref": p.ref, "field": p.field, "message": redact(p.message), "text": redact(str(p))}
        for p in plan.warnings
    ]


def validate(config_path: str | None, story_file: str) -> dict[str, Any]:
    """Check a story file; ``errors`` is empty when it can be added."""
    with tool_errors():
        try:
            plan = storyimport.read(
                config_path,
                "mcp",
                text=story_file,
                may_register=False,
                allowed_repos=allowed_repos(),
            )
        except StoryFileError as error:
            return {"valid": False, "errors": _problems(error)}
        preview = storyimport.preview(plan, approve=False)
    return {
        "valid": True,
        "errors": [],
        "warnings": _warnings(plan),
        "tickets": preview.model_dump(mode="json")["tickets"],
        # The tickets that would share one new queue (it has no name yet); empty without one.
        "new_queue": preview.new_queue,
    }


def add(config_path: str | None, story_file: str) -> dict[str, Any]:
    """Add every ticket of a story file, ``held``, or none of them."""
    with tool_errors():
        try:
            plan = storyimport.read(
                config_path,
                "mcp",
                text=story_file,
                may_register=False,
                allowed_repos=allowed_repos(),
            )
        except StoryFileError as error:
            return {"added": False, "errors": _problems(error)}
        # Read before adding: once added, the tickets would be their own rivals.
        waits = {
            ref: redact_model(w).model_dump(mode="json")
            for ref, w in waits_control.check(plan).items()
        }
        # Never approve: a person does that with `torca ticket approve --batch`.
        view = storyimport.create(plan, approve=False, created_by=mcp_creator())
    refs = view.model_dump(mode="json")["refs"]
    return {
        "added": True,
        "state": ItemState.HELD.value,
        "batch": view.batch,
        "tickets": view.tickets,
        "refs": refs,
        "would_wait_for": {ref: w["would_wait_for"] for ref, w in waits.items()},
        "wait_notes": {ref: w["wait_notes"] for ref, w in waits.items()},
        "created": sum(1 for r in refs.values() if r["created"]),
        "warnings": _warnings(plan),
        "ticket_queues": view.ticket_queues,
        "queues": [q.model_dump(mode="json") for q in view.queues],
        "approve_with": (
            None if view.batch is None else f"torca ticket approve --batch {view.batch}"
        ),
    }


def find(
    config_path: str | None,
    repo: str | None = None,
    queue: str | None = None,
    state: list[str] | None = None,
    group: str | None = None,
    external_ref: str | None = None,
    branch: str | None = None,
    pr: str | int | None = None,
    batch: str | None = None,
    limit: int = find_control.LIMIT_DEFAULT,
    offset: int = 0,
) -> dict[str, Any]:
    """A page of short rows, newest change first, with the total and the counts per state."""
    with tool_errors():
        page = find_control.find_tickets(
            config_path,
            states=state or (),
            repo=repo,
            queue=queue,
            group=group,
            external_ref=external_ref,
            branch=branch,
            pr=pr,
            batch=batch,
            limit=limit,
            offset=offset,
        )
    return page.model_dump(mode="json")


def list_tickets(
    config_path: str | None,
    state: list[str] | None = None,
    project: str | None = None,
    batch: str | None = None,
    limit: int = find_control.LIMIT_DEFAULT,
) -> dict[str, Any]:
    """The first ``limit`` tickets by priority, as short rows, and how many match."""
    with tool_errors():
        page = find_control.find_tickets(
            config_path,
            states=state or (),
            repo=project,
            batch=batch,
            limit=limit,
            order="priority",
            check_repo=False,
        )
    return page.model_dump(mode="json", include={"total", "tickets"})


def show(
    config_path: str | None,
    ticket_id: int,
    include: list[str] | None = None,
    include_summary: bool = False,
) -> dict[str, Any]:
    """The short answer on one ticket and the parts ``include`` names; others' text is quoted."""
    wanted = list(include or [])
    if include_summary and "summary" not in wanted:
        wanted.append("summary")
    with tool_errors():
        found = ticket_summary.answer(config_path, ticket_id, wanted)
    data = found.summary.model_dump(mode="json")
    if data["failure"] is not None and data["failure"]["text"] is not None:
        data["failure"]["text"] = quote_untrusted(data["failure"]["text"])
    reason = data["reason"]
    if (
        reason is not None
        and reason["code"] == "blocked"
        and reason["text"] != ticket_summary.BLOCKED_TEXT
    ):
        reason["text"] = quote_untrusted(reason["text"])  # a flag: an agent wrote it
    if "body" in wanted:
        data["body"] = quote_untrusted(found.body or "")
    if "summary" in wanted:
        data["summary"] = (
            None if found.result_summary is None else quote_untrusted(found.result_summary)
        )
    if "report" in wanted:
        data["report"] = (
            None
            if found.report is None
            else {
                **found.report.model_dump(mode="json"),
                "text": quote_untrusted(found.report.text),
            }
        )
    if found.log is not None:
        data["log"] = {
            "text": None if found.log.text is None else quote_untrusted(found.log.text),
            "error": found.log.error,
        }
    if found.runs is not None:
        data["runs"] = [row.model_dump(mode="json") for row in found.runs]
        for row, run in zip(found.runs, data["runs"], strict=True):
            if row.failure is not None and row.failure.text is not None:
                run["failure"]["text"] = quote_untrusted(row.failure.text)
    if found.history is not None:
        lines = [f"{e.at.isoformat()} {e.kind}: {e.text}" for e in found.history]
        data["history"] = quote_untrusted("\n".join(lines))
    return data


def register(server: "MCPServer", config_path: str | None) -> None:
    @server.tool(annotations=read_only())
    def tickets_validate(story_file: str) -> dict[str, Any]:
        """Check a story file given as YAML or JSON text. Adds nothing; lists every error."""
        return validate(config_path, story_file)

    @server.tool(annotations=adds())
    def tickets_add(story_file: str) -> dict[str, Any]:
        """Add the tickets of a story file (YAML or JSON text), all or none, always held.

        Returns the batch id and the ticket id of each ref; refs says per ref the id, whether this
        call created it, and its state. A ticket whose external_ref exists is not added and not
        changed, so adding a file again is safe (batch is null when nothing was added). A person
        approves the batch. A call that names no queue puts all its tickets in one new
        queue with a generated name; the answer names it in queues. To put the tickets of later
        calls in the same queue, name it: queue: <that name>.
        """
        return add(config_path, story_file)

    @server.tool(annotations=read_only())
    def tickets_find(
        repo: str | None = None,
        queue: str | None = None,
        state: list[str] | None = None,
        group: str | None = None,
        external_ref: str | None = None,
        branch: str | None = None,
        pr: str | int | None = None,
        batch: str | None = None,
        limit: int = find_control.LIMIT_DEFAULT,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Find tickets, newest change first, as short rows (no text).

        Filters combine: repo, queue, state (a list), group, external_ref (your own id), branch,
        pr (a URL, or a number with repo), batch. limit is 1 to 100 (default 20); call again with
        next_offset as offset for more. Gives total, counts (per state, ignoring the state filter),
        tickets and next_offset. Use ticket_show for one ticket's text.
        """
        return find(
            config_path, repo, queue, state, group, external_ref, branch, pr, batch, limit, offset
        )

    @server.tool(annotations=read_only())
    def tickets_list(
        state: list[str] | None = None,
        project: str | None = None,
        batch: str | None = None,
        limit: int = find_control.LIMIT_DEFAULT,
    ) -> dict[str, Any]:
        """Older name of tickets_find: the first tickets by priority, as short rows, with total.

        Filters: states, a project, a batch id. limit is 1 to 100 (default 20). Use tickets_find
        to page through the rest.
        """
        return list_tickets(config_path, state, project, batch, limit)

    @server.tool(annotations=read_only())
    def ticket_show(
        ticket_id: int, include: list[str] | None = None, include_summary: bool = False
    ) -> dict[str, Any]:
        """One short answer on a ticket: why it waits (reason), its run, what was pushed (result),
        what failed (failure) and what can be done now (next). Small by default.

        include adds parts: body, summary (the agent's result summary), log (last 40 lines),
        runs (every reported run), history (the ticket's events) and report (the answer of a
        report or review ticket, with its commit, from_ref and whether it was cut).
        include_summary: true is the
        same as include: ["summary"]. Text written by others comes as a quoted block of data.
        """
        return show(config_path, ticket_id, include, include_summary)
