"""The story file format ``torca.tickets/1``: many tickets in one YAML or JSON file (SPEC §5.1b).

:func:`load` reads a file and checks its shape, :func:`validate` checks it against one
installation's configuration. A file is taken whole or not at all, so both report every problem
they find. Nothing here creates tickets.
"""

import json
import re
import sys
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Any, Literal, Self

import yaml
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError, model_validator

from torca.bases import check_base
from torca.config.resolve import _repo_slug, project_for, required_sections
from torca.config.schema import TorcaConfig
from torca.control.tickets import (
    DELIVERS_HELP,
    FROM_REF_HELP,
    REPEATS_HELP,
    DeliversWord,
    Filled,
    GitRef,
    Positive,
    check_delivery,
)
from torca.model import ShortText, TicketSource, Touches, TrackerPriority, WorkItem
from torca.plugins import ItemRef
from torca.queue_spec import QueueRef

SCHEMA_NAME = "torca.tickets/1"
TITLE_MAX_CHARS = 256

_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})(.*)")
_HEADING = re.compile(r" {0,3}##[ \t]+(.*?)(?:[ \t]+#+)?[ \t]*")

Text = Annotated[str, Field(min_length=1)]


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


def _one_target(schema: dict[str, Any]) -> None:
    """Say in the JSON schema that a ticket names a project or a repo, not both; with neither it
    takes the repository of ``torca ticket add --from FILE --repo X``, or of the checkout's
    ``origin`` (LEAN-REPOS-DB)."""
    schema["not"] = {"required": ["project", "repo"]}


class StoryTicket(_Model):
    """One ticket. It names `project` or `repo`, or neither (the repository of the checkout)."""

    model_config = ConfigDict(json_schema_extra=_one_target)

    ref: Text = Field(description="A name for this ticket, unique in the file.")
    title: Annotated[str, Field(min_length=1, max_length=TITLE_MAX_CHARS)] = Field(
        description="One line."
    )
    body: str = Field(description="Markdown, with a '## <name>' heading per required section.")
    project: Text | None = Field(default=None, description="A configured project.")
    repo: Text | None = Field(
        default=None,
        description="The address of the repository (https://example.org/owner/name or owner/name): "
        "registered with the ticket when it is new, or the name of a known one.",
    )
    model: Text | None = Field(
        default=None, description="The model of the job; else the project's, else [defaults]'s."
    )
    tier: Text | None = Field(
        default=None, description="No longer part of torca: a ticket that names it is refused."
    )
    size: Text | None = Field(
        default=None, description="No longer part of torca: a ticket that names it is refused."
    )
    after: list[int | str] = Field(
        default=[],
        description="Tickets to wait for: a ref in this file (text), a ticket id (number) or "
        "'ref:<external_ref>' of an existing ticket.",
    )
    after_pass: list[int | str] = Field(
        default=[],
        description="Review tickets that must say PASS before this one starts: like `after`, "
        "but a review that said BLOCK (or gave no verdict) keeps the ticket waiting. Each is "
        "also waited for as in `after`. Only a ticket that delivers a `review` can be named.",
    )
    priority: Annotated[int, Field(ge=0, le=100)] | None = Field(
        default=None, description="Higher runs first."
    )
    tracker_priority: TrackerPriority | None = Field(
        default=None,
        description="The tracker's own priority word, such as P1. Without priority, torca's "
        "priority follows it through the project's tracker_priorities.",
    )
    labels: list[Text] = []
    touches: Touches = Field(
        default=[],
        description="Files, folders (ending in '/') or globs this ticket will change.",
    )
    source: TicketSource | None = Field(
        default=None, description="Where the ticket came from, when another tracker has it."
    )
    group: ShortText | None = Field(
        default=None, description="The named set the ticket belongs to, such as a story."
    )
    release: ShortText | None = Field(
        default=None, description="The release the ticket belongs to."
    )
    base: Annotated[str, AfterValidator(check_base)] | None = Field(
        default=None,
        description="The branch the job clones from and its pull request targets; else the "
        "queue's, else the project's base_branch.",
    )
    queue: QueueRef = Field(
        default=None,
        description="The queue the ticket is put in; this wins over the file's queue. `new`: a "
        "new queue with a generated name, shared by the tickets of the call that say it.",
    )
    external_ref: Filled | None = Field(
        default=None,
        description="Your own id for the ticket, unique in the store. A ticket whose external_ref "
        "exists is not added and not changed, so a file can be added again safely.",
    )
    push_to: GitRef | None = Field(
        default=None,
        description="An existing branch the job pushes onto (fast-forward only): a fix ticket "
        "for an open pull request. Without start_ref the job starts from this branch. Do not give "
        "touches with it. After its push the ticket is in_review while the branch has an open "
        "pull request, and done when that pull request is merged; with no open pull request "
        "it is done at its push.",
    )
    delivers: DeliversWord = Field(default="change", description=DELIVERS_HELP)
    from_ref: GitRef | None = Field(default=None, description=FROM_REF_HELP)
    repeats: int | str | None = Field(default=None, description=REPEATS_HELP)
    start_ref: GitRef | None = Field(
        default=None,
        description="The branch, tag or revision the job starts from. Without it, a ticket "
        "with push_to starts from the push_to branch.",
    )
    timeout_s: Positive | None = Field(default=None, description="The job's time limit in seconds.")
    max_turns: Positive | None = Field(default=None, description="The job's limit of turns.")
    publisher: Filled | None = Field(
        default=None,
        description="The publisher of a repository this ticket registers, when more than one "
        "could serve it. Ignored when the repository is already known, as in `ticket add`; "
        "tickets of one new repository must give the same one.",
    )

    @model_validator(mode="after")
    def _delivery(self) -> Self:
        check_delivery(self.delivers, self.from_ref, self.push_to, self.touches, self.repeats)
        return self


class StoryFile(_Model):
    """A story file: tickets that are added together."""

    schema_name: Literal["torca.tickets/1"] = Field(alias="schema")
    queue: QueueRef = Field(
        default=None,
        description="The queue of every ticket that names none: `new` (or an object without "
        "`name`) makes a new queue with a generated name, with these details; any other name "
        "must be a queue "
        "that exists, and an existing queue is never changed.",
    )
    tickets: Annotated[list[StoryTicket], Field(min_length=1)]


@dataclass(frozen=True, slots=True)
class Problem:
    """One thing wrong with a story file.

    ``ref`` is the ticket's ref, ``#<position>`` (from 1) for a ticket without one, or ``""``
    for the file itself. ``field`` is ``""`` when no single field is at fault.
    """

    ref: str
    field: str
    message: str

    def __str__(self) -> str:
        where = f"ticket {self.ref}" if self.ref else "file"
        parts = (where, self.field, self.message)
        return ": ".join(part for part in parts if part)


class StoryFileError(ValueError):
    """A story file that cannot be read; ``problems`` lists all that is wrong with it."""

    def __init__(self, problems: Iterable[Problem]) -> None:
        self.problems = list(problems)
        super().__init__("\n".join(str(problem) for problem in self.problems))


def json_schema() -> dict[str, Any]:
    """The JSON schema of a story file (published as ``docs/schemas/tickets-1.json``)."""
    return StoryFile.model_json_schema()


# --------------------------------------------------------------------------------------- reading


def _file_error(message: str) -> StoryFileError:
    return StoryFileError([Problem("", "", message)])


def _parse(text: str, *, json_only: bool) -> object:
    try:
        try:
            return json.loads(text)
        except json.JSONDecodeError as error:
            if json_only:
                raise _file_error(f"not valid JSON: {error}") from None
        return yaml.safe_load(text)
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        where = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
        raise _file_error(f"not valid YAML or JSON{where}") from None
    except (ValueError, RecursionError) as error:  # such as an impossible date, or deep nesting
        raise _file_error(f"cannot be parsed: {error}") from None


def _ticket_name(data: object, index: int) -> str:
    """How problems name the ticket at ``index`` of the parsed file."""
    try:
        ref = data["tickets"][index]["ref"]  # type: ignore[index]  # any shape; see except
    except (KeyError, IndexError, TypeError):
        ref = None
    return ref if isinstance(ref, str) and ref else f"#{index + 1}"


def _shape_problems(error: ValidationError, data: object) -> list[Problem]:
    problems: dict[Problem, None] = {}  # ordered, without repeats
    for item in error.errors(include_url=False, include_input=False):
        loc, ref, message = item["loc"], "", item["msg"]
        if len(loc) > 1 and loc[0] == "tickets" and isinstance(loc[1], int):
            ref, loc = _ticket_name(data, loc[1]), loc[2:]
        if len(loc) > 2 and loc[0] in ("after", "after_pass"):  # one error per member of the union
            loc, message = loc[:2], "expected a ref (text) or a ticket id (number)"
        elif item["type"] == "extra_forbidden":
            message = "unknown key"
        elif item["type"] == "missing":
            message = "required key is missing"
        problems[Problem(ref, ".".join(str(part) for part in loc), message)] = None
    return list(problems)


def load(path: str | Path) -> StoryFile:
    """Read the story file at ``path``, or standard input for ``"-"``, as YAML or JSON.

    A ``.json`` file must be JSON. Raises :class:`StoryFileError` when the file cannot be read or
    does not have the format's shape; call :func:`validate` on the result.
    """
    try:
        raw = sys.stdin.buffer.read() if str(path) == "-" else Path(path).read_bytes()
        text = raw.decode("utf-8-sig")
    except OSError as error:
        raise _file_error(f"cannot read: {error.strerror}") from None
    except UnicodeDecodeError:
        raise _file_error("not a UTF-8 file") from None
    return loads(text, json_only=str(path).lower().endswith(".json"))


def loads(text: str, *, json_only: bool = False) -> StoryFile:
    """Read a story file from ``text``, as :func:`load` does from a file."""
    data = _parse(text, json_only=json_only)
    try:
        return StoryFile.model_validate(data)
    except ValidationError as error:
        raise StoryFileError(_shape_problems(error, data)) from None


# ------------------------------------------------------------------------------------ validation


def _headings(body: str) -> set[str]:
    """The ``##`` headings of a markdown text, leaving out fenced code blocks."""
    headings: set[str] = set()
    fence = ""
    for line in body.splitlines():
        marker = _FENCE.fullmatch(line)
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
        elif marker:
            fence = marker[1]
        elif heading := _HEADING.fullmatch(line):
            headings.add(heading[1])
    return headings


def _project_of(ticket: StoryTicket, config: TorcaConfig) -> str | None:
    now = datetime.now(UTC)  # project_for reads only repo and project
    item = WorkItem(
        ref=ItemRef(tracker="storyfile", id=ticket.ref),
        repo=ticket.repo,
        project=ticket.project or "",
        title=ticket.title,
        created_at=now,
        updated_at=now,
    )
    return project_for(item, config)


def _knows_project(ticket: StoryTicket, config: TorcaConfig) -> bool:
    return _project_of(ticket, config) is not None


EXTERNAL = "ref:"
"""The prefix of an ``after`` entry that names an existing ticket by its ``external_ref``."""


def _address(ticket: StoryTicket, config: TorcaConfig) -> str | None:
    """The ``owner/name`` of the ticket's repository, or ``None`` when it is not known here."""
    project = config.projects.get(ticket.project or "")
    address = ticket.repo if project is None else project.repo
    return _repo_slug(address) if address else None


def _ticket_problems(
    ticket: StoryTicket,
    config: TorcaConfig,
    refs: Collection[str],
    ids: Collection[int],
    external: Collection[str],
    reviews: Mapping[str, str | None] = MappingProxyType({}),
) -> Iterable[tuple[str, str]]:
    """``(field, message)`` for each problem of one ticket, cycles and repeated refs aside."""
    if not ticket.ref.strip():
        yield "ref", "must not be blank"
    if not ticket.title.strip():
        yield "title", "must not be blank"
    elif len(ticket.title.splitlines()) > 1:
        yield "title", "must be one line"

    limit = config.intake.max_body_bytes
    size = len(ticket.body.encode("utf-8", errors="surrogatepass"))
    if size > limit:
        yield "body", f"is {size} bytes; the limit is {limit} ([intake] max_body_bytes)"
    headings = _headings(ticket.body)
    # A repository the ticket names by an address that no profile has uses the Bridge's list.
    for name in required_sections(config, _project_of(ticket, config)):
        if name not in headings:
            yield "body", f'missing section "## {name}"'

    if (ticket.project is None) == (ticket.repo is None):
        yield (
            "project",
            "give either project or repo (or run in a checkout with an origin, or give --repo)",
        )
    elif not _knows_project(ticket, config):
        if ticket.repo is None:
            yield "project", f'unknown project "{ticket.project}"'
        else:
            yield "repo", f'no project has the repository "{ticket.repo}"'

    for name in ("tier", "size"):
        if getattr(ticket, name) is not None:
            yield name, "is no longer part of torca: name a `model` of the ticket or its project"

    for field, wanteds in (("after", ticket.after), ("after_pass", ticket.after_pass)):
        for wanted in wanteds:
            if isinstance(wanted, str) and wanted.startswith(EXTERNAL):
                if wanted.removeprefix(EXTERNAL) not in external:
                    yield (
                        field,
                        (
                            f'no ticket has the external_ref "{wanted.removeprefix(EXTERNAL)}": '
                            "add that "
                            "ticket first, or name a ref of this file"
                        ),
                    )
            elif isinstance(wanted, str) and wanted not in refs:
                yield field, f'no ticket in this file has the ref "{wanted}"'
            elif isinstance(wanted, int) and wanted not in ids:
                yield field, f"no ticket {wanted}"
            elif field == "after_pass" and isinstance(wanted, str) and wanted not in reviews:
                yield field, f'"{wanted}" does not deliver a review: only a review says PASS'

    again = ticket.repeats
    if isinstance(again, str) and again.startswith(EXTERNAL):
        if again.removeprefix(EXTERNAL) not in external:
            yield "repeats", f'no ticket has the external_ref "{again.removeprefix(EXTERNAL)}"'
    elif isinstance(again, str):
        if again not in refs:
            yield "repeats", f'no ticket in this file has the ref "{again}"'
        elif again not in reviews:
            yield "repeats", f'"{again}" does not deliver a review: only a review can be repeated'
        elif (theirs := reviews[again]) and (ours := _address(ticket, config)) and ours != theirs:
            yield "repeats", f'"{again}" is a review of another repository ({theirs}, not {ours})'
    elif isinstance(again, int) and again not in ids:
        yield "repeats", f"no ticket {again}"


def _path_back(graph: Mapping[str, list[str]], start: str) -> list[str] | None:
    """A shortest way from ``start`` along ``graph`` back to it, or ``None``."""
    paths = [[start]]
    seen: set[str] = set()
    for path in paths:  # grows while read: a breadth-first search
        for after in graph[path[-1]]:
            if after == start:
                return [*path, start]
            if after not in seen:
                seen.add(after)
                paths.append([*path, after])
    return None


def _cycles(tickets: list[StoryTicket]) -> list[list[str]]:
    graph: dict[str, list[str]] = {ticket.ref: [] for ticket in tickets}
    # A review counts for every review it repeats: what waits for a PASS of one waits for it too.
    again: dict[int | str, list[str]] = {}
    for ticket in tickets:
        if ticket.repeats is not None:
            again.setdefault(ticket.repeats, []).append(ticket.ref)
    for ticket in tickets:
        graph[ticket.ref] += [
            a
            for a in (*ticket.after, *ticket.after_pass, ticket.repeats)
            if isinstance(a, str) and a in graph
        ]
        newer: list[str] = []
        for review in ticket.after_pass:
            newer += [r for r in again.get(review, ()) if r not in newer]
        for name in newer:  # grows while read: repeats of repeats
            newer += [r for r in again.get(name, ()) if r not in newer]
        graph[ticket.ref] += newer
    cycles: list[list[str]] = []
    reported: set[str] = set()
    for ref in graph:
        if ref not in reported and (cycle := _path_back(graph, ref)):
            cycles.append(cycle)
            reported.update(cycle)
    return cycles


def whole_folder(entry: str) -> bool:
    """Whether a ``touches`` entry names a whole top folder (``docs/``, ``tests/**``) or the
    whole repository (``**``): a ticket with it overlaps almost every other one."""
    text = entry.removeprefix("./")
    if text in ("", ".", "/", "*", "**", "**/*"):
        return True
    for tail in ("/**/*", "/**", "/*", "/"):
        if text.endswith(tail):
            text = text.removesuffix(tail)
            break
    else:
        return False
    return bool(text) and "/" not in text and not any(ch in text for ch in "*?[")


def warnings(doc: StoryFile) -> list[Problem]:
    """What is allowed but probably not meant; it does not stop the file from being added."""
    found = [
        Problem(
            ticket.ref,
            "push_to",
            "has push_to and touches: the ticket waits for the open ticket whose pull request "
            "it fixes; leave touches out unless it must wait",
        )
        for ticket in doc.tickets
        if ticket.push_to is not None and ticket.touches
    ]
    for ticket in doc.tickets:
        wide = [e for e in ticket.touches if whole_folder(e)]
        # A ticket with push_to and touches has its warning already.
        if wide and ticket.push_to is None:
            found.append(
                Problem(
                    ticket.ref,
                    "touches",
                    f"{', '.join(wide)} names a whole top folder: this ticket waits for almost "
                    "every other ticket of the repository; name the files or subfolders it changes",
                )
            )
    return found


def validate(
    doc: StoryFile,
    config: TorcaConfig,
    existing_ids: Collection[int],
    existing_refs: Collection[str] = (),
) -> list[Problem]:
    """Every problem of ``doc`` with this configuration; an empty list means it can be added.

    ``existing_ids`` are the ids of the tickets that ``after`` may name, ``existing_refs`` the
    ``external_ref`` of the tickets that ``ref:<external_ref>`` may name.
    """
    refs = [ticket.ref for ticket in doc.tickets]
    known = set(refs)
    seen: set[str] = set()
    external: set[str] = set()
    reviews = {t.ref: _address(t, config) for t in doc.tickets if t.delivers == "review"}
    problems: list[Problem] = []
    for ticket in doc.tickets:
        if ticket.ref in seen:
            problems.append(Problem(ticket.ref, "ref", "used by more than one ticket"))
        seen.add(ticket.ref)
        if ticket.ref.startswith(EXTERNAL):
            problems.append(
                Problem(
                    ticket.ref,
                    "ref",
                    f'must not start with "{EXTERNAL}": that names an external_ref in after',
                )
            )
        if ticket.external_ref is not None:
            if ticket.external_ref in external:
                problems.append(
                    Problem(ticket.ref, "external_ref", "used by more than one ticket of this file")
                )
            external.add(ticket.external_ref)
        problems += [
            Problem(ticket.ref, field, message)
            for field, message in _ticket_problems(
                ticket, config, known, existing_ids, existing_refs, reviews
            )
        ]
    problems += [
        Problem(cycle[0], "after", f"dependency cycle: {' after '.join(cycle)}")
        for cycle in _cycles(doc.tickets)
    ]
    return problems
