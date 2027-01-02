"""``torca ticket``: add, list, show, approve, hold, set, move, cancel and requeue torca tickets."""

import contextlib
import json
import re
import sys
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

import typer

from torca.cli.common import CliOptions, emit_json, options
from torca.cli.origin import NO_ORIGIN, origin_address
from torca.control import PartialSuccess, storyimport, ticket_summary
from torca.control import tickets as control
from torca.model import ItemState, TicketSource
from torca.redact import redact
from torca.storyfile import StoryFileError

app = typer.Typer(help="Add and manage torca tickets.", no_args_is_help=True)

TicketId = Annotated[int, typer.Argument(metavar="ID", help="The ticket's number.")]
JsonFlag = Annotated[bool, typer.Option("--json", help="Print machine-readable JSON.")]


#: The label and ``resolved_choice`` key of each line of ``show``'s "Resolved" block.
_RESOLVED_ROWS = (
    ("runner", "runner"),
    ("model", "model"),
    ("timeout", "timeout_s"),
    ("max turns", "max_turns"),
    ("budget", "budget_usd"),
)


@contextlib.contextmanager
def _failures() -> Iterator[None]:
    try:
        yield
    except StoryFileError as error:
        for problem in error.problems:
            typer.echo(redact(f"error: {_clean(str(problem))}"), err=True)
        typer.echo("nothing was added", err=True)
        raise typer.Exit(2) from None
    except control.UnknownChoice as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(2) from None
    except control.TicketError as error:
        typer.echo(redact(f"error: {error}"), err=True)
        raise typer.Exit(1) from None


def _config(chosen: CliOptions) -> str | None:
    return None if chosen.config is None else str(chosen.config)


def _clean(text: str) -> str:
    """``text`` on one line, without characters that would drive the terminal."""
    return "".join(c for c in " ".join(text.split()) if c.isprintable())


def _block(text: str) -> str:
    kept = "".join(c for c in text if c.isprintable() or c in "\n\t")
    return "\n".join(f"  {line}" for line in kept.strip().splitlines())


# ----------------------------------------------------------------------------------------- add


def _after(values: list[str], option: str = "--after") -> list[int | str]:
    """``--after`` or ``--after-pass`` values: ids (also as ``1,2``) and ``ref:EXTERNAL_REF``."""
    wanted: list[int | str] = []
    for value in values:
        if value.startswith("ref:"):
            wanted.append(value.removeprefix("ref:"))
            continue
        for part in value.split(","):
            try:
                wanted.append(int(part))
            except ValueError:
                raise typer.BadParameter(
                    f"{option} takes ticket ids or ref:EXTERNAL_REF, not {part!r}"
                ) from None
    return wanted


def _repeats(value: str | None) -> int | str | None:
    """``--repeats`` value: one ticket id or ``ref:EXTERNAL_REF``."""
    if value is None:
        return None
    if value.startswith("ref:"):
        return value.removeprefix("ref:")
    try:
        return int(value)
    except ValueError:
        raise typer.BadParameter(
            f"--repeats takes one ticket id or ref:EXTERNAL_REF, not {value!r}"
        ) from None


_SOURCE_FIELDS = tuple(TicketSource.model_fields)
# A comma separates fields only where a field name follows, so that a URL may contain one.
_SOURCE_COMMA = re.compile(rf",(?=(?:{'|'.join(_SOURCE_FIELDS)})=)")


def _source(values: list[str]) -> dict[str, str] | None:
    """``--source`` values: ``FIELD=VALUE``, several separated by commas."""
    found: dict[str, str] = {}
    for part in (p for value in values for p in _SOURCE_COMMA.split(value)):
        name, equals, text = part.partition("=")
        if not equals or name not in _SOURCE_FIELDS:
            raise typer.BadParameter(
                f"--source takes FIELD=VALUE with {', '.join(_SOURCE_FIELDS)}, not {part!r}"
            )
        if name in found:
            raise typer.BadParameter(f"--source gives {name} twice")
        found[name] = text
    return found or None


def _body(body: str | None, body_file: str | None) -> str | None:
    if body_file is None:
        return body
    if body is not None:
        raise typer.BadParameter("--body and -F cannot be used together")
    try:
        if body_file == "-":
            return typer.get_binary_stream("stdin").read().decode("utf-8")
        return Path(body_file).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise typer.BadParameter(f"cannot read {body_file}: {error}") from None


def _default_repo(repo: str | None, many: bool, no_origin: bool = False) -> str | None:
    """``repo`` as given; without it, the ``origin`` of this folder's checkout (and a line saying
    so), or an error that names ``--repo`` (LEAN-REPOS-DB). For ``many`` tickets (``--json``,
    ``--from``) it is only a default: none found leaves each ticket to say what it lacks."""
    if repo is not None:
        return repo
    address = None if no_origin else origin_address()
    if address is None:
        if many:
            return None
        raise typer.BadParameter(NO_ORIGIN)
    typer.echo(f"using repository {address} (the origin of this folder)", err=True)
    return address


def _add_lines(config_path: str | None, default_repo: str | None = None) -> None:
    failed = total = 0
    for result in control.add_lines(
        config_path, typer.get_binary_stream("stdin"), default_repo=default_repo
    ):
        if isinstance(result, control.LinesQueues):
            typer.echo(json.dumps(result.model_dump(mode="json")))
            continue
        total += 1
        failed += result.error is not None
        typer.echo(json.dumps(result.model_dump(mode="json", exclude_none=True)))
    if failed:
        raise PartialSuccess(f"{failed} of {total} line(s) failed")


def _queue_lines(queues: list[control.QueueUse]) -> None:
    """One line per queue the call used (made or not) with how to put more tickets in it, and one
    for each whose given details were not applied."""
    for use in queues:
        name = _clean(use.name)
        typer.echo(redact(f"{'made queue' if use.created else 'queue'} {name}"))
        typer.echo(redact(f"  more tickets in it: torca ticket add ... --queue {name}"))
        if use.settings_kept:
            typer.echo(
                redact(
                    f"queue {_clean(use.name)} exists: its settings were kept, not the given ones"
                )
            )


def _preview_lines(view: storyimport.PreviewView) -> list[str]:
    lines = [f"dry run: {len(view.tickets)} ticket(s) would be added as {view.state.value}"]
    for t in view.tickets:
        lines.append(f"{_clean(t.ref)}: {_clean(t.title)}")
        lines.append(f"  project: {_clean(t.project)}")
        if "error" in t.resolved:
            lines += _resolved_lines(t.resolved)
        else:
            values = {**t.resolved, **t.resolved["limits"]}
            for name, key in _RESOLVED_ROWS:
                value = values[key]
                lines.append(f"  {name}: {'-' if value is None else _clean(str(value))}")
        if t.new_queue:
            lines.append("  queue: a new queue (its name is drawn when the tickets are added)")
        elif t.queue is not None:
            lines.append(f"  queue: {_clean(t.queue)}")
        if not t.created:
            lines.append(f"  exists: ticket {t.id} ({t.state.value if t.state else '-'}); kept")
        waits = [f"#{w}" if isinstance(w, int) else _clean(w) for w in t.after]
        lines.append(f"  waits on: {', '.join(waits) or '-'}")
        lines += [f"  would wait: {_clean(w.text)}" for w in t.would_wait_for]
        lines += [f"  note: {_clean(n)}" for n in t.wait_notes]
    if view.new_queue:
        refs = ", ".join(_clean(r) for r in view.new_queue)
        lines.append(f"a new queue would be made for: {refs}")
    lines += [f"warning: ticket {_clean(w.ref)}: {_clean(w.message)}" for w in view.warnings]
    return lines


def _add_file(
    chosen: CliOptions,
    source: str,
    *,
    dry_run: bool,
    approve: bool,
    yes: bool,
    default_repo: str | None = None,
) -> None:
    if approve and not dry_run and not yes and not _is_tty():
        raise typer.BadParameter("not on a terminal: give --yes to approve without asking")
    plan = storyimport.read(_config(chosen), source, default_repo=default_repo)
    if dry_run:
        preview = storyimport.preview(plan, approve=approve)
        if chosen.json_output:
            emit_json(preview)
        else:
            for line in _preview_lines(preview):
                typer.echo(redact(line))
        return
    if approve and not yes and plan.new:
        for t in plan.new:
            typer.echo(redact(f"{_clean(t.ref)}  {_clean(t.project)}  {_clean(t.title)}"), err=True)
        typer.confirm(f"Add {len(plan.new)} ticket(s) and approve them?", abort=True, err=True)
    view = storyimport.create(plan, approve=approve)
    if chosen.json_output:
        emit_json(view)
        return
    state = "ready" if approve else "held"
    made = sum(1 for r in view.refs.values() if r.created)
    if view.batch is None:
        typer.echo("nothing added: every ticket exists already (its external_ref is in use)")
    else:
        typer.echo(f"added {made} ticket(s) as {state} in batch {view.batch}")
    for ref, result in view.refs.items():
        how = "added" if result.created else f"exists, {result.state.value}, not changed"
        typer.echo(redact(f"  {_clean(ref)}: ticket {result.id} ({how})"))
    for note in view.warnings:
        typer.echo(redact(f"warning: ticket {_clean(note.ref)}: {_clean(note.message)}"), err=True)
    _queue_lines(view.queues)
    if not approve and view.batch is not None:
        typer.echo(f"approve them with: torca ticket approve --batch {view.batch}")


@app.command()
def add(
    ctx: typer.Context,
    title: Annotated[
        str | None, typer.Argument(metavar="TITLE", help="What to do, in one line.")
    ] = None,
    body: Annotated[str | None, typer.Option(metavar="TEXT", help="The ticket text.")] = None,
    body_file: Annotated[
        str | None,
        typer.Option("-F", "--body-file", metavar="FILE", help="Read the text from FILE or -."),
    ] = None,
    repo: Annotated[
        str | None,
        typer.Option(
            "--repo",
            "--project",
            metavar="REPO",
            help="The repository: its name, or its address (https://example.org/owner/name, "
            "owner/name). Left out, the origin of this folder's checkout. With --json or --from, "
            "the repository of every ticket that names none.",
        ),
    ] = None,
    publisher: Annotated[
        str | None,
        typer.Option(
            metavar="P",
            help="The publisher of a new repository, when more than one could serve it.",
        ),
    ] = None,
    no_origin: Annotated[
        bool,
        typer.Option(
            "--no-origin", hidden=True, help="Do not take the repository from this folder."
        ),
    ] = False,  # `torca --on HOST` sends it: the folder here is not the caller's
    label: Annotated[list[str] | None, typer.Option(metavar="L", help="Repeatable.")] = None,
    touches: Annotated[
        list[str] | None,
        typer.Option(metavar="PATH", help="A file, folder/ or glob it will change. Repeatable."),
    ] = None,
    priority: Annotated[
        int | None, typer.Option(metavar="N", help="0 to 100, higher first (default 50).")
    ] = None,
    tracker_priority: Annotated[
        str | None,
        typer.Option(
            metavar="WORD",
            help="The tracker's own priority, such as P1. Without --priority, torca's follows it.",
        ),
    ] = None,
    after: Annotated[
        list[str] | None,
        typer.Option(metavar="ID", help="Wait for this ticket (ID or ref:X). Repeatable."),
    ] = None,
    after_pass: Annotated[
        list[str] | None,
        typer.Option(
            metavar="ID",
            help="Wait for this review to say PASS (ID or ref:X; also an --after). Repeatable.",
        ),
    ] = None,
    model: Annotated[
        str | None,
        typer.Option(
            metavar="M", help="The agent's model, such as opus (default: the repository's)."
        ),
    ] = None,
    timeout: Annotated[
        int | None, typer.Option(metavar="S", help="Time limit of a run, in seconds.")
    ] = None,
    max_turns: Annotated[
        int | None, typer.Option(metavar="N", help="The most turns the agent may take.")
    ] = None,
    route: Annotated[
        str | None,
        typer.Option(
            metavar="R", help="The route: which computers can take it (default: the repository's)."
        ),
    ] = None,
    start_ref: Annotated[
        str | None, typer.Option(metavar="B", help="Start from this branch.")
    ] = None,
    push_to: Annotated[
        str | None,
        typer.Option(
            metavar="B",
            help="Push onto this branch; no new pull request. Without --start-ref the job starts "
            "from this branch.",
        ),
    ] = None,
    delivers: Annotated[
        str | None,
        typer.Option(
            metavar="WHAT",
            help="change (default), report or review: a report or review changes nothing.",
        ),
    ] = None,
    from_ref: Annotated[
        str | None,
        typer.Option(metavar="REF", help="With report or review: read REF..start_ref."),
    ] = None,
    repeats: Annotated[
        str | None,
        typer.Option(
            metavar="ID",
            help="With review: the review this one repeats (ID or ref:X). What waits for that "
            "review's PASS (--after-pass) then waits for the newest review that repeats it.",
        ),
    ] = None,
    base: Annotated[
        str | None,
        typer.Option(
            metavar="B",
            help="Clone from this branch and open the pull request against it "
            "(else the queue's, else the project's).",
        ),
    ] = None,
    external_ref: Annotated[
        str | None,
        typer.Option(metavar="X", help="Your own id; adding it twice makes one ticket."),
    ] = None,
    source: Annotated[
        list[str] | None,
        typer.Option(
            metavar="FIELD=VALUE",
            help=f"Where it came from: {', '.join(_SOURCE_FIELDS)}. Commas or repeated.",
        ),
    ] = None,
    group: Annotated[
        str | None, typer.Option(metavar="KEY", help="The set it belongs to, such as a story.")
    ] = None,
    release: Annotated[
        str | None, typer.Option(metavar="KEY", help="The release it belongs to.")
    ] = None,
    queue: Annotated[
        str | None,
        typer.Option(metavar="NAME", help="Put it in this queue: `new`, or one that exists."),
    ] = None,
    tag: Annotated[
        list[str] | None,
        typer.Option(
            "--tag",
            metavar="TAG",
            help="With --queue new: what the new queue is about (repeatable). Tags decide nothing.",
        ),
    ] = None,
    held: Annotated[
        bool, typer.Option("--held", help="Do not run it until 'ticket approve'.")
    ] = False,
    json_source: Annotated[
        str | None,
        typer.Option("--json", metavar="-", help="Read one ticket per JSON line from stdin."),
    ] = None,
    from_file: Annotated[
        str | None,
        typer.Option(
            "--from", metavar="FILE", help="Add the tickets of a story file (or -), held."
        ),
    ] = None,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="With --from: check and show, add nothing.")
    ] = False,
    approve: Annotated[
        bool, typer.Option("--approve", help="With --from: add the tickets ready, not held.")
    ] = False,
    yes: Annotated[
        bool, typer.Option("--yes", help="With --approve: do not ask for confirmation.")
    ] = False,
) -> None:
    """Add a ticket, a batch with --json -, or a story file with --from."""
    chosen = options(ctx)
    given = {
        "title": title,
        "body": _body(body, body_file) if json_source is None else body or body_file,
        "publisher": publisher,
        "repo": repo,
        "labels": label or None,
        "touches": touches or None,
        "priority": priority,
        "tracker_priority": tracker_priority,
        "after": _after(after or []) or None,
        "after_pass": _after(after_pass or [], "--after-pass") or None,
        "model": model,
        "timeout_s": timeout,
        "max_turns": max_turns,
        "route": route,
        "start_ref": start_ref,
        "push_to": push_to,
        "delivers": delivers,
        "from_ref": from_ref,
        "repeats": _repeats(repeats),
        "base": base,
        "external_ref": external_ref,
        "source": _source(source or []),
        "group": group,
        "release": release,
        "queue": {"name": queue, "tags": tag} if tag and queue is not None else queue,
        "held": held or None,
    }
    if tag and queue is None:
        raise typer.BadParameter("--tag goes with --queue: use --queue new --tag TAG")
    many = json_source is not None or from_file is not None
    default_repo = _default_repo(repo, True, no_origin) if many else None
    if from_file is not None:
        given["repo"] = given["publisher"] = None  # --repo is the default of the file's tickets
        if json_source is not None or any(value is not None for value in given.values()):
            raise typer.BadParameter("--from takes everything from its file: give no TITLE")
        if yes and not approve:
            raise typer.BadParameter("--yes goes with --approve")
        with _failures():
            _add_file(
                chosen,
                from_file,
                dry_run=dry_run,
                approve=approve,
                yes=yes,
                default_repo=default_repo,
            )
        return
    if dry_run or approve or yes:
        raise typer.BadParameter("--dry-run, --approve and --yes need --from")
    if json_source is not None:
        if json_source != "-":
            raise typer.BadParameter("--json reads from stdin: use --json -")
        given["repo"] = given["publisher"] = None
        if any(value is not None for value in given.values()):
            raise typer.BadParameter("--json - takes everything from its lines: give no TITLE")
        with _failures():
            _add_lines(_config(chosen), default_repo)
        return
    if title is None:
        raise typer.BadParameter("TITLE is required")
    if repo is None:
        given["repo"] = _default_repo(None, False, no_origin)
    with _failures():
        view = control.add(_config(chosen), control.parse_ticket(given))
    if chosen.json_output:
        emit_json(view)
    elif view.created:
        typer.echo(f"added ticket {view.id}")
        _queue_lines(view.queues)
    elif view.tracker_changed:
        typer.echo(f"ticket {view.id} already has this external ref; its tracker priority changed")
    else:
        typer.echo(f"ticket {view.id} already has this external ref; nothing added")


# ---------------------------------------------------------------------------------------- edit


def _edit_lines(config_path: str | None) -> None:
    failed = total = 0
    for result in control.edit_lines(config_path, typer.get_binary_stream("stdin")):
        total += 1
        failed += result.error is not None
        typer.echo(json.dumps(result.model_dump(mode="json", exclude_none=True)))
    if failed:
        raise PartialSuccess(f"{failed} of {total} line(s) failed")


def _change_text(field: str, change: dict[str, Any]) -> str:
    if field == "body":
        return f"text changed ({change['old_length']} -> {change['new_length']} characters)"
    return f"{field}: {change['old']!r} -> {change['new']!r}"


@app.command()
def edit(
    ctx: typer.Context,
    ticket_id: Annotated[
        int | None, typer.Argument(metavar="ID", help="The ticket's number.")
    ] = None,
    title: Annotated[str | None, typer.Option(metavar="TITLE", help="The new title.")] = None,
    body: Annotated[str | None, typer.Option(metavar="TEXT", help="The new ticket text.")] = None,
    body_file: Annotated[
        str | None,
        typer.Option("-F", "--body-file", metavar="FILE", help="Read the text from FILE or -."),
    ] = None,
    touches: Annotated[
        list[str] | None,
        typer.Option(
            metavar="PATH", help="Replace the files it will change; 'none' clears. Repeatable."
        ),
    ] = None,
    after: Annotated[
        list[str] | None,
        typer.Option(
            metavar="ID", help="Replace what it waits for (ID or ref:X); 'none' clears. Repeatable."
        ),
    ] = None,
    model: Annotated[str | None, typer.Option(metavar="M", help="The agent's model.")] = None,
    queue: Annotated[
        str | None, typer.Option(metavar="NAME", help="Move it to this queue, which must exist.")
    ] = None,
    base: Annotated[
        str | None, typer.Option(metavar="B", help="The base branch; 'none' clears.")
    ] = None,
    delivers: Annotated[
        str | None,
        typer.Option(metavar="WHAT", help="change, report or review; only before it first runs."),
    ] = None,
    from_ref: Annotated[
        str | None,
        typer.Option(metavar="REF", help="The base of a report's range; 'none' clears."),
    ] = None,
    json_source: Annotated[
        str | None,
        typer.Option("--json", metavar="-", help="With -: read one edit per JSON line from stdin."),
    ] = None,
) -> None:
    """Change a held or ready ticket; a field left out stays as it is."""
    chosen = options(ctx)
    cleared = ["none"]
    given: dict[str, Any] = {
        "title": title,
        "body": _body(body, body_file),
        "model": model,
        "queue": queue,
    }
    if touches is not None:
        given["touches"] = "none" if touches == cleared else touches
    if after is not None:
        given["after"] = "none" if after == cleared else _after(after)
    if base is not None:
        given["base"] = base
    if delivers is not None:
        given["delivers"] = delivers
    if from_ref is not None:
        given["from_ref"] = from_ref
    given = {k: v for k, v in given.items() if v is not None}
    if json_source is not None:
        if json_source != "-":
            raise typer.BadParameter("--json reads from stdin: use --json -")
        if ticket_id is not None or given:
            raise typer.BadParameter("--json - takes everything from its lines: give no ID")
        with _failures():
            _edit_lines(_config(chosen))
        return
    if ticket_id is None:
        raise typer.BadParameter("ID is required")
    with _failures():
        view = control.edit(_config(chosen), ticket_id, control.parse_edit(given))
    if chosen.json_output:
        emit_json(view)
    elif not view.changed:
        typer.echo(f"ticket {view.id} already has these values; nothing changed")
    else:
        typer.echo(f"edited ticket {view.id}")
        for field, change in view.changes.items():
            typer.echo(f"  {_clean(_change_text(field, change))}")


# ------------------------------------------------------------------------------- list and show


def _since(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise typer.BadParameter(
            f"--since takes an ISO 8601 time such as 2026-01-31T12:00:00Z, not {value!r}"
        ) from None


def _state_text(ticket: control.TicketView) -> str:
    """The state, with the verdict of a review in brackets once one is set: ``done (BLOCK)``."""
    if ticket.verdict is None:
        return ticket.state.value
    return f"{ticket.state.value} ({ticket.verdict.upper()})"


def _attention_line(ticket: control.TicketView) -> str:
    line = f"#{ticket.id}  {ticket.state.value}  {_clean(ticket.title)}"
    flags = "; ".join(_clean(flag) for flag in ticket.flags)
    return f"{line}  [{flags}]" if flags else line


@app.command("list")
def list_command(
    ctx: typer.Context,
    state: Annotated[
        list[ItemState] | None, typer.Option(help="Only tickets in this state. Repeatable.")
    ] = None,
    since: Annotated[
        str | None,
        typer.Option(metavar="TS", help="Only tickets changed since this time (UTC by default)."),
    ] = None,
    attention: Annotated[
        bool, typer.Option("--attention", help="Only blocked or flagged tickets.")
    ] = False,
    source: Annotated[
        str | None, typer.Option(metavar="SYSTEM", help="Only tickets from this tracker.")
    ] = None,
    source_type: Annotated[
        str | None, typer.Option(metavar="T", help="Only this type in the tracker, such as bug.")
    ] = None,
    group: Annotated[
        str | None, typer.Option(metavar="KEY", help="Only tickets of this group.")
    ] = None,
    release: Annotated[
        str | None, typer.Option(metavar="KEY", help="Only tickets of this release.")
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    """List tickets."""
    chosen = options(ctx)
    with _failures():
        view = control.list_tickets(
            _config(chosen),
            states=state or (),
            since=_since(since),
            attention=attention,
            source=source,
            source_type=source_type,
            group=group,
            release=release,
        )
    if json_output or chosen.json_output:
        emit_json(view)
    elif attention:
        for ticket in view.tickets:
            typer.echo(_attention_line(ticket))
    elif view.tickets:
        typer.echo(
            f"{'ID':>5}  {'STATE':<12}  {'PRI':>3}  {'PROJECT':<12}  {'QUEUE':<12}  "
            f"{'PLACE':>5}  TITLE"
        )
        for t in view.tickets:
            place = "-" if t.queue_place is None else str(t.queue_place)
            typer.echo(
                f"{t.id:>5}  {_state_text(t):<12}  {t.priority:>3}  {_clean(t.project):<12}  "
                f"{_clean(t.queue or '-'):<12}  {place:>5}  {_clean(t.title)}"
            )


def _source_text(source: TicketSource | None) -> str | None:
    """``github issue #12, parent …, rev …, https://…``, with what the source has."""
    if source is None:
        return None
    key = source.key or source.id
    parts = [
        " ".join(p for p in (source.system, source.type, key) if p),
        source.parent and f"parent {source.parent}",
        source.rev and f"rev {source.rev}",
        source.url,
    ]
    return ", ".join(p for p in parts if p)


def _resolved_lines(resolved: dict[str, Any]) -> list[str]:
    if "error" in resolved:
        return [f"  cannot resolve: {_clean(resolved['error'])}"]
    values = {**resolved, **resolved["limits"]}
    lines = []
    for name, key in _RESOLVED_ROWS:
        value, layer = values[key], resolved["layers"][key]
        text = "-" if value is None else _clean(str(value))
        lines.append(f"  {name}: {text}" + (f" ({layer})" if layer else ""))
    return lines


def _waiting_text(view: control.TicketDetailView) -> str | None:
    """Why the ticket waits, with the moment the stored reason began."""
    if view.waiting is None or view.waiting_since is None:
        return view.waiting
    return f"{view.waiting} (since {view.waiting_since.isoformat()})"


def _start_ref_line(view: control.TicketDetailView) -> str | None:
    """The start ref as stored; a fix ticket without one starts from its ``push_to`` branch."""
    if view.start_ref is None and view.push_to is not None:
        return redact(f"{view.push_to} (from push to)")
    return view.start_ref


def _base_line(view: control.TicketDetailView) -> str | None:
    """The base branch a job of the ticket uses, and where that came from."""
    if view.resolved_base is None:
        return None
    source = (view.base_source or "project").replace(":", " ", 1)
    kept = ", kept from the first claim" if view.base_kept else ""
    return redact(f"{view.resolved_base} ({source}{kept})")


def _tracker_text(view: control.TicketDetailView) -> str | None:
    if view.tracker_priority is None:
        return None
    how = "followed" if view.follows_tracker else "set by hand"
    differs = ", differs from the map" if view.tracker_differs else ""
    return f"{view.tracker_priority!r} ({how}{differs})"


def _short_lines(view: ticket_summary.TicketSummary) -> list[str]:
    """The text of ``show --short``: only what is known; text written by others is cleaned."""
    run, result = view.run, view.result
    rows: list[tuple[str, object]] = [
        ("state", view.state),
        ("repo", view.repo),
        ("queue", view.queue),
        ("group", view.group),
        ("external ref", view.external_ref),
        ("priority", view.priority),
        ("updated", view.updated_at.isoformat()),
        ("waits", None if view.reason is None else f"{view.reason.code}: {view.reason.text}"),
        ("run", run.number),
        ("host", run.host),
        ("runner", run.runner),
        ("model", run.model),
        ("attempt", run.attempt),
        ("tries left", run.tries_left),
        ("started", run.started_at and run.started_at.isoformat()),
        ("ended", run.ended_at and run.ended_at.isoformat()),
        ("last seen", run.last_seen_at and run.last_seen_at.isoformat()),
        ("cost", None if run.cost_usd is None else f"{run.cost_usd:.2f} USD"),
        ("budget", None if run.budget_usd is None else f"{run.budget_usd:.2f} USD"),
        ("pull request", result.pr_url),
        ("branch", result.branch),
        ("head", result.head_sha),
        ("pushed", result.pushed),
        ("checks run", result.checks_run),
        ("checks passed", result.checks_passed),
        ("base commit", result.base_commit),
        (
            "failed",
            None if view.failure is None else f"{view.failure.kind}: {view.failure.text or '-'}",
        ),
    ]
    lines = [f"#{view.id}  {_clean(view.title)}"]
    lines += [f"{name}: {_clean(str(value))}" for name, value in rows if value is not None]
    lines += [f"next: {_clean(sentence)}" for sentence in view.next]
    return [redact(line) for line in lines]


@app.command()
def show(
    ctx: typer.Context,
    ticket_id: TicketId,
    json_output: JsonFlag = False,
    short: Annotated[
        bool,
        typer.Option(
            "--short", help="Only why it waits, its run, what was pushed and what failed."
        ),
    ] = False,
) -> None:
    """Show one ticket: state, runs, result, flags and the run's URL."""
    chosen = options(ctx)
    if short:
        with _failures():
            brief = ticket_summary.summary(_config(chosen), ticket_id)
        if json_output or chosen.json_output:
            emit_json(brief)
        else:
            for line in _short_lines(brief):
                typer.echo(line)
        return
    with _failures():
        view = control.show(_config(chosen), ticket_id)
    if json_output or chosen.json_output:
        emit_json(view)
        return
    cost = None if view.cost_usd is None else f"{view.cost_usd:.2f} USD"
    overrides = view.overrides.model_dump(exclude_none=True, exclude={"tier", "size"})
    ignored = view.overrides.model_dump(exclude_none=True, include={"tier", "size"})
    rows: list[tuple[str, object]] = [
        ("state", view.state.value),
        ("delivers", None if view.delivers == "change" else view.delivers),
        ("verdict", None if view.verdict is None else view.verdict.upper()),
        (
            "read",
            None
            if view.report is None or view.report.commit is None
            else f"{view.report.commit}"
            + (f" (from {view.report.from_ref})" if view.report.from_ref else ""),
        ),
        ("waiting", _waiting_text(view)),
        ("queue", view.queue),
        ("place in its queue's line", view.queue_place),
        ("project", view.project),
        ("priority", f"{view.priority} ({view.band})"),
        ("priority set by", view.priority_set_by),
        ("priority set", view.priority_set_at.isoformat() if view.priority_set_at else None),
        ("tracker priority", _tracker_text(view)),
        ("labels", ", ".join(view.labels) or None),
        ("touches", ", ".join(view.touches) or None),
        ("external ref", view.external_ref),
        ("source", _source_text(view.source)),
        ("group", view.group),
        ("release", view.release),
        ("after", ", ".join(str(i) for i in view.after) or None),
        ("after pass", ", ".join(str(i) for i in view.after_pass) or None),
        ("overrides", ", ".join(f"{k}={v}" for k, v in overrides.items()) or None),
        (
            "ignored",
            ", ".join(f"{k}={v}" for k, v in ignored.items())
            + " (no longer part of torca; name a model)"
            if ignored
            else None,
        ),
        ("start ref", _start_ref_line(view)),
        ("from ref", view.from_ref),
        ("repeats", view.repeats),
        ("repeated by", ", ".join(str(i) for i in view.repeated_by) or None),
        ("push to", view.push_to),
        ("base", _base_line(view)),
        ("runs", view.runs),
        ("attempts", view.attempts),
        ("infra failures", view.infra_failures),
        ("branch", view.branch),
        ("pull request", view.pr_url),
        ("cost", cost),
        ("run", view.run_url),
        ("run state", view.run_state),
        ("run lookup failed", view.run_error),
        ("created by", view.created_by),
        ("updated", view.updated_at.isoformat()),
    ]
    typer.echo(f"#{view.id}  {_clean(view.title)}")
    for name, value in rows:
        if value is not None:
            typer.echo(f"{name}: {_clean(str(value))}")
    for flag in view.flags_by_run:
        label = "flag" if flag.current else f"flag (run {flag.run}, earlier)"
        typer.echo(f"{label}: {_clean(flag.text)}")
    for p in view.promotions:
        line = f"Promoted {p.at.isoformat()} by {p.source} ({p.mode}): {p.pr_url or '-'}"
        typer.echo(_clean(line))
    typer.echo("Resolved:")
    for line in _resolved_lines(view.resolved):
        typer.echo(line)
    for name, text in (("body", view.body), ("summary", view.summary)):
        if text:
            typer.echo(f"{name}:\n{_block(text)}")
    if view.report is not None:
        typer.echo(f"report:\n{_block(view.report.text)}")
        if view.report.truncated:
            typer.echo("(cut at 8 KB)")


# ------------------------------------------------------------------------------------- approve


def _is_tty() -> bool:
    return sys.stdin.isatty()


def _confirm(tickets: list[control.TicketView]) -> None:
    """List the tickets and ask once; anything but yes aborts. On stderr, so --json stays clean."""
    for t in tickets:
        typer.echo(f"#{t.id}  {_clean(t.project)}  {_clean(t.title)}", err=True)
    typer.confirm(f"Approve {len(tickets)} ticket(s)?", abort=True, err=True)


@app.command()
def approve(
    ctx: typer.Context,
    ticket_ids: Annotated[
        list[int] | None, typer.Argument(metavar="[ID...]", help="Ticket numbers.")
    ] = None,
    batch: Annotated[
        str | None, typer.Option(metavar="B", help="Every held ticket of this batch.")
    ] = None,
    yes: Annotated[bool, typer.Option("--yes", help="Do not ask for confirmation.")] = False,
    json_output: JsonFlag = False,
) -> None:
    """Approve held tickets, so that they can run."""
    chosen = options(ctx)
    if bool(ticket_ids) == (batch is not None):
        raise typer.BadParameter("give ticket IDs or --batch")
    if not yes and not _is_tty():
        raise typer.BadParameter("not on a terminal: give --yes to approve without asking")
    with _failures():
        if batch is not None:
            ticket_ids = storyimport.held_in_batch(_config(chosen), batch)
            if not ticket_ids:
                typer.echo(f"no held tickets in batch {_clean(batch)}", err=True)
        plan = control.approval_plan(_config(chosen), ticket_ids or [])
        if plan.held and not yes:
            _confirm(plan.held)
        done = control.approve(_config(chosen), [t.id for t in plan.held])
    ready = [control.SkippedView(id=i, reason="not held: it is ready") for i in done.unchanged]
    view = control.ApproveView(approved=done.approved, skipped=plan.skipped + done.skipped + ready)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        for ticket_id in view.approved:
            typer.echo(f"approved ticket {ticket_id}")
        for skip in view.skipped:
            typer.echo(f"skipped ticket {skip.id}: {skip.reason}", err=True)
    if view.skipped:
        total = len(view.approved) + len(view.skipped)
        raise PartialSuccess(f"{len(view.skipped)} of {total} ticket(s) skipped")


# ------------------------------------------------------------------- hold, priority and place


@app.command()
def hold(
    ctx: typer.Context,
    ticket_ids: Annotated[list[int], typer.Argument(metavar="ID...", help="Ticket numbers.")],
    json_output: JsonFlag = False,
) -> None:
    """Hold ready tickets again, so that they do not run until 'ticket approve'."""
    chosen = options(ctx)
    with _failures():
        view = control.hold(_config(chosen), ticket_ids)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        for ticket_id in view.held:
            typer.echo(f"held ticket {ticket_id}")
        for ticket_id in view.unchanged:
            typer.echo(f"ticket {ticket_id} is already held")
        for skip in view.skipped:
            typer.echo(f"skipped ticket {skip.id}: {skip.reason}", err=True)
    if view.skipped:
        total = len(view.held) + len(view.unchanged) + len(view.skipped)
        raise PartialSuccess(f"{len(view.skipped)} of {total} ticket(s) skipped")


def _line_change(view: control.LineChangeView, json_output: bool, done: str) -> None:
    if json_output:
        emit_json(view)
        return
    old = f"{view.old_priority} ({view.old_band})"
    new = f"{view.priority} ({view.band})"
    if view.changed:
        typer.echo(f"ticket {view.id} {done}: priority {old} -> {new}, place {view.position}")
    else:
        typer.echo(f"ticket {view.id} is already there: priority {new}, place {view.position}")
    for note in view.notes:
        typer.echo(f"note: {note}")


@app.command("set")
def set_command(
    ctx: typer.Context,
    ticket_id: TicketId,
    priority: Annotated[
        str | None,
        typer.Option(
            "--priority",
            metavar="urgent|high|normal|low|N",
            help="A band, or a number from 0 to 100.",
        ),
    ] = None,
    follow_tracker: Annotated[
        bool,
        typer.Option(
            "--follow-tracker",
            help="Let the priority follow the tracker's again, through tracker_priorities.",
        ),
    ] = False,
    tracker_priority: Annotated[
        str | None,
        typer.Option(
            "--tracker-priority",
            metavar="WORD",
            help="Store the tracker's new priority word (for a tracker sync); any state.",
        ),
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    """Change the priority of a held or ready ticket, or the tracker's priority of a ticket."""
    chosen = options(ctx)
    as_json = json_output or chosen.json_output
    if sum((priority is not None, follow_tracker, tracker_priority is not None)) != 1:
        raise typer.BadParameter(
            "give exactly one of --priority, --follow-tracker and --tracker-priority"
        )
    if tracker_priority is not None:
        with _failures():
            change = control.set_tracker_priority(_config(chosen), ticket_id, tracker_priority)
        if as_json:
            emit_json(change)
        elif not change.changed:
            word = change.tracker_priority
            typer.echo(f"ticket {change.id} has tracker priority {word!r} already")
        else:
            typer.echo(
                f"tracker priority of ticket {change.id} is {change.tracker_priority!r}; "
                f"priority {change.old_priority} -> {change.priority}"
                + ("" if change.follows_tracker else " (set by hand, kept)")
            )
        return
    with _failures():
        if follow_tracker:
            view = control.follow_tracker(_config(chosen), ticket_id)
        else:
            assert priority is not None  # noqa: S101 - one of the three, checked above
            view = control.set_priority(_config(chosen), ticket_id, priority)
    _line_change(view, as_json, "changed")


@app.command("move")
def move_command(
    ctx: typer.Context,
    ticket_id: TicketId,
    top: Annotated[bool, typer.Option("--top", help="To the top of its queue's line.")] = False,
    bottom: Annotated[
        bool,
        typer.Option(
            "--bottom",
            help="After every other ticket of its priority, which does not change.",
        ),
    ] = False,
    before: Annotated[
        int | None,
        typer.Option("--before", metavar="ID", help="Right before this ticket of the same queue."),
    ] = None,
    json_output: JsonFlag = False,
) -> None:
    """Move a held or ready ticket inside its queue's line."""
    chosen = options(ctx)
    if top + bottom + (before is not None) != 1:
        raise typer.BadParameter("give one of --top, --bottom or --before ID")
    with _failures():
        view = control.move(_config(chosen), ticket_id, before=before, bottom=bottom)
    if bottom:
        where = "moved to the bottom"
    elif before is None:
        where = "moved to the top"
    else:
        where = f"moved before ticket {view.before}"
    _line_change(view, json_output or chosen.json_output, where)


# -------------------------------------------------------------------------- cancel and requeue


@app.command()
def cancel(ctx: typer.Context, ticket_id: TicketId, json_output: JsonFlag = False) -> None:
    """Cancel a ticket and stop its running job.

    A ticket in review or a blocked ticket can be cancelled too: only the ticket changes, its
    pull request and branch stay as they are.
    """
    chosen = options(ctx)
    with _failures():
        view = control.cancel(_config(chosen), ticket_id)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        stopped = f"; cancelled {len(view.cancelled_runs)} run(s)" if view.cancelled_runs else ""
        typer.echo(f"ticket {view.id} is cancelled{stopped}")
        if view.pr_url:
            typer.echo(f"its pull request {view.pr_url} and its branch are left as they are")


@app.command()
def requeue(
    ctx: typer.Context,
    ticket_id: TicketId,
    reset: Annotated[
        bool, typer.Option("--reset", help="Also clear the attempt and failure counts.")
    ] = False,
    json_output: JsonFlag = False,
) -> None:
    """Make a blocked or cancelled ticket ready again."""
    chosen = options(ctx)
    with _failures():
        view = control.requeue(_config(chosen), ticket_id, reset=reset)
    if json_output or chosen.json_output:
        emit_json(view)
    else:
        typer.echo(f"ticket {view.id} is ready")
