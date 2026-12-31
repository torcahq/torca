"""The GitHub Issues feeder: trusted, labelled issues become torca tickets (SPEC R14, §5.1).

torca tickets stays the only queue. One :func:`import_pass` looks at the open issues that carry
the ready label in every repository of every ``github_issues`` tracker and imports each one once,
as a ticket with ``external_ref = "gh:<owner>/<name>#<number>"`` (unique in the store, so a
second import is impossible even if two passes raced).

An issue is imported only if

- the person who last applied the ready label is trusted
  (:mod:`~torca_tracker_github_issues.trusted`),
  and
- nothing changed on the issue after that label event (``updated_at`` is not later): the trust
  is about who applied the label, so a title or body edited afterwards, by anyone, is not what
  that person approved. Re-applying the label approves the issue as it is then.

An untrusted issue gets one comment that explains who may trigger work; a hidden marker
``<!-- torca dedup=… -->`` in the comment keeps later passes from posting it again. A failed
GitHub lookup skips the issue for this pass, without a comment.

Dependencies are this feeder's business only (the core knows just ``after``). A body line
``Depends on #12``, ``Depends on owner/name#12`` or ``Depends on: #12, #13`` (any case, at most
:data:`MAX_DEPENDENCIES` per issue) names an issue this one waits for. One that is a ticket goes
into the new ticket's ``after``; else, while it is open or cannot be read, the issue is not
imported (no comment); a closed one is ignored. Trusted issues with the ready label whose
dependencies form a cycle are not imported, and each gets one comment that names the cycle.

An imported issue gets one comment that names the ticket, then the label :data:`QUEUED_LABEL`.
The label marks the import as finished: a pass that finds the ticket but not the label (the
writes failed last time) posts the comment if it is missing and adds the label.

Requests of one pass: one ``list`` request per repository page, then per issue not imported yet
one events request and at most one permission request per new labeller and repository. An
untrusted issue adds one comments request (and one comment the first time); an imported issue
adds one comment and one label request, once. Each dependency that is not a ticket adds one issue
request per tracker and pass, and an issue in a cycle one comments request.

The way back is :func:`sync_pass`: each ticket with a ``gh:`` ``external_ref`` that changed since
the last sync gets the one label of its state (none once ``done`` or ``cancelled``) and, once
each, a comment for its pull request, a block and the end. It never closes, reopens or edits an
issue. Comments are public, so they carry only torca's own words: never the agent's summary,
flags or a ticket comment. The cursor is the ``(updated_at, id)`` of the last ticket synced, in
the ``events`` table as :data:`SYNC_EVENT`. Per changed ticket: at most 4 label requests, plus
one comments request and the new comments if it has something to say.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime

from pydantic import BaseModel, ConfigDict

from torca.config.resolve import _repo_slug
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver
from torca.control.tickets import LineInput, _add, _Context
from torca.model import ItemState, TicketSource
from torca.plugins import TrackerError, TrackerNotFound, TrackerUnavailable
from torca.publishers.github_app import shared_app
from torca.store import Store, Ticket
from torca.trackers.tickets import TicketsTracker, tracker_name
from torca_tracker_github_issues.api import DEFAULT_API_URL, GithubIssuesApi, Issue
from torca_tracker_github_issues.tracker import GithubIssuesTracker
from torca_tracker_github_issues.trusted import LabelEvent, TrustCheck, Verdict, explain

__all__ = [
    "BLOCKED_LABEL",
    "IN_REVIEW_LABEL",
    "MAX_DEPENDENCIES",
    "QUEUED_LABEL",
    "RUNNING_LABEL",
    "SYNC_EVENT",
    "FeedResult",
    "Imported",
    "PassEvents",
    "SyncResult",
    "TrackerFeed",
    "dedup_marker",
    "external_ref",
    "feeds_for",
    "import_pass",
    "repo_projects",
    "sync_pass",
]

QUEUED_LABEL = "torca:queued"
"""Put on an issue once it is a ticket and its comment is posted."""
RUNNING_LABEL = "torca:running"
IN_REVIEW_LABEL = "torca:in-review"
BLOCKED_LABEL = "torca:blocked"
SYNC_EVENT = "github.sync"
"""The ``events`` type that holds the cursor of :func:`sync_pass`."""

_STATE_LABELS = (QUEUED_LABEL, RUNNING_LABEL, IN_REVIEW_LABEL, BLOCKED_LABEL)
# ``done`` and ``cancelled`` have no label. A claimed ticket counts as running: its job is
# submitted, and the store only says ``running`` once the run is reported.
_LABEL_OF = {
    ItemState.HELD: QUEUED_LABEL,
    ItemState.READY: QUEUED_LABEL,
    ItemState.RETRY: QUEUED_LABEL,
    ItemState.CLAIMED: RUNNING_LABEL,
    ItemState.RUNNING: RUNNING_LABEL,
    ItemState.IN_REVIEW: IN_REVIEW_LABEL,
    ItemState.BLOCKED: BLOCKED_LABEL,
}
_GH_REF = re.compile(r"gh:([^#\s]+/[^#\s]+)#([0-9]+)")
MAX_DEPENDENCIES = 20
_DEP = r"(?:[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)?#[0-9]{1,10}\b"
# A line of its own (a list item counts), so prose and quotes that mention one do not.
_DEP_LINE = re.compile(
    rf"^[ \t]*(?:[-*+][ \t]+)?depends on[ \t]*:?[ \t]*"
    rf"({_DEP}(?:(?:[ \t]*,(?:[ \t]*and\b)?|[ \t]+and\b)[ \t]*{_DEP})*)",
    re.IGNORECASE | re.MULTILINE,
)


TrackerKeys = GithubIssuesTracker.Config

_log = logging.getLogger(__name__)


def external_ref(repo: str, number: int) -> str:
    """``gh:<owner>/<name>#<number>``; the repository in lower case, as GitHub ignores case."""
    return f"gh:{repo.casefold()}#{number}"


def dedup_marker(key: str) -> str:
    """The hidden line that identifies a torca comment by its dedup key."""
    return f"<!-- torca dedup={key} -->"


class PassEvents:
    """The :class:`~torca_tracker_github_issues.trusted.TrustLookups` of a feed.

    Keeps each issue's label events for one pass, so the trust check and the edit check share
    one events request. :meth:`clear` at the start of a pass."""

    def __init__(self, api: GithubIssuesApi) -> None:
        self._api = api
        self._events: dict[tuple[str, int], list[LabelEvent]] = {}

    def clear(self) -> None:
        self._events.clear()

    def label_events(self, repo: str, number: int) -> list[LabelEvent]:
        key = (repo.casefold(), number)
        found = self._events.get(key)
        if found is None:
            found = [
                LabelEvent(e.event, e.label, e.actor or None, e.created_at)
                for e in self._api.label_events(repo, number)
            ]
            self._events[key] = found
        return found

    def permission(self, repo: str, login: str) -> str:
        return self._api.permission(repo, login)


@dataclass(frozen=True)
class TrackerFeed:
    """What one ``github_issues`` tracker needs: its client, the cached lookups, the check."""

    api: GithubIssuesApi
    events: PassEvents
    trust: TrustCheck

    @classmethod
    def build(cls, api: GithubIssuesApi, allowed_actors: Sequence[str]) -> TrackerFeed:
        events = PassEvents(api)
        return cls(api, events, TrustCheck(events, allowed_actors=allowed_actors))


def feeds_for(
    config: TorcaConfig, resolver: SecretResolver | None = None
) -> dict[str, TrackerFeed]:
    """A real :class:`TrackerFeed` for every ``github_issues`` tracker, by tracker name."""
    return {
        name: TrackerFeed.build(
            GithubIssuesApi(
                token=tracker.token,
                api_url=tracker.api_url or DEFAULT_API_URL,
                resolver=resolver,
                app=(
                    shared_app(
                        tracker.app_id, tracker.private_key, tracker.api_url or DEFAULT_API_URL
                    )
                    if tracker.auth == "app" and tracker.app_id is not None
                    else None
                ),
            ),
            tracker.allowed_actors,
        )
        for name, tracker in github_trackers(config).items()
    }


def github_trackers(config: TorcaConfig) -> dict[str, TrackerKeys]:
    """The validated keys of every ``github_issues`` tracker, by tracker name, in name order."""
    out: dict[str, TrackerKeys] = {}
    for name, tracker in sorted(config.trackers.items()):
        if tracker.type == "github_issues":
            keys = tracker.plugin_config
            assert isinstance(keys, TrackerKeys)  # noqa: S101 - validated when the file loaded
            out[name] = keys
    return out


@dataclass(frozen=True)
class Imported:
    """An issue that is now ticket ``ticket_id``."""

    issue: str
    ticket_id: int


@dataclass
class FeedResult:
    """What one pass did. Issues are named ``owner/name#number``.

    ``skipped`` holds the issues left for a later pass and why: a failed lookup, an edit after
    the label, an open dependency or a dependency cycle. ``unmapped`` holds the repositories that
    do not map to exactly one project."""

    imported: list[Imported] = field(default_factory=list)
    untrusted: dict[str, str] = field(default_factory=dict)
    skipped: dict[str, str] = field(default_factory=dict)
    unmapped: dict[str, str] = field(default_factory=dict)

    def counts(self) -> dict[str, int]:
        return {
            "imported": len(self.imported),
            "untrusted": len(self.untrusted),
            "skipped": len(self.skipped),
            "unmapped": len(self.unmapped),
        }


def repo_projects(config: TorcaConfig, repo: str) -> list[str]:
    """The projects whose ``repo`` is ``repo`` (the rule of ``project_for``), in name order."""
    wanted = _repo_slug(repo)
    return [n for n in sorted(config.projects) if _repo_slug(config.projects[n].repo) == wanted]


def import_pass(
    config: TorcaConfig,
    store: Store,
    feeds: Mapping[str, TrackerFeed],
    *,
    dry_run: bool = False,
) -> FeedResult:
    """One feeder pass over every ``github_issues`` tracker in ``config``.

    ``feeds`` holds the :class:`TrackerFeed` of each such tracker, by name (:func:`feeds_for`
    builds the real ones). With ``dry_run`` nothing is written: ``imported`` lists the issues
    that would be imported, with ticket id 0.
    """
    result = FeedResult()
    ctx = _Context(
        config, store, TicketsTracker(tracker_name(config), store=store, torca_config=config)
    )
    # Every issue is listed before any is imported: a cycle can span repositories and trackers.
    found: list[_Issue] = []
    for name, tracker in github_trackers(config).items():
        feed = feeds[name]
        feed.events.clear()
        feed.trust.new_pass()
        is_open: dict[tuple[str, int], bool] = {}
        for repo in tracker.repos:
            projects = repo_projects(config, repo)
            if len(projects) != 1:
                result.unmapped[repo] = (
                    f"several projects have this repo: {', '.join(projects)}"
                    if projects
                    else "no project has this repo"
                )
                continue
            try:
                issues = feed.api.list_issues(repo, tracker.ready_label)
            except (TrackerError, TrackerUnavailable) as e:
                result.skipped[repo] = f"cannot list issues: {e}"
                continue
            found += [
                _Issue(ctx, tracker, feed, repo, projects[0], issue, is_open) for issue in issues
            ]
    cycles = _cycles(found)
    for it in found:
        _one(it, result, cycles.get(it.ref), dry_run=dry_run)
    return result


@dataclass(frozen=True)
class _Issue:
    ctx: _Context
    tracker: TrackerKeys
    feed: TrackerFeed
    repo: str
    project: str
    issue: Issue
    is_open: dict[tuple[str, int], bool]
    """Whether a dependency is open, as read in this pass with this tracker's client."""

    @property
    def dependencies(self) -> list[tuple[str, int]]:
        """``(repository, number)`` of each issue the body says this one depends on."""
        found: dict[tuple[str, int], None] = {}
        for line in _DEP_LINE.finditer(self.issue.body):
            for wanted in re.findall(_DEP, line[1]):
                repo, _, number = wanted.partition("#")
                found[((repo or self.repo).casefold(), int(number))] = None
        return list(found)[:MAX_DEPENDENCIES]

    @property
    def name(self) -> str:
        return f"{self.repo}#{self.issue.number}"

    @property
    def ref(self) -> str:
        return external_ref(self.repo, self.issue.number)


def _cycles(issues: Sequence[_Issue]) -> dict[str, list[str]]:
    """The shortest dependency cycle through each issue that is in one, by ``external_ref``.

    Only trusted issues with the ready label that are not tickets yet take part; a cycle through
    any other issue just leaves them waiting for an open dependency."""
    waiting = {
        it.ref: it for it in issues if it.dependencies and _ticket_id(it.ctx.store, it.ref) is None
    }
    graph = {ref: [external_ref(*d) for d in it.dependencies] for ref, it in waiting.items()}
    trusted = {}
    for ref, it in waiting.items():
        if _way_back(graph, ref) is None:  # No trust lookups for issues in no cycle.
            continue
        try:
            label = it.tracker.ready_label
            if it.feed.trust.check(it.repo, it.issue.number, label).trusted:
                trusted[ref] = graph[ref]
        except (TrackerError, TrackerUnavailable):
            pass  # :func:`_one` reports it.
    return {ref: cycle for ref in trusted if (cycle := _way_back(trusted, ref)) is not None}


def _way_back(graph: Mapping[str, Sequence[str]], start: str) -> list[str] | None:
    """The shortest path from ``start`` to itself, both ends included."""
    paths = [[start]]
    seen: set[str] = set()
    for path in paths:  # Grows while it is walked: breadth first.
        for ref in graph.get(path[-1], ()):
            if ref == start:
                return [*path, ref]
            if ref in graph and ref not in seen:
                seen.add(ref)
                paths.append([*path, ref])
    return None


def _one(it: _Issue, result: FeedResult, cycle: list[str] | None, *, dry_run: bool) -> None:
    try:
        existing = _ticket_id(it.ctx.store, it.ref)
        if existing is not None:
            # Only while it waits and has no state label: else :func:`sync_pass` owns them.
            if not dry_run and _unannounced(it, existing):
                _announce(it, existing)
            return
        verdict = it.feed.trust.check(it.repo, it.issue.number, it.tracker.ready_label)
        if not verdict.trusted:
            result.untrusted[it.name] = verdict.reason
            if not dry_run:
                _explain(it, verdict)
            return
        # Before the edit check: torca's own comment on the cycle counts as a change.
        if cycle is not None:
            _hold_cycle(it, result, cycle, dry_run=dry_run)
            return
        changed = _changed_after_label(it)
        if changed:
            result.skipped[it.name] = changed
            return
        after, waiting = _resolve_dependencies(it)
        if waiting:
            result.skipped[it.name] = f"waits for open dependencies: {', '.join(waiting)}"
            return
        if dry_run:
            result.imported.append(Imported(it.name, 0))
            return
        ticket_id, created = _import(it, verdict.actor or "", after)
        result.imported.append(Imported(it.name, ticket_id))
        _announce(it, ticket_id, posted=False if created else None)
    except (TrackerError, TrackerUnavailable) as e:
        # Not an answer: try again next pass, and say nothing on the issue.
        result.skipped.setdefault(it.name, f"GitHub lookup failed: {e}")


def _hold_cycle(it: _Issue, result: FeedResult, cycle: list[str], *, dry_run: bool) -> None:
    # In code spans: a plain reference would add an event to the other issue.
    path = " → ".join(f"`{ref.removeprefix('gh:')}`" for ref in cycle)
    result.skipped[it.name] = f"dependency cycle: {path}"
    if dry_run:
        return
    body = (
        f"torca did not import this issue, because its dependencies form a cycle: {path}\n\n"
        "Remove one of these dependencies, then remove the "
        f"`{it.tracker.ready_label}` label and apply it again on each issue of the cycle."
    )
    key = f"cycle:{it.ref}:{','.join(sorted(set(cycle)))}"
    _comment_once(it, body, key, posted=None)


def _resolve_dependencies(it: _Issue) -> tuple[list[int], list[str]]:
    """The ticket ids the new ticket comes after, and the open issues it has to wait for."""
    after: list[int] = []
    waiting: list[str] = []
    for repo, number in it.dependencies:
        ticket_id = _ticket_id(it.ctx.store, external_ref(repo, number))
        if ticket_id is not None:
            after.append(ticket_id)
            continue
        if (repo, number) not in it.is_open:
            it.is_open[repo, number] = _is_open(it.feed.api, repo, number)
        if it.is_open[repo, number]:
            waiting.append(f"{repo}#{number}")
    return after, waiting


def _is_open(api: GithubIssuesApi, repo: str, number: int) -> bool:
    """Whether the issue is open; one that cannot be read counts as open."""
    try:
        return api.issue_state(repo, number) != "closed"
    except (TrackerError, TrackerUnavailable) as e:
        _log.info("github issues: cannot read %s#%d, taken as open: %s", repo, number, e)
        return True


def _labels(issue: Issue) -> set[str]:
    return {label.casefold() for label in issue.labels}


def _unannounced(it: _Issue, ticket_id: int) -> bool:
    if _labels(it.issue) & {label.casefold() for label in _STATE_LABELS}:
        return False
    ticket = it.ctx.store.get_ticket(ticket_id)
    return ticket is not None and _LABEL_OF.get(ticket.state) == QUEUED_LABEL


def _ticket_id(store: Store, ref: str) -> int | None:
    with store.read() as db:
        row = db.execute("SELECT id FROM tickets WHERE external_ref = ?", (ref,)).fetchone()
    return None if row is None else int(row[0])


def _changed_after_label(it: _Issue) -> str:
    """Why the issue may differ from what the labeller saw, or ``""``."""
    wanted = it.tracker.ready_label.casefold()
    applied = [
        (event.created_at, index)
        for index, event in enumerate(it.feed.events.label_events(it.repo, it.issue.number))
        if event.event == "labeled" and event.label.casefold() == wanted
    ]
    if not applied:  # The trust check needs one; this is a backstop.
        return f"no {it.tracker.ready_label!r} label event"
    labelled_at, _ = max(applied)
    # Strict on purpose: any slack lets the issue's author race an edit in right after the label.
    # If GitHub stamps updated_at after the label event, the issue is skipped (and logged), never
    # imported with content nobody trusted.
    if it.issue.updated_at > labelled_at:
        return (
            f"the issue changed after the {it.tracker.ready_label!r} label was applied; "
            "apply the label again to import it as it is now"
        )
    return ""


def _import(it: _Issue, actor: str, after: Sequence[int]) -> tuple[int, bool]:
    """Add the ticket; ``(id, created)``, ``created`` False if the ``external_ref`` existed."""
    issue = it.issue
    line = LineInput(
        title=issue.title,
        repo=it.project,
        body=issue.body,
        external_ref=it.ref,
        source=TicketSource(
            system="github",
            id=it.ref.removeprefix("gh:"),
            key=f"#{issue.number}",
            type="issue",
            url=issue.html_url,
            rev=issue.updated_at.isoformat(),
        ),
        after=list(after),
    )
    view = _add(it.ctx, line, created_by=f"github:{actor}")
    if view.created:
        it.ctx.store.add_ticket_event(
            view.id,
            "comment",
            body=f"imported from {issue.html_url}, labelled by {actor}",
            dedup_key=f"github.import:{it.ref}",
            data={"url": issue.html_url, "labelled_by": actor},
        )
    return view.id, view.created


def _explain(it: _Issue, verdict: Verdict) -> None:
    body, key = explain(
        verdict, it.repo, it.issue.number, it.tracker.ready_label, it.tracker.allowed_actors
    )
    _comment_once(it, body, key, posted=None)


def _announce(it: _Issue, ticket_id: int, *, posted: bool | None = None) -> None:
    """Post the comment that names the ticket (once), then add :data:`QUEUED_LABEL`.

    ``posted=False`` says that no such comment can exist yet (the ticket is new)."""
    body = f"torca queued this issue as ticket {ticket_id}."
    _comment_once(it, body, f"queued:{it.ref}", posted=posted)
    it.feed.api.add_labels(it.repo, it.issue.number, [QUEUED_LABEL])


def _comment_once(it: _Issue, body: str, key: str, *, posted: bool | None) -> None:
    marker = dedup_marker(key)
    api = it.feed.api
    if posted is None:
        posted = any(marker in c.body for c in api.list_comments(it.repo, it.issue.number))
    if not posted:
        api.create_comment(it.repo, it.issue.number, f"{body}\n\n{marker}")


@dataclass
class SyncResult:
    """What one :func:`sync_pass` did. Issues are named ``owner/name#number``.

    ``gone`` holds the issues GitHub no longer has, ``failed`` those GitHub refused (retried next
    pass) and why. ``unavailable`` says why the pass stopped early, else ``""``."""

    synced: list[str] = field(default_factory=list)
    gone: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    unavailable: str = ""

    def counts(self) -> dict[str, int]:
        return {"synced": len(self.synced), "gone": len(self.gone), "failed": len(self.failed)}


def sync_pass(
    config: TorcaConfig,
    store: Store,
    api: GithubIssuesApi | Mapping[str, GithubIssuesApi],
) -> SyncResult:
    """Mirror the tickets that changed since the last pass back to their issues.

    ``api`` is one client for every repository, or the client of each ``github_issues`` tracker
    by name. Tickets of repositories that no tracker lists are left alone.

    If GitHub is unavailable the pass stops, and the cursor stays before the ticket it stopped
    at. A ticket GitHub refuses does not stop the others, but the cursor does not pass it.
    """
    clients: dict[str, GithubIssuesApi] = {}
    for name, tracker in github_trackers(config).items():
        client = api if isinstance(api, GithubIssuesApi) else api[name]
        for repo in tracker.repos:
            clients.setdefault(repo.casefold(), client)
    result = SyncResult()
    cursor = _cursor(store)
    changed = store.list_tickets() if cursor is None else store.tickets_since(cursor[0])
    reached = cursor
    for ticket in sorted(changed, key=lambda t: (t.updated_at, t.id)):
        position = (ticket.updated_at, ticket.id)
        if cursor is not None and position <= cursor:
            continue
        found = _GH_REF.fullmatch(ticket.external_ref or "")
        if found is not None and (target := clients.get(found[1].casefold())) is not None:
            repo, number = found[1], int(found[2])
            issue = f"{repo}#{number}"
            try:
                _mirror(store, target, repo, number, ticket)
                result.synced.append(issue)
            except TrackerUnavailable as e:
                result.unavailable = str(e)
                break
            except TrackerNotFound as e:
                result.gone.append(issue)
                if store.append_event(f"{SYNC_EVENT}.gone", dedup_key=f"{SYNC_EVENT}.gone:{issue}"):
                    _log.warning("github issues: %s is gone, not synced: %s", issue, e)
            except TrackerError as e:
                result.failed[issue] = str(e)
                continue
        if not result.failed:
            reached = position
    if reached is not None and reached != cursor:
        data = {"updated_at": reached[0].isoformat(), "ticket_id": reached[1]}
        store.append_event(SYNC_EVENT, data=data)
    return result


class _Cursor(BaseModel):
    """The fields of a :data:`SYNC_EVENT` that the sync reads back."""

    model_config = ConfigDict(extra="ignore", frozen=True, hide_input_in_errors=True)

    updated_at: datetime
    ticket_id: int


def _cursor(store: Store) -> tuple[datetime, int] | None:
    with store.read() as db:
        row = db.execute(
            "SELECT data_json FROM events WHERE type = ? ORDER BY id DESC LIMIT 1", (SYNC_EVENT,)
        ).fetchone()
    if row is None:
        return None
    data = _Cursor.model_validate_json(row[0])
    return data.updated_at, data.ticket_id


def _mirror(store: Store, api: GithubIssuesApi, repo: str, number: int, ticket: Ticket) -> None:
    """Set the issue's label to the ticket's state and post the comments it does not have yet."""
    wanted = _LABEL_OF.get(ticket.state)
    if wanted is not None:
        api.add_labels(repo, number, [wanted])
    for label in _STATE_LABELS:
        if label != wanted:
            api.remove_label(repo, number, label)
    comments: list[tuple[str, str]] = []  # (dedup key, text)
    if ticket.pr_url:
        text = f"Pull request for this issue: {ticket.pr_url}"
        comments.append((f"pr:{ticket.id}:{ticket.pr_url}", text))
    key = f"state:{ticket.id}:{ticket.state.value}:{ticket.runs}"
    if ticket.state is ItemState.BLOCKED:
        reason = _block_reason(store, ticket.id)
        text = f"torca ticket {ticket.id} is blocked"
        comments.append((key, f"{text}: {reason}" if reason else f"{text}."))
    elif ticket.state is ItemState.DONE:
        text = f"torca ticket {ticket.id} is done"
        if ticket.delivers == "review" and ticket.verdict:
            text += f"; the review says {ticket.verdict.upper()}"  # never the report text: public
        comments.append((key, f"{text}."))
    if not comments:
        return
    posted = [c.body for c in api.list_comments(repo, number)]
    for key, text in comments:
        marker = dedup_marker(key)
        if not any(marker in body for body in posted):
            api.create_comment(repo, number, f"{text}\n\n{marker}")


def _block_reason(store: Store, ticket_id: int) -> str:
    """The note of the latest change to ``blocked``.

    Only state changes are read: their notes are torca's own, unlike ticket comments and flags,
    which can quote the agent."""
    for event in reversed(store.ticket_events(ticket_id)):
        if event.data.get("to") == ItemState.BLOCKED.value:
            return event.body
    return ""
