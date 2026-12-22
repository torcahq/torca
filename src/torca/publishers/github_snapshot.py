"""All open pull requests of a GitHub repository in one read (BRIDGE-GITHUB-READS).

The Bridge's reconcile pass reads this snapshot once per repository and read token instead of
asking about every waiting ticket (``docs/landing.md``, "How often torca asks GitHub").

**GraphQL first.** One query per 100 open pull requests (all pages are read)::

    repository(owner, name) { pullRequests(states: OPEN, first: 100, after) { ... } }

GitHub prices a query by the connections it may fetch, divided by 100 and rounded, at least 1 point
("Rate limits and query limits for the GraphQL API"): this query needs 1 request for the pull
requests and 1 per pull request for its labels (``labels(first: 20)``), 101 in all, so **each page
costs 1 point**. Each pull request also gives what the merger needs: title, author, labels,
``reviewDecision`` and the combined checks of its head (``statusCheckRollup.state``, ``SUCCESS``,
``PENDING``, ``EXPECTED``, ``FAILURE`` or ``ERROR``; null when it has none). The points count
against the **GraphQL primary limit** (``x-ratelimit-resource: graphql``; 5,000 points an hour for a
user token, 5,000 up to 12,500 for an app installation), which is separate from the REST limit that
workers use to publish. ``baseRef { target { oid } }`` gives the current commit of each base branch
in the same query, and ``mergeable`` comes with each pull request (``UNKNOWN`` while GitHub computes
it).

**REST fallback.** When GraphQL is refused (GitHub Enterprise without it, a token without the
right, an answer of an unexpected shape), ``GET /repos/{o}/{r}/pulls?state=open&per_page=100``
is read page by page with ``If-None-Match``. GitHub: "making a conditional request does not count
against your primary rate limit if a 304 response is returned and the request was made while
correctly authorized with an Authorization header" ("Best practices for using the REST API").
The list has no ``mergeable``, review decision or checks: such a snapshot says
``mergeable_known = False`` and ``unknown`` for the other two, and no base heads (``base.sha``
of a listed pull request may lag its branch; the caller reads the branch as before). A refusal is
remembered for :data:`REFUSED_RETRY_S`.

**A field the credential may not read.** A GitHub App without the Checks or Commit statuses
permission gets the data with an error for each ``statusCheckRollup`` (or ``reviewDecision``), and
null in its place. That is no refusal: such a field is ``unknown`` for that pull request, never
``none``, and the rest is used. Any other error fails the read.

**Commit e-mails (the merger's ``allowed_emails``).** A project that publishes straight to
GitHub has no torca repos entry to read its commits from, so :func:`read_pull_commits` asks GitHub
for one pull request::

    repository(owner, name) { pullRequest(number) { headRefOid baseRefName commits(last: 100) {
      totalCount nodes { commit { author { email } committer { email } } } } } }

It is one connection of at most 100 nodes: 1 request, below 100, so **1 point** (the least a query
costs), and 100 nodes of the 500,000 a call may ask for ("Node limit"; ``first``/``last`` take 1 to
100). The same connection in the snapshot would be one more request for each of its 100 pull
requests: 201 requests, **2 points a page instead of 1**, and 10,100 more nodes, paid on every pass
for every open pull request, whether or not a project wants it. So the snapshot stays as it is, and
only a merger project with ``allowed_emails`` reads the commits, of only the pull requests that pass
every earlier requirement, once per head commit (:mod:`torca.core.steps.merger`). An answer whose
``headRefOid`` is not the head that was judged is not used. Not known (None, the pull request
waits): ``commits`` hidden by a permission error (an error with a path under ``commits`` does not
fail the read, like :data:`OPTIONAL_FIELDS` in the snapshot), more commits than were read
(``totalCount`` above 100), or an e-mail that is missing or empty. The e-mails are never logged.

**The limit.** :class:`Limits` keeps ``x-ratelimit-remaining`` and ``x-ratelimit-reset`` of the
last answer of each resource, per publisher (process-wide, like :func:`~.github_app.shared_app`),
and counts calls. With fewer than :data:`LOW_REMAINING` calls left a repository is read at most
every :data:`SLOW_INTERVAL_S`; at 0 not before the reset. Both raise
:class:`~torca.plugins.PublisherUnavailable` ("not now"), logged once per limit window.
"""

from __future__ import annotations

import json as jsonlib
import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime

import httpx

from torca.config.secrets import SecretValue
from torca.forges import LABEL_MAX, LOGIN_MAX, PullCommits, outside_text
from torca.plugins import (
    OpenPull,
    OpenPulls,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
)
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.github_limits import message, unavailable

__all__ = [
    "LOW_REMAINING",
    "PAGE_SIZE",
    "REFUSED_RETRY_S",
    "SLOW_INTERVAL_S",
    "WRITE_GAP_S",
    "Limits",
    "clear_shared",
    "read_open_pulls",
    "read_pull_commits",
    "shared_limits",
    "usage",
]

_log = logging.getLogger(__name__)

LOW_REMAINING = 500
"""Below this many calls left, snapshots are read only every :data:`SLOW_INTERVAL_S`, so that
workers can still publish."""
SLOW_INTERVAL_S = 300.0
WRITE_GAP_S = 1.0
"""Least time between two writes with one credential (GitHub's advice against secondary
limits: "wait at least one second between each request" that is a write)."""
REFUSED_RETRY_S = 3600.0
"""How long a GraphQL refusal sends this publisher to the REST fallback."""
PAGE_SIZE = 100
MAX_PAGES = 100
"""A safety stop: 10,000 open pull requests."""

QUERY = """query($owner: String!, $name: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 100, after: $after) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number url title headRefName headRefOid baseRefName isDraft isCrossRepository mergeable
        updatedAt reviewDecision author { login } labels(first: 20) { nodes { name } }
        statusCheckRollup { state } baseRef { target { oid } }
      }
    }
  }
}"""
COMMITS_READ = 100
"""Commits read per pull request for their e-mails (``commits(last: 100)``, GitHub's most)."""
COMMITS_QUERY = """query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      headRefOid baseRefName
      commits(last: 100) { totalCount nodes { commit { author { email } committer { email } } } }
    }
  }
}"""
_MERGEABLE = {"MERGEABLE": "clean", "CONFLICTING": "conflict"}
_REVIEW = {
    "APPROVED": "approved",
    "CHANGES_REQUESTED": "changes_requested",
    "REVIEW_REQUIRED": "review_required",
}
_ROLLUP = {
    "SUCCESS": "green",
    "PENDING": "pending",
    "EXPECTED": "pending",
    "FAILURE": "red",
    "ERROR": "red",
}
MAX_LABELS = 20
"""Labels read per pull request (``labels(first: 20)``); more are left out."""
# GraphQL error types that mean "this token or server may not use GraphQL here".
_REFUSED_TYPES = frozenset({"FORBIDDEN", "INSUFFICIENT_SCOPES", "UNAUTHORIZED"})


OPTIONAL_FIELDS = frozenset({"statusCheckRollup", "reviewDecision"})
"""Fields of a pull request the snapshot can do without."""


def _split_errors(errors: object) -> tuple[dict[int, set[str]], list[object]]:
    """The errors about an :data:`OPTIONAL_FIELDS` of one pull request (``path``: ``repository,
    pullRequests, nodes, <index>, <field>``) as node index -> fields, and all other errors."""
    hidden: dict[int, set[str]] = {}
    others: list[object] = []
    for error in errors if isinstance(errors, list) else [errors] if errors else []:
        path = error.get("path") if isinstance(error, dict) else None
        if (
            isinstance(path, list)
            and len(path) >= 5
            and path[:3] == ["repository", "pullRequests", "nodes"]
            and isinstance(path[3], int)
            and path[4] in OPTIONAL_FIELDS
        ):
            hidden.setdefault(path[3], set()).add(str(path[4]))
        else:
            others.append(error)
    return hidden, others


class _Refused(Exception):
    """GraphQL is refused or missing: use the REST fallback."""


@dataclass
class _Window:
    remaining: int
    reset: float


@dataclass
class Limits:
    """What one publisher knows of its GitHub limits; shared by every instance with the same
    settings (see :func:`shared_limits`)."""

    windows: dict[str, _Window] = field(default_factory=dict)
    """Resource (``core``, ``graphql``, ...) -> the last answer's remaining calls and reset."""
    calls: int = 0
    """Calls made, ever (a pass reports the difference)."""
    last_snapshots: dict[str, float] = field(default_factory=dict)
    """``owner/name`` -> when its last snapshot was read: each repository has its own turn."""
    graphql_refused_until: float = 0.0
    etags: dict[str, tuple[str, bytes]] = field(default_factory=dict)
    """REST fallback: page URL -> (ETag, its body)."""
    warned: set[tuple[str, float]] = field(default_factory=set)
    last_write: float = 0.0
    """When the last write (merge, retarget, delete) ended: writes are at least
    :data:`WRITE_GAP_S` apart."""
    writes_blocked_until: float = 0.0
    """A write answered "not now" with a time: no write is sent before it."""
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    write_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    """Held for the whole of one write, so that writes go one at a time."""

    def seen(self, resp: httpx.Response) -> None:
        """Count one answered call and keep its limit headers."""
        with self.lock:
            self.calls += 1
            headers = resp.headers
            try:
                remaining = int(headers["x-ratelimit-remaining"])
                reset = float(headers["x-ratelimit-reset"])
            except (KeyError, ValueError):
                return
            resource = headers.get("x-ratelimit-resource", "core")
            self.windows[resource] = _Window(remaining, reset)

    def left(self, now: float) -> dict[str, int]:
        """Calls left per resource, for windows not yet reset."""
        return {r: w.remaining for r, w in self.windows.items() if w.reset > now}

    def summary(self, now: float) -> str:
        left = self.left(now)
        return ", ".join(f"{r} {n} left" for r, n in sorted(left.items())) or "limit not seen"

    def gate(self, now: float, resources: tuple[str, ...], repo: str) -> None:
        """Raise :class:`PublisherUnavailable` when a snapshot of ``repo`` must not be read now."""
        live = [(r, w) for r, w in self.windows.items() if r in resources and w.reset > now]
        if not live:
            return
        resource, low = min(live, key=lambda rw: rw[1].remaining)
        if low.remaining <= 0:
            self._warn(resource, low.reset, f"GitHub {resource} limit used up")
            raise PublisherUnavailable(
                f"GitHub {resource} limit used up until the reset", low.reset - now
            )
        last = self.last_snapshots.get(repo)
        if low.remaining < LOW_REMAINING and last is not None:
            wait = last + SLOW_INTERVAL_S - now
            self._warn(
                resource,
                low.reset,
                f"{low.remaining} GitHub {resource} calls left: pull requests are read only "
                f"every {SLOW_INTERVAL_S:.0f} s until the reset",
            )
            if wait > 0:
                raise PublisherUnavailable(
                    f"{low.remaining} GitHub {resource} calls left: next read in {wait:.0f} s",
                    wait,
                )

    def _warn(self, resource: str, reset: float, text: str) -> None:
        key = (resource, reset)
        if key in self.warned:
            return
        self.warned.add(key)
        _log.warning("github: %s (reset at %s)", text, datetime.fromtimestamp(reset).isoformat())


_SHARED: dict[tuple[str, str, str], Limits] = {}
_SHARED_LOCK = threading.Lock()


def shared_limits(api_url: str, identity: str, owner: str = "") -> Limits:
    """The process-wide :class:`Limits` of the publisher with ``api_url`` and the token named by
    ``identity`` (a secret reference or app id, never a token), so it outlives one pass. GitHub
    counts an app's limit per installation, so an app also gives the ``owner`` it is installed
    on."""
    key = (api_url.rstrip("/"), identity, owner.lower())
    with _SHARED_LOCK:
        found = _SHARED.get(key)
        if found is None:
            found = _SHARED[key] = Limits()
        return found


def usage(api_url: str, identity: str, now: float) -> tuple[int, str]:
    """Calls made so far with ``identity``, over all its owners, and what is left for each."""
    with _SHARED_LOCK:
        mine = {
            o: v for (u, i, o), v in _SHARED.items() if (u, i) == (api_url.rstrip("/"), identity)
        }
    left = [f"{o}: {v.summary(now)}" if o else v.summary(now) for o, v in sorted(mine.items())]
    return sum(v.calls for v in mine.values()), "; ".join(left) or "limit not seen"


def clear_shared() -> None:
    """Forget every :class:`Limits` (tests)."""
    with _SHARED_LOCK:
        _SHARED.clear()


def graphql_url(api_url: str) -> str:
    """``https://api.github.com/graphql``; on GitHub Enterprise ``/api/v3`` -> ``/api/graphql``."""
    api_url = api_url.rstrip("/")
    if api_url.endswith("/api/v3"):
        return api_url[: -len("/v3")] + "/graphql"
    return api_url + "/graphql"


@dataclass
class _Reader:
    client: httpx.Client
    api_url: str
    secret: SecretValue
    owner: str
    name: str
    limits: Limits
    now: float

    def _send(
        self,
        method: str,
        url: str,
        *,
        json: dict[str, object] | None = None,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        sent = {
            "Authorization": f"Bearer {self.secret.get_secret_value()}",
            "Accept": "application/vnd.github+json",
            "User-Agent": "torca",
            **(headers or {}),
        }
        try:
            resp = self.client.request(method, url, headers=sent, json=json)
        except httpx.HTTPError as e:
            raise PublisherUnavailable(f"GitHub is unreachable: {type(e).__name__}") from e
        self.limits.seen(resp)
        not_now = unavailable(resp, f"{method} {url.removeprefix(self.api_url)}", self.now)
        if not_now is not None:
            raise not_now
        return resp

    # -------------------------------------------------------------------------------- GraphQL

    def graphql(self) -> OpenPulls:
        pulls: list[OpenPull] = []
        bases: dict[str, str] = {}
        after: str | None = None
        url = graphql_url(self.api_url)
        for _ in range(MAX_PAGES):
            variables = {"owner": self.owner, "name": self.name, "after": after}
            resp = self._send("POST", url, json={"query": QUERY, "variables": variables})
            if resp.status_code in (401,):
                raise PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} GitHub answered 401 for {url}")
            if resp.status_code >= 300:
                raise _Refused(f"GraphQL answered {resp.status_code}: {message(resp)}")
            try:
                body = resp.json()
            except ValueError as e:
                raise _Refused("GraphQL gave no JSON") from e
            hidden, errors = _split_errors(body.get("errors") if isinstance(body, dict) else None)
            if errors:
                types = {str(e.get("type", "")) for e in errors if isinstance(e, dict)}
                if "RATE_LIMITED" in types:
                    raise PublisherUnavailable("GitHub GraphQL: rate limited", None)
                text = "; ".join(str(e.get("message", "")) for e in errors if isinstance(e, dict))
                if types & _REFUSED_TYPES or "not accessible" in text.lower():
                    raise _Refused(f"GraphQL refused: {text[:200]}")
                raise PublisherError(
                    f"GitHub GraphQL failed for {self.owner}/{self.name}: {text[:200]}"
                )
            data = body.get("data") if isinstance(body, dict) else None
            if isinstance(data, dict) and "repository" in data and data["repository"] is None:
                # One repository this token cannot see: no reason to give up GraphQL for the others.
                raise PublisherError(f"GitHub shows no repository {self.owner}/{self.name}")
            try:
                conn = body["data"]["repository"]["pullRequests"]
                nodes = conn["nodes"]
                more = bool(conn["pageInfo"]["hasNextPage"])
                after = conn["pageInfo"]["endCursor"]
                for index, node in enumerate(nodes):
                    unknown = hidden.get(index, set())
                    if node.get("isCrossRepository"):
                        continue
                    base = str(node["baseRefName"])
                    target = (node.get("baseRef") or {}).get("target") or {}
                    if target.get("oid"):
                        bases[base] = str(target["oid"])
                    labels = (node.get("labels") or {}).get("nodes") or []
                    rollup = node.get("statusCheckRollup")
                    pulls.append(
                        OpenPull(
                            number=int(node["number"]),
                            url=str(node["url"]),
                            head=str(node["headRefName"]),
                            head_sha=str(node.get("headRefOid") or ""),
                            base=base,
                            draft=bool(node.get("isDraft")),
                            mergeable=_MERGEABLE.get(str(node.get("mergeable")), "unknown"),
                            updated_at=node.get("updatedAt"),
                            title=outside_text(str(node.get("title") or "")),
                            author=outside_text(_login(node.get("author")), LOGIN_MAX),
                            labels=[outside_text(str(lb["name"]), LABEL_MAX) for lb in labels],
                            review_decision=(
                                "unknown"
                                if "reviewDecision" in unknown
                                else _REVIEW.get(str(node.get("reviewDecision")), "none")
                            ),
                            checks=(
                                "unknown"
                                if "statusCheckRollup" in unknown
                                else _ROLLUP.get(str(rollup.get("state")), "unknown")
                                if isinstance(rollup, dict)
                                else "none"
                            ),
                        )
                    )
            except (KeyError, TypeError, ValueError, AttributeError) as e:
                raise _Refused(f"GraphQL answer of an unexpected shape: {type(e).__name__}") from e
            if not more:
                return OpenPulls(pulls=pulls, base_heads=bases)
            if not after:
                raise PublisherError("GitHub GraphQL gave no cursor for the next page")
        raise PublisherError(f"more than {MAX_PAGES * PAGE_SIZE} open pull requests")

    def pull_commits(self, number: int) -> PullCommits:
        """The commit e-mails of pull request ``number`` (see the module docstring)."""
        url = graphql_url(self.api_url)
        variables = {"owner": self.owner, "name": self.name, "number": number}
        resp = self._send("POST", url, json={"query": COMMITS_QUERY, "variables": variables})
        where = f"{self.owner}/{self.name}#{number}"
        if resp.status_code in (401, 403):
            raise PublisherAuthError(
                f"{PUBLISHER_AUTH_DETAIL} GitHub answered {resp.status_code} for {url}"
            )
        if resp.status_code >= 300:
            raise PublisherError(f"GitHub GraphQL answered {resp.status_code} for {where}")
        try:
            body = resp.json()
        except ValueError as e:
            raise PublisherError(f"GitHub GraphQL gave no JSON for {where}") from e
        errors = body.get("errors") if isinstance(body, dict) else None
        hidden = False
        others: list[object] = []
        for error in errors if isinstance(errors, list) else [errors] if errors else []:
            path = error.get("path") if isinstance(error, dict) else None
            if isinstance(path, list) and path[:3] == ["repository", "pullRequest", "commits"]:
                hidden = True
            else:
                others.append(error)
        if others:
            types = {str(e.get("type", "")) for e in others if isinstance(e, dict)}
            if "RATE_LIMITED" in types:
                raise PublisherUnavailable("GitHub GraphQL: rate limited", None)
            # The message is GitHub's, about the query; it names no e-mail.
            text = "; ".join(str(e.get("message", "")) for e in others if isinstance(e, dict))
            raise PublisherError(f"GitHub GraphQL failed for {where}: {text[:200]}")
        try:
            pull = body["data"]["repository"]["pullRequest"]
            if pull is None:
                raise PublisherError(f"GitHub shows no pull request {where}")
            head = str(pull.get("headRefOid") or "")
            base = str(pull.get("baseRefName") or "")
            if not head or not base:
                raise PublisherError(f"GitHub gave no head or base for {where}")
            commits = pull.get("commits")
            emails: tuple[str, ...] | None = None
            if not hidden and isinstance(commits, dict):
                nodes = commits.get("nodes")
                total = commits.get("totalCount")
                if isinstance(nodes, list) and isinstance(total, int) and total <= len(nodes):
                    emails = _emails(nodes)
        except (KeyError, TypeError, AttributeError) as e:
            raise PublisherError(
                f"GitHub GraphQL answer of an unexpected shape for {where}: {type(e).__name__}"
            ) from e
        return PullCommits(head_sha=head, base=base, emails=emails)

    # ----------------------------------------------------------------------------------- REST

    def rest(self) -> OpenPulls:
        pulls: list[OpenPull] = []
        root = f"{self.api_url}/repos/{self.owner}/{self.name}/pulls"
        for page in range(1, MAX_PAGES + 1):
            url = f"{root}?state=open&per_page={PAGE_SIZE}&page={page}"
            cached = self.limits.etags.get(url)
            headers = {"If-None-Match": cached[0]} if cached else {}
            resp = self._send("GET", url, headers=headers)
            if resp.status_code == 304 and cached is not None:
                items = jsonlib.loads(cached[1])
            elif resp.status_code < 300:
                items = resp.json()
                if not isinstance(items, list):
                    raise PublisherError("GitHub gave no list of pull requests")
                etag = resp.headers.get("etag")
                if etag:
                    self.limits.etags[url] = (etag, resp.content)
            elif resp.status_code in (401, 403):
                raise PublisherAuthError(
                    f"{PUBLISHER_AUTH_DETAIL} GitHub answered {resp.status_code} for GET {root}"
                )
            else:
                raise PublisherError(f"GitHub answered {resp.status_code} for GET {root}")
            try:
                for item in items:
                    head, base = item["head"], item["base"]
                    head_repo = (head.get("repo") or {}).get("full_name")
                    if head_repo != (base.get("repo") or {}).get("full_name"):
                        continue
                    pulls.append(
                        OpenPull(
                            number=int(item["number"]),
                            url=str(item["html_url"]),
                            head=str(head["ref"]),
                            head_sha=str(head.get("sha") or ""),
                            base=str(base["ref"]),
                            draft=bool(item.get("draft")),
                            updated_at=item.get("updated_at"),
                            title=outside_text(str(item.get("title") or "")),
                            author=outside_text(_login(item.get("user")), LOGIN_MAX),
                            labels=[
                                outside_text(str(lb["name"]), LABEL_MAX)
                                for lb in (item.get("labels") or [])[:MAX_LABELS]
                            ],
                        )
                    )
            except (KeyError, TypeError, ValueError, AttributeError) as e:
                raise PublisherError(
                    f"unexpected list of pull requests from GitHub: {type(e).__name__}"
                ) from e
            if len(items) < PAGE_SIZE:
                return OpenPulls(pulls=pulls, mergeable_known=False)
        raise PublisherError(f"more than {MAX_PAGES * PAGE_SIZE} open pull requests")


def _emails(nodes: list[object]) -> tuple[str, ...] | None:
    """The author and committer e-mail of every commit node; None if any is missing or empty."""
    found: list[str] = []
    for node in nodes:
        commit = node.get("commit") if isinstance(node, dict) else None
        if not isinstance(commit, dict):
            return None
        for role in ("author", "committer"):
            actor = commit.get(role)
            email = actor.get("email") if isinstance(actor, dict) else None
            if not isinstance(email, str) or not email.strip():
                return None
            found.append(email.strip())
    return tuple(found)


def read_pull_commits(
    client: httpx.Client,
    api_url: str,
    secret: SecretValue,
    owner: str,
    name: str,
    number: int,
    limits: Limits,
    now: float,
) -> PullCommits:
    """The commit e-mails of pull request ``number`` of ``owner/name``: one GraphQL query of 1
    point (see the module docstring). Raises :class:`PublisherUnavailable` when the limit says "not
    now" and :class:`PublisherError` when the answer does not fit."""
    reader = _Reader(client, api_url.rstrip("/"), secret, owner, name, limits, now)
    return reader.pull_commits(number)


def _login(actor: object) -> str:
    """The ``login`` of a GraphQL ``author`` or REST ``user`` (a deleted account has none)."""
    return str(actor.get("login") or "") if isinstance(actor, dict) else ""


def read_open_pulls(
    client: httpx.Client,
    api_url: str,
    secret: SecretValue,
    owner: str,
    name: str,
    limits: Limits,
    now: float,
) -> OpenPulls:
    """The open pull requests of ``owner/name``: GraphQL, else the REST fallback (see the module
    docstring). Raises :class:`PublisherUnavailable` when the limit says "not now", and
    :class:`PublisherError` for a failed or incomplete read; never returns a partial list."""
    use_graphql = limits.graphql_refused_until <= now
    repo = f"{owner}/{name}".lower()
    limits.gate(now, ("graphql", "core") if use_graphql else ("core",), repo)
    reader = _Reader(client, api_url.rstrip("/"), secret, owner, name, limits, now)
    snapshot: OpenPulls | None = None
    if use_graphql:
        try:
            snapshot = reader.graphql()
        except _Refused as exc:
            _log.info("github: GraphQL not usable for %s/%s, using REST: %s", owner, name, exc)
            limits.graphql_refused_until = now + REFUSED_RETRY_S
    if snapshot is None:
        snapshot = reader.rest()
    limits.last_snapshots[repo] = now
    return snapshot
