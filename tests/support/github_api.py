"""A small stateful emulator of the GitHub REST API, for tests. No network, no real token.

:class:`GithubEmulator` answers on a ``respx`` router from in-memory state. Tests seed it with the
``add_*``, ``grant``, ``label``, ``merge_pr`` and ``close_pr`` helpers, then run the code under test
against it. Only the JSON fields torca reads are returned; shapes follow the public REST docs.
Each endpoint and its documentation:

- ``GET /user``
  https://docs.github.com/en/rest/users/users#get-the-authenticated-user
- ``GET /repos/{o}/{r}``
  https://docs.github.com/en/rest/repos/repos#get-a-repository
- ``GET /repos/{o}/{r}/issues``
  https://docs.github.com/en/rest/issues/issues#list-repository-issues
- ``GET /repos/{o}/{r}/issues/{n}``
  https://docs.github.com/en/rest/issues/issues#get-an-issue
- ``PATCH /repos/{o}/{r}/issues/{n}``
  https://docs.github.com/en/rest/issues/issues#update-an-issue
- ``POST /repos/{o}/{r}/issues/{n}/labels``
  https://docs.github.com/en/rest/issues/labels#add-labels-to-an-issue
- ``DELETE /repos/{o}/{r}/issues/{n}/labels/{name}``
  https://docs.github.com/en/rest/issues/labels#remove-a-label-from-an-issue
- ``GET /repos/{o}/{r}/issues/{n}/comments``
  https://docs.github.com/en/rest/issues/comments#list-issue-comments
- ``POST /repos/{o}/{r}/issues/{n}/comments``
  https://docs.github.com/en/rest/issues/comments#create-an-issue-comment
- ``DELETE /repos/{o}/{r}/issues/comments/{id}``
  https://docs.github.com/en/rest/issues/comments#delete-an-issue-comment
- ``GET /repos/{o}/{r}/issues/{n}/events``
  https://docs.github.com/en/rest/issues/events#list-issue-events
- ``GET /repos/{o}/{r}/collaborators/{u}/permission``
  https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user
- ``GET /repos/{o}/{r}/pulls``
  https://docs.github.com/en/rest/pulls/pulls#list-pull-requests
- ``POST /repos/{o}/{r}/pulls``
  https://docs.github.com/en/rest/pulls/pulls#create-a-pull-request
- ``GET /repos/{o}/{r}/pulls/{n}``
  https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request
- ``PUT /repos/{o}/{r}/pulls/{n}/merge``
  https://docs.github.com/en/rest/pulls/pulls#merge-a-pull-request
- ``GET /repos/{o}/{r}/commits/{ref}/check-runs``
  https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
- ``GET /repos/{o}/{r}/commits/{ref}/status``
  https://docs.github.com/en/rest/commits/statuses#get-the-combined-status-for-a-specific-reference
- ``GET /repos/{o}/{r}/branches/{branch}/protection/required_status_checks`` (admin only)
  https://docs.github.com/en/rest/branches/branch-protection#get-status-checks-protection

GitHub App endpoints (seed with ``add_app``, ``install_app`` and ``add_manifest_code``):

- ``GET /app`` (app JWT)
  https://docs.github.com/en/rest/apps/apps#get-the-authenticated-app
- ``GET /users/{o}/installation`` (app JWT)
  https://docs.github.com/en/rest/apps/apps#get-a-user-installation-for-the-authenticated-app
- ``POST /app/installations/{id}/access_tokens`` (app JWT)
  https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app
- ``POST /app-manifests/{code}/conversions`` (no authentication)
  https://docs.github.com/en/rest/apps/apps#create-a-github-app-from-a-manifest

An installation token acts as the user ``<slug>[bot]`` with ``write`` on the repositories it was
minted for and sees no other repository; a ``permissions`` body is echoed back as the token's
permissions (not enforced). JWTs are checked for their RS256 signature, ``iss`` and
a lifetime of at most ten minutes, not against the clock; token expiry is not enforced.

Pagination: https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api
Rate limits: https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api

Where it is simpler than GitHub: there is no git behind it (branches are not checked, commit ids are
made up), query parameters other than the ones above are ignored, and permissions are only checked
for hidden private repositories, label and issue changes, comment deletion and the collaborator
permission lookup. Timestamps come from a counter, so runs are repeatable.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatchcase
from typing import Any
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit

import httpx
import pytest
import respx
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

__all__ = ["GithubEmulator", "RecordedRequest", "github_api"]

DEFAULT_BASE_URL = "https://api.github.com"
# Ordered from least to most access.
ROLES = ("none", "read", "triage", "write", "maintain", "admin")
MERGE_METHODS = ("merge", "squash", "rebase")


@dataclass(frozen=True)
class RecordedRequest:
    """One request the emulator received. ``path`` is relative to the base URL."""

    method: str
    path: str
    query: dict[str, str]
    body: Any


@dataclass
class _Pull:
    head: str
    base: str
    draft: bool = False
    merged_at: str | None = None
    merge_method: str | None = None
    merge_commit_sha: str | None = None
    conflict: bool = False
    merge_title: str | None = None
    merge_message: str | None = None
    review_decision: str | None = None
    changes_workflow: bool = False


@dataclass
class _Issue:
    """An issue or a pull request: on GitHub they share numbers, labels, comments and events."""

    number: int
    title: str
    body: str | None
    user: str
    created_at: str
    updated_at: str
    state: str = "open"
    state_reason: str | None = None
    closed_at: str | None = None
    labels: list[str] = field(default_factory=list)
    comments: list[dict[str, Any]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    pull: _Pull | None = None


@dataclass
class _Repo:
    owner: str
    name: str
    private: bool
    default_role: str
    grants: dict[str, str] = field(default_factory=dict)
    issues: dict[int, _Issue] = field(default_factory=dict)
    check_runs: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)  # sha, name
    statuses: dict[str, dict[str, str]] = field(default_factory=dict)  # sha, context -> state
    required_checks: dict[str, list[str]] = field(default_factory=dict)  # protected branch
    heads: dict[str, str] = field(default_factory=dict)  # branch -> commit, once pushed
    deleted: set[str] = field(default_factory=set)
    protected: set[str] = field(default_factory=set)  # may not be deleted


@dataclass
class _App:
    app_id: int
    slug: str
    public_key: rsa.RSAPublicKey
    installations: dict[str, int] = field(default_factory=dict)  # owner (casefolded) -> id
    selected: dict[int, set[str] | None] = field(default_factory=dict)  # id -> repos or all


@dataclass
class _Fault:
    path_glob: str
    status: int
    times: int


class _ApiError(Exception):
    def __init__(self, status: int, message: str, errors: list[dict[str, str]] | None = None):
        super().__init__(message)
        self.status = status
        self.payload: dict[str, Any] = {"message": message}
        if errors:
            self.payload["errors"] = errors


def _not_found() -> _ApiError:
    return _ApiError(404, "Not Found")


def _forbidden() -> _ApiError:
    return _ApiError(403, "Resource not accessible by personal access token")


def _invalid(message: str) -> _ApiError:
    return _ApiError(422, "Validation Failed", [{"code": "custom", "message": message}])


def _user_json(login: str) -> dict[str, Any]:
    return {"login": login, "type": "User"}


def _rank(role: str) -> int:
    return ROLES.index(role)


class GithubEmulator:
    """In-memory GitHub, mounted on ``router`` for every URL under ``base_url``."""

    def __init__(self, router: respx.Router, base_url: str = DEFAULT_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")
        parts = urlsplit(self.base_url)
        self._prefix = parts.path
        host = "github.com" if parts.netloc == "api.github.com" else parts.netloc
        self._web_url = f"{parts.scheme}://{host}"
        self.requests: list[RecordedRequest] = []
        self._tokens: dict[str, str] = {}
        self._logins: dict[str, str] = {}
        self._repos: dict[str, _Repo] = {}
        self._faults: list[_Fault] = []
        self._apps: dict[int, _App] = {}
        self._manifest_codes: dict[str, dict[str, Any]] = {}
        self._token_scope: dict[str, set[str]] = {}
        #: Installation tokens minted so far, in order.
        self.minted: list[str] = []
        self._ticks = 0
        self._last_id = 0
        #: Answer ``POST /graphql`` (the open pull request snapshot); off: 404, as before.
        self.graphql = False
        #: Pull requests per GraphQL page (GitHub: at most 100).
        self.graphql_page_size = 100
        router.route(url__regex=rf"^{re.escape(self.base_url)}(?=[/?]|$)").mock(
            side_effect=self._handle
        )

    # -------------------------------------------------------------------------------------- seeds

    def add_repo(self, slug: str, private: bool = False, permissions: str | None = None) -> None:
        """Add ``owner/name``.

        ``permissions`` is the role of users without a :meth:`grant`; by default ``read`` for a
        public repository and ``none`` for a private one.
        """
        owner, name = slug.split("/")
        role = permissions or ("none" if private else "read")
        _rank(role)
        self._repos[slug.casefold()] = _Repo(owner, name, private, role)
        self._know(owner)

    def add_user(self, login: str, token: str) -> None:
        """Add a user who authenticates with ``token``."""
        self._tokens[token] = self._know(login)

    def grant(self, slug: str, login: str, permission: str) -> None:
        """Set a user's role: ``admin|maintain|write|triage|read|none``."""
        _rank(permission)
        self._seeded_repo(slug).grants[self._know(login).casefold()] = permission

    def add_issue(
        self,
        slug: str,
        title: str,
        body: str | None = "",
        labels: Sequence[str] = (),
        user: str = "octo-maintainer",
    ) -> int:
        """Open an issue as ``user`` and return its number. Each label records ``labeled``."""
        repo = self._seeded_repo(slug)
        issue = self._new_issue(repo, title, body, self._know(user))
        for name in labels:
            self._add_label(issue, name, issue.user)
        return issue.number

    def label(self, slug: str, number: int, label: str, actor: str) -> None:
        """Add ``label`` as ``actor``, recording a ``labeled`` event (none if already there)."""
        self._add_label(self._seeded_issue(slug, number), label, self._know(actor))

    def merge_pr(self, slug: str, number: int, method: str = "merge") -> None:
        """Merge an open pull request with ``merge``, ``squash`` or ``rebase``."""
        if method not in MERGE_METHODS:
            raise ValueError(f"unknown merge method {method!r}")
        issue, pull = self._open_pull(slug, number)
        actor = self._seeded_repo(slug).owner
        pull.merge_method = method
        pull.merge_commit_sha = f"{self._next_id():040x}"
        pull.merged_at = self._now()
        self._event(issue, "merged", actor)
        self._set_state(issue, "closed", actor, at=pull.merged_at)

    def close_pr(self, slug: str, number: int) -> None:
        """Close an open pull request without merging it."""
        issue, _ = self._open_pull(slug, number)
        self._set_state(issue, "closed", self._seeded_repo(slug).owner)

    def conflict_pr(self, slug: str, number: int) -> None:
        """Make an open pull request conflict with its base."""
        _, pull = self._open_pull(slug, number)
        pull.conflict = True

    def head_sha(self, slug: str, ref: str) -> str:
        """The made-up commit id of ``ref`` (a branch, or already a commit id)."""
        if re.fullmatch(r"[0-9a-f]{40}", ref):
            return ref
        pushed = (
            self._repos[slug.casefold()].heads.get(ref) if slug.casefold() in self._repos else None
        )
        if pushed:
            return pushed
        return hashlib.sha1(f"{slug.casefold()}:{ref}".encode(), usedforsecurity=False).hexdigest()

    def set_check_run(
        self, slug: str, ref: str, name: str, conclusion: str | None = None, status: str = ""
    ) -> None:
        """Add or replace a check run of ``ref``; without ``conclusion`` it is still running."""
        runs = self._seeded_repo(slug).check_runs.setdefault(self.head_sha(slug, ref), {})
        status = status or ("completed" if conclusion else "in_progress")
        runs[name] = {"name": name, "status": status, "conclusion": conclusion}

    def set_status(self, slug: str, ref: str, context: str, state: str) -> None:
        """Add or replace a commit status: ``error|failure|pending|success``."""
        statuses = self._seeded_repo(slug).statuses
        statuses.setdefault(self.head_sha(slug, ref), {})[context] = state

    def protect_branch(self, slug: str, branch: str, required: Sequence[str]) -> None:
        """Protect ``branch``, requiring the checks ``required``; it may not be deleted."""
        repo = self._seeded_repo(slug)
        repo.required_checks[branch] = list(required)
        repo.protected.add(branch)

    def push(self, slug: str, ref: str) -> str:
        """Move branch ``ref`` to a new made-up commit; return it."""
        repo = self._seeded_repo(slug)
        sha = hashlib.sha1(
            f"{self.head_sha(slug, ref)}:{self._next_id()}".encode(), usedforsecurity=False
        ).hexdigest()
        repo.heads[ref] = sha
        repo.deleted.discard(ref)
        return sha

    def review(self, slug: str, number: int, decision: str | None) -> None:
        """Set GraphQL's ``reviewDecision`` of a pull request (``APPROVED``, ...)."""
        _, pull = self._open_pull(slug, number)
        pull.review_decision = decision

    def pull(self, slug: str, number: int) -> _Pull:
        """The pull request ``number`` as held (for asserts)."""
        found = self._seeded_issue(slug, number).pull
        assert found is not None
        return found

    def add_app(self, app_id: int, private_key_pem: str, slug: str = "torca-test") -> None:
        """Add a GitHub App whose JWTs are signed with ``private_key_pem``."""
        key = serialization.load_pem_private_key(private_key_pem.encode(), password=None)
        assert isinstance(key, rsa.RSAPrivateKey)
        self._apps[app_id] = _App(app_id, slug, key.public_key())

    def install_app(self, app_id: int, owner: str, repos: Sequence[str] | None = None) -> int:
        """Install the app on ``owner`` for ``repos`` (names without owner), or all; the id."""
        app = self._apps[app_id]
        installation = app.installations.get(owner.casefold()) or self._next_id()
        app.installations[owner.casefold()] = installation
        app.selected[installation] = None if repos is None else {r.casefold() for r in repos}
        self._know(owner)
        return installation

    def uninstall_app(self, app_id: int, owner: str) -> None:
        app = self._apps[app_id]
        installation = app.installations.pop(owner.casefold())
        app.selected.pop(installation, None)

    def add_manifest_code(self, code: str, app_id: int, pem: str, slug: str = "torca-test") -> None:
        """A code of the manifest flow that converts to this app (and adds it)."""
        self.add_app(app_id, pem, slug)
        self._manifest_codes[code] = {
            "id": app_id,
            "slug": slug,
            "html_url": f"{self._web_url}/apps/{slug}",
            "pem": pem,
            "client_secret": "client-secret-" + code,
            "webhook_secret": None,
        }

    def fail_next(self, path_glob: str, status: int, times: int = 1) -> None:
        """Answer the next ``times`` requests whose path matches ``path_glob`` with ``status``.

        ``*`` also matches ``/``. A failed request changes nothing. A 429 says that the rate limit
        is used up.
        """
        self._faults.append(_Fault(path_glob, status, times))

    def advance(self, seconds: int) -> None:
        """Move the emulator's clock forward (each write already moves it by one second)."""
        self._ticks += seconds

    # -------------------------------------------------------------------------------------- state

    def _now(self) -> str:
        self._ticks += 1
        moment = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=self._ticks)
        return moment.strftime("%Y-%m-%dT%H:%M:%SZ")

    def _next_id(self) -> int:
        self._last_id += 1
        return self._last_id

    def _know(self, login: str) -> str:
        return self._logins.setdefault(login.casefold(), login)

    def _seeded_repo(self, slug: str) -> _Repo:
        return self._repos[slug.casefold()]

    def _seeded_issue(self, slug: str, number: int) -> _Issue:
        return self._seeded_repo(slug).issues[number]

    def _open_pull(self, slug: str, number: int) -> tuple[_Issue, _Pull]:
        issue = self._seeded_issue(slug, number)
        if issue.pull is None or issue.state != "open":
            raise ValueError(f"{slug}#{number} is not an open pull request")
        return issue, issue.pull

    def _new_issue(self, repo: _Repo, title: str, body: str | None, user: str) -> _Issue:
        now = self._now()
        number = len(repo.issues) + 1
        issue = _Issue(number, title, body, user, created_at=now, updated_at=now)
        repo.issues[number] = issue
        return issue

    def _event(self, issue: _Issue, event: str, actor: str, **extra: Any) -> None:
        issue.updated_at = self._now()
        issue.events.append(
            {
                "id": self._next_id(),
                "event": event,
                "actor": _user_json(actor),
                "created_at": issue.updated_at,
                **extra,
            }
        )

    def _add_label(self, issue: _Issue, name: str, actor: str) -> None:
        if name.casefold() in (have.casefold() for have in issue.labels):
            return
        issue.labels.append(name)
        self._event(issue, "labeled", actor, label={"name": name})

    def _remove_label(self, issue: _Issue, name: str, actor: str) -> None:
        issue.labels.remove(name)
        self._event(issue, "unlabeled", actor, label={"name": name})

    def _set_state(self, issue: _Issue, state: str, actor: str, at: str | None = None) -> None:
        if issue.state == state:
            return
        issue.state = state
        self._event(issue, "closed" if state == "closed" else "reopened", actor)
        issue.closed_at = (at or issue.updated_at) if state == "closed" else None

    def _role(self, repo: _Repo, login: str) -> str:
        if login.casefold() == repo.owner.casefold():
            return "admin"
        return repo.grants.get(login.casefold(), repo.default_role)

    def _require(self, repo: _Repo, login: str, role: str) -> None:
        if _rank(self._role(repo, login)) < _rank(role):
            raise _forbidden()

    # --------------------------------------------------------------------------------------- HTTP

    def _handle(self, request: httpx.Request) -> httpx.Response:
        raw_path, _, raw_query = request.url.raw_path.decode("ascii").partition("?")
        raw_path = raw_path.removeprefix(self._prefix) or "/"
        path = unquote(raw_path)
        query = dict(parse_qsl(raw_query, keep_blank_values=True))
        body: Any = None
        bad_json = False
        if request.content:
            try:
                body = json.loads(request.content)
            except ValueError:
                bad_json = True
                body = request.content
        self.requests.append(RecordedRequest(request.method, path, query, body))
        fault = self._take_fault(path)
        if fault is not None:
            return fault
        try:
            # Split before decoding, so that an encoded "/" stays inside its label name.
            segments = [unquote(s) for s in raw_path.strip("/").split("/")]
            if request.method == "POST" and segments[:1] == ["app-manifests"]:
                return self._convert(segments)
            scheme, _, token = request.headers.get("authorization", "").partition(" ")
            if scheme == "Bearer" and token.count(".") == 2:
                return self._app_route(request.method, segments, self._app_of(token), body)
            login = self._tokens.get(token) if scheme == "Bearer" else None
            if login is None:
                raise _ApiError(401, "Bad credentials")
            if bad_json:
                raise _ApiError(400, "Problems parsing JSON")
            scope = self._token_scope.get(token)
            slug = "/".join(segments[1:3]).casefold()
            if scope is not None and segments[:1] == ["repos"] and slug not in scope:
                raise _not_found()
            return self._route(request.method, segments, query, body, login)
        except _ApiError as e:
            return httpx.Response(e.status, json=e.payload)

    # ------------------------------------------------------------------------------- GitHub App

    def _app_of(self, jwt: str) -> _App:
        def unb64(part: str) -> bytes:
            return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))

        bad = _ApiError(401, "A JSON web token could not be decoded")
        try:
            head, claims_part, signature = jwt.split(".")
            header = json.loads(unb64(head))
            claims = json.loads(unb64(claims_part))
            app = self._apps[int(claims["iss"])]
        except (ValueError, KeyError, TypeError):
            raise bad from None
        if header.get("alg") != "RS256":
            raise bad
        try:
            app.public_key.verify(
                unb64(signature),
                f"{head}.{claims_part}".encode(),
                padding.PKCS1v15(),
                hashes.SHA256(),
            )
        except InvalidSignature:
            raise bad from None
        if not isinstance(claims.get("iat"), int) or not isinstance(claims.get("exp"), int):
            raise bad
        if not 0 < claims["exp"] - claims["iat"] <= 660:
            raise _ApiError(401, "'Expiration time' claim ('exp') is too far in the future")
        return app

    def _app_route(self, method: str, seg: list[str], app: _App, body: Any) -> httpx.Response:
        match method, seg:
            case "GET", ["app"]:
                url = f"{self._web_url}/apps/{app.slug}"
                return httpx.Response(
                    200, json={"id": app.app_id, "slug": app.slug, "html_url": url}
                )
            case "GET", ["users", owner, "installation"]:
                installation = app.installations.get(owner.casefold())
                if installation is None:
                    raise _not_found()
                return httpx.Response(200, json={"id": installation, "app_id": app.app_id})
            case "POST", ["app", "installations", number, "access_tokens"]:
                return self._mint(app, number, body if isinstance(body, dict) else {})
        raise _not_found()

    def _mint(self, app: _App, number: str, body: dict[str, Any]) -> httpx.Response:
        installation = int(number) if number.isdecimal() else -1
        owner = next((o for o, i in app.installations.items() if i == installation), None)
        if owner is None:
            raise _not_found()
        wanted = [str(r).casefold() for r in body.get("repositories") or []]
        selected = app.selected[installation]
        names = {
            r.name.casefold()
            for r in self._repos.values()
            if r.owner.casefold() == owner and (selected is None or r.name.casefold() in selected)
        }
        if any(name not in names for name in wanted):
            raise _invalid(
                "There is at least one repository that does not exist or is not accessible to"
                " the parent installation."
            )
        scope = {f"{owner}/{name}" for name in (wanted or names)}
        token = f"ghs_{app.app_id}x{len(self.minted) + 1:04d}" + "A" * 24
        bot = self._know(f"{app.slug}[bot]")
        for slug in scope:
            self._repos[slug].grants[bot.casefold()] = "write"
        self._tokens[token] = bot
        self._token_scope[token] = scope
        self.minted.append(token)
        expires = (datetime.now(UTC) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        permissions = {"contents": "write", "pull_requests": "write", "issues": "write"}
        permissions["metadata"] = "read"
        requested = body.get("permissions")
        if isinstance(requested, dict):  # a reduced set: GitHub grants exactly what was asked
            permissions = {str(k): str(v) for k, v in requested.items()}
        return httpx.Response(
            201, json={"token": token, "expires_at": expires, "permissions": permissions}
        )

    def _convert(self, seg: list[str]) -> httpx.Response:
        if len(seg) != 3 or seg[2] != "conversions" or seg[1] not in self._manifest_codes:
            raise _not_found()
        return httpx.Response(201, json=self._manifest_codes.pop(seg[1]))

    def _take_fault(self, path: str) -> httpx.Response | None:
        for fault in self._faults:
            if fault.times > 0 and fnmatchcase(path, fault.path_glob):
                fault.times -= 1
                if fault.status == 429:
                    return httpx.Response(
                        429,
                        headers={"x-ratelimit-remaining": "0", "retry-after": "1"},
                        json={"message": "API rate limit exceeded"},
                    )
                return httpx.Response(fault.status, json={"message": "Server Error"})
        return None

    def _route(
        self, method: str, seg: list[str], query: dict[str, str], body: Any, login: str
    ) -> httpx.Response:
        if method == "GET" and seg == ["user"]:
            return httpx.Response(200, json=_user_json(login))
        if method == "POST" and seg == ["graphql"] and self.graphql:
            return self._graphql(body, login)
        if len(seg) < 3 or seg[0] != "repos":
            raise _not_found()
        repo = self._repos.get(f"{seg[1]}/{seg[2]}".casefold())
        if repo is None or (repo.private and self._role(repo, login) == "none"):
            raise _not_found()
        match method, seg[3:]:
            case "GET", []:
                return httpx.Response(200, json=self._repo_json(repo, login))
            case "GET", ["issues"]:
                return self._list_issues(repo, query)
            case "DELETE", ["issues", "comments", comment_id]:
                return self._delete_comment(repo, comment_id, login)
            case _, ["issues", number, *rest]:
                return self._issue(method, repo, self._find(repo, number), rest, query, body, login)
            case "GET", ["collaborators", user, "permission"]:
                return self._permission(repo, user, login)
            case "GET", ["pulls"]:
                return self._list_pulls(repo, query)
            case "POST", ["pulls"]:
                return self._create_pull(repo, body, login)
            case "GET", ["pulls", number]:
                issue = self._find(repo, number)
                if issue.pull is None:
                    raise _not_found()
                merged = issue.pull.merged_at is not None
                extra: dict[str, Any] = {"merged": merged}
                if issue.pull.conflict:
                    extra |= {"mergeable": False, "mergeable_state": "dirty"}
                return httpx.Response(200, json=self._pull_json(repo, issue) | extra)
            case "PUT", ["pulls", number, "merge"]:
                return self._merge(repo, self._find(repo, number), body, login)
            case "PATCH", ["pulls", number]:
                return self._update_pull(repo, self._find(repo, number), body, login)
            case "GET", ["git", "ref", "heads", *ref] if ref:
                branch = "/".join(ref)
                if branch in repo.deleted:
                    raise _not_found()
                sha = self.head_sha(f"{repo.owner}/{repo.name}", branch)
                return httpx.Response(
                    200, json={"ref": f"refs/heads/{branch}", "object": {"sha": sha}}
                )
            case "DELETE", ["git", "refs", "heads", *ref] if ref:
                return self._delete_branch(repo, "/".join(ref), login)
            case "GET", ["commits", *ref, "check-runs"] if ref:
                sha = self.head_sha(f"{repo.owner}/{repo.name}", "/".join(ref))
                runs = list(repo.check_runs.get(sha, {}).values())
                return self._counted(runs, "check_runs", query, {})
            case "GET", ["commits", *ref, "status"] if ref:
                return self._combined_status(repo, "/".join(ref), query)
            case "GET", ["branches", branch, "protection", "required_status_checks"]:
                return self._required_status_checks(repo, branch, login)
        raise _not_found()

    def _find(self, repo: _Repo, number: str) -> _Issue:
        issue = repo.issues.get(int(number)) if number.isdecimal() else None
        if issue is None:
            raise _not_found()
        return issue

    def _page(
        self,
        repo: _Repo,
        tail: str,
        items: list[Any],
        query: dict[str, str],
        render: Callable[[Any], dict[str, Any]],
    ) -> httpx.Response:
        def positive(key: str, default: int) -> int:
            value = query.get(key, "")
            return int(value) if value.isdecimal() and int(value) > 0 else default

        per_page = min(positive("per_page", 30), 100)
        page = positive("page", 1)
        last = max(1, -(-len(items) // per_page))
        pages = {}
        if page < last:
            pages = {"next": page + 1, "last": last}
        if page > 1:
            pages |= {"first": 1, "prev": page - 1}
        url = f"{self.base_url}/repos/{repo.owner}/{repo.name}/{tail}"
        links = [f'<{url}?{urlencode(query | {"page": n})}>; rel="{r}"' for r, n in pages.items()]
        chunk = items[(page - 1) * per_page : page * per_page]
        headers = {"link": ", ".join(links)} if links else {}
        return httpx.Response(200, headers=headers, json=[render(i) for i in chunk])

    # -------------------------------------------------------------------------------------- JSON

    def _repo_json(self, repo: _Repo, login: str) -> dict[str, Any]:
        rank = _rank(self._role(repo, login))
        needed = {
            "admin": "admin",
            "maintain": "maintain",
            "push": "write",
            "triage": "triage",
            "pull": "read",
        }
        return {
            "name": repo.name,
            "full_name": f"{repo.owner}/{repo.name}",
            "owner": _user_json(repo.owner),
            "private": repo.private,
            "default_branch": "main",
            "permissions": {key: rank >= _rank(role) for key, role in needed.items()},
        }

    def _issue_json(self, repo: _Repo, issue: _Issue) -> dict[str, Any]:
        kind = "issues" if issue.pull is None else "pull"
        data = {
            "number": issue.number,
            "title": issue.title,
            "body": issue.body,
            "state": issue.state,
            "state_reason": issue.state_reason,
            "user": _user_json(issue.user),
            "labels": [{"name": name} for name in issue.labels],
            "comments": len(issue.comments),
            "html_url": f"{self._web_url}/{repo.owner}/{repo.name}/{kind}/{issue.number}",
            "created_at": issue.created_at,
            "updated_at": issue.updated_at,
            "closed_at": issue.closed_at,
        }
        if issue.pull is not None:
            data["pull_request"] = {"merged_at": issue.pull.merged_at}
        return data

    def _pull_json(self, repo: _Repo, issue: _Issue) -> dict[str, Any]:
        pull = issue.pull
        assert pull is not None
        data = self._issue_json(repo, issue)
        del data["pull_request"], data["state_reason"], data["comments"]
        return data | {
            "draft": pull.draft,
            "head": {
                "ref": pull.head,
                "label": f"{repo.owner}:{pull.head}",
                "sha": self.head_sha(f"{repo.owner}/{repo.name}", pull.head),
            },
            "base": {
                "ref": pull.base,
                "label": f"{repo.owner}:{pull.base}",
                "sha": self.head_sha(f"{repo.owner}/{repo.name}", pull.base),
            },
            "merged_at": pull.merged_at,
            "merge_commit_sha": pull.merge_commit_sha,
        }

    # ------------------------------------------------------------------------------------ issues

    def _list_issues(self, repo: _Repo, query: dict[str, str]) -> httpx.Response:
        state = query.get("state", "open")
        wanted = {n.casefold() for n in query.get("labels", "").split(",") if n}
        found = [
            issue
            for issue in reversed(repo.issues.values())  # newest first, as GitHub
            if state in ("all", issue.state) and wanted <= {n.casefold() for n in issue.labels}
        ]
        return self._page(repo, "issues", found, query, lambda i: self._issue_json(repo, i))

    def _issue(
        self,
        method: str,
        repo: _Repo,
        issue: _Issue,
        rest: list[str],
        query: dict[str, str],
        body: Any,
        login: str,
    ) -> httpx.Response:
        tail = f"issues/{issue.number}"
        match method, rest:
            case "GET", []:
                return httpx.Response(200, json=self._issue_json(repo, issue))
            case "PATCH", []:
                self._update_issue(repo, issue, body, login)
                return httpx.Response(200, json=self._issue_json(repo, issue))
            case "POST", ["labels"]:
                self._require(repo, login, "triage")
                names = body.get("labels") if isinstance(body, dict) else body
                if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
                    raise _invalid("labels must be a list of names")
                for name in names:
                    self._add_label(issue, name, login)
                return httpx.Response(200, json=[{"name": n} for n in issue.labels])
            case "DELETE", ["labels", name]:
                self._require(repo, login, "triage")
                have = next((n for n in issue.labels if n.casefold() == name.casefold()), None)
                if have is None:
                    raise _ApiError(404, "Label does not exist")
                self._remove_label(issue, have, login)
                return httpx.Response(200, json=[{"name": n} for n in issue.labels])
            case "GET", ["comments"]:
                return self._page(repo, f"{tail}/comments", issue.comments, query, dict)
            case "POST", ["comments"]:
                text = body.get("body") if isinstance(body, dict) else None
                if not isinstance(text, str) or not text:
                    raise _invalid("body is required")
                now = self._now()
                comment_id = self._next_id()
                comment = {
                    "id": comment_id,
                    "body": text,
                    "user": _user_json(login),
                    "html_url": f"{self._issue_json(repo, issue)['html_url']}"
                    f"#issuecomment-{comment_id}",
                    "created_at": now,
                    "updated_at": now,
                }
                issue.comments.append(comment)
                issue.updated_at = now
                return httpx.Response(201, json=comment)
            case "GET", ["events"]:
                return self._page(repo, f"{tail}/events", issue.events, query, dict)
        raise _not_found()

    def _update_issue(self, repo: _Repo, issue: _Issue, body: Any, login: str) -> None:
        if login != issue.user:
            self._require(repo, login, "triage")
        if not isinstance(body, dict):
            raise _invalid("a JSON object is required")
        state = body.get("state", issue.state)
        if state not in ("open", "closed"):
            raise _invalid("state must be open or closed")
        if state == "open" and issue.pull is not None and issue.pull.merged_at:
            raise _invalid("a merged pull request cannot be reopened")
        if "labels" in body:
            self._require(repo, login, "triage")
            names = body["labels"]
            keep = {n.casefold() for n in names}
            for old in [n for n in issue.labels if n.casefold() not in keep]:
                self._remove_label(issue, old, login)
            for name in names:
                self._add_label(issue, name, login)
        issue.title = body.get("title", issue.title)
        issue.body = body.get("body", issue.body)
        if state != issue.state:
            default = "completed" if state == "closed" else "reopened"
            issue.state_reason = body.get("state_reason", default)
            self._set_state(issue, state, login)
        issue.updated_at = self._now()

    def _delete_comment(self, repo: _Repo, comment_id: str, login: str) -> httpx.Response:
        for issue in repo.issues.values():
            for comment in issue.comments:
                if str(comment["id"]) == comment_id:
                    if comment["user"]["login"] != login:
                        self._require(repo, login, "write")
                    issue.comments.remove(comment)
                    return httpx.Response(204)
        raise _not_found()

    def _permission(self, repo: _Repo, user: str, login: str) -> httpx.Response:
        self._require(repo, login, "write")
        known = self._logins.get(user.casefold())
        if known is None:
            raise _not_found()
        role = self._role(repo, known)
        # The legacy ``permission`` field folds maintain into write and triage into read.
        legacy = {"maintain": "write", "triage": "read"}.get(role, role)
        return httpx.Response(
            200, json={"permission": legacy, "role_name": role, "user": _user_json(known)}
        )

    # ------------------------------------------------------------------------------------ checks

    def _counted(
        self, items: list[Any], key: str, query: dict[str, str], extra: dict[str, Any]
    ) -> httpx.Response:
        per_page = min(int(query.get("per_page", 30)), 100)
        start = (int(query.get("page", 1)) - 1) * per_page
        data = {"total_count": len(items), key: items[start : start + per_page]}
        return httpx.Response(200, json=extra | data)

    def _combined_status(self, repo: _Repo, ref: str, query: dict[str, str]) -> httpx.Response:
        sha = self.head_sha(f"{repo.owner}/{repo.name}", ref)
        items = [{"context": c, "state": s} for c, s in repo.statuses.get(sha, {}).items()]
        states = {item["state"] for item in items}
        if states & {"error", "failure"}:
            state = "failure"
        else:
            state = "pending" if "pending" in states or not states else "success"
        return self._counted(items, "statuses", query, {"sha": sha, "state": state})

    def _required_status_checks(self, repo: _Repo, branch: str, login: str) -> httpx.Response:
        self._require(repo, login, "admin")
        required = repo.required_checks.get(branch)
        if required is None:
            raise _ApiError(404, "Branch not protected")
        checks = [{"context": name, "app_id": None} for name in required]
        return httpx.Response(200, json={"contexts": required, "checks": checks})

    # ------------------------------------------------------------------------------------- pulls

    def _list_pulls(self, repo: _Repo, query: dict[str, str]) -> httpx.Response:
        state = query.get("state", "open")
        owner, colon, branch = query.get("head", "").partition(":")
        found = []
        for issue in reversed(repo.issues.values()):
            pull = issue.pull
            if pull is None or state not in ("all", issue.state):
                continue
            # As GitHub, a ``head`` that is not ``owner:branch`` does not filter.
            if colon and (owner.casefold(), branch) != (repo.owner.casefold(), pull.head):
                continue
            if query.get("base", pull.base) != pull.base:
                continue
            found.append(issue)
        return self._page(repo, "pulls", found, query, lambda i: self._pull_json(repo, i))

    def _merge(self, repo: _Repo, issue: _Issue, body: Any, login: str) -> httpx.Response:
        pull = issue.pull
        if pull is None:
            raise _not_found()
        self._require(repo, login, "write")
        method = body.get("merge_method", "merge") if isinstance(body, dict) else "merge"
        if method not in MERGE_METHODS:
            raise _invalid("merge_method must be merge, squash or rebase")
        slug = f"{repo.owner}/{repo.name}"
        sha = self.head_sha(slug, pull.head)
        wanted = body.get("sha") if isinstance(body, dict) else None
        if issue.state == "open" and wanted and wanted != sha:
            raise _ApiError(409, "Head branch was modified. Review and try the merge again.")
        if issue.state != "open" or pull.draft or pull.conflict:
            raise _ApiError(405, "Pull Request is not mergeable")
        for name in repo.required_checks.get(pull.base, []):
            run = repo.check_runs.get(sha, {}).get(name, {})
            passed = run.get("conclusion") in ("success", "neutral", "skipped")
            if not passed and repo.statuses.get(sha, {}).get(name) != "success":
                raise _ApiError(405, f'Required status check "{name}" is expected.')
        if pull.changes_workflow:
            raise _ApiError(
                403,
                "refusing to allow a GitHub App to create or update workflow "
                "`.github/workflows/ci.yml` without `workflows` permission",
            )
        self.merge_pr(slug, issue.number, method)
        if isinstance(body, dict):
            pull.merge_title = body.get("commit_title")
            pull.merge_message = body.get("commit_message")
        assert pull.merge_commit_sha is not None
        repo.heads[pull.base] = pull.merge_commit_sha
        return httpx.Response(
            200,
            json={
                "sha": pull.merge_commit_sha,
                "merged": True,
                "message": "Pull Request successfully merged",
            },
        )

    def _update_pull(self, repo: _Repo, issue: _Issue, body: Any, login: str) -> httpx.Response:
        pull = issue.pull
        if pull is None:
            raise _not_found()
        self._require(repo, login, "write")
        base = body.get("base") if isinstance(body, dict) else None
        if base is not None:
            if not isinstance(base, str) or not base or base in repo.deleted:
                raise _invalid("Proposed base branch was not found")
            pull.base = base
            issue.updated_at = self._now()
        return httpx.Response(200, json=self._pull_json(repo, issue))

    def _delete_branch(self, repo: _Repo, branch: str, login: str) -> httpx.Response:
        self._require(repo, login, "write")
        if branch in repo.deleted:
            raise _ApiError(422, "Reference does not exist")
        if branch in repo.protected or branch == "main":
            raise _ApiError(422, "Cannot delete this protected branch")
        repo.deleted.add(branch)
        return httpx.Response(204)

    def _graphql(self, body: Any, login: str) -> httpx.Response:
        """The open pull request query of :mod:`torca.publishers.github_snapshot` only."""
        variables = (body or {}).get("variables") or {} if isinstance(body, dict) else {}
        slug = f"{variables.get('owner')}/{variables.get('name')}"
        repo = self._repos.get(slug.casefold())
        if repo is None or (repo.private and self._role(repo, login) == "none"):
            return httpx.Response(200, json={"data": {"repository": None}})
        opened = [i for i in repo.issues.values() if i.pull is not None and i.state == "open"]
        start = int(variables.get("after") or 0)
        size = self.graphql_page_size
        chunk = opened[start : start + size]
        more = start + size < len(opened)
        nodes = [self._graphql_node(repo, i) for i in chunk]
        conn = {
            "pageInfo": {"hasNextPage": more, "endCursor": str(start + size) if more else None},
            "nodes": nodes,
        }
        return httpx.Response(200, json={"data": {"repository": {"pullRequests": conn}}})

    def _graphql_node(self, repo: _Repo, issue: _Issue) -> dict[str, Any]:
        pull = issue.pull
        assert pull is not None
        slug = f"{repo.owner}/{repo.name}"
        sha = self.head_sha(slug, pull.head)
        states = set(repo.statuses.get(sha, {}).values())
        rollup = None
        if states:
            if states & {"failure", "error"}:
                rollup = {"state": "FAILURE"}
            elif "pending" in states:
                rollup = {"state": "PENDING"}
            else:
                rollup = {"state": "SUCCESS"}
        return {
            "number": issue.number,
            "url": f"{self._web_url}/{slug}/pull/{issue.number}",
            "title": issue.title,
            "headRefName": pull.head,
            "headRefOid": sha,
            "baseRefName": pull.base,
            "isDraft": pull.draft,
            "isCrossRepository": False,
            "mergeable": "CONFLICTING" if pull.conflict else "MERGEABLE",
            "updatedAt": issue.updated_at,
            "reviewDecision": pull.review_decision,
            "author": {"login": issue.user},
            "labels": {"nodes": [{"name": n} for n in issue.labels]},
            "statusCheckRollup": rollup,
            "baseRef": {"target": {"oid": self.head_sha(slug, pull.base)}},
        }

    def _create_pull(self, repo: _Repo, body: Any, login: str) -> httpx.Response:
        data = body if isinstance(body, dict) else {}
        for key in ("title", "head", "base"):
            if not isinstance(data.get(key), str) or not data[key]:
                raise _invalid(f"{key} is required")
        head = data["head"].removeprefix(f"{repo.owner}:")
        for other in repo.issues.values():
            if other.pull is not None and other.state == "open" and other.pull.head == head:
                raise _invalid(f"A pull request already exists for {repo.owner}:{head}.")
        issue = self._new_issue(repo, data["title"], data.get("body"), login)
        issue.pull = _Pull(head, data["base"], draft=bool(data.get("draft")))
        return httpx.Response(201, json=self._pull_json(repo, issue))


@pytest.fixture
def github_api() -> Iterator[GithubEmulator]:
    """An empty emulator of ``https://api.github.com``; any other HTTP request fails the test."""
    with respx.mock(assert_all_called=False) as router:
        yield GithubEmulator(router)
