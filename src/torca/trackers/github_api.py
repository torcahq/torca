"""A small GitHub REST client for issues: listing, label events, permissions, comments, labels.

It is only the HTTP layer and holds no torca logic. The token comes from a ``file:`` (or ``env:``)
secret reference, is resolved at each request and is only sent to the origin of ``api_url`` as an
``Authorization`` header.

Errors use the tracker classes of :mod:`torca.plugins`: transport errors, 5xx and rate limiting
raise :class:`~torca.plugins.TrackerUnavailable`, 404 and 410
:class:`~torca.plugins.TrackerNotFound`, everything else :class:`~torca.plugins.TrackerError`.
Answers are read into small models with only the fields torca uses; one that does not fit is a
:class:`~torca.plugins.TrackerError` that names the request and the field.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict

from torca.config.secrets import SecretError, SecretResolver
from torca.plugins import (
    PublisherAuthError,
    PublisherError,
    TrackerError,
    TrackerNotFound,
    TrackerUnavailable,
)
from torca.publishers.answers import Answer as _Answer
from torca.publishers.answers import parse

if TYPE_CHECKING:
    from torca.publishers.github_app import GithubApp

__all__ = ["Comment", "GithubIssuesApi", "Issue", "LabelEvent"]

DEFAULT_API_URL = "https://api.github.com"
API_VERSION = "2022-11-28"
_PER_PAGE = "100"
_REPO = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_PERMISSIONS = frozenset({"admin", "maintain", "write", "triage", "read", "none"})
_GONE = (404, 410)


class Issue(BaseModel):
    """An issue (never a pull request) as GitHub reports it."""

    model_config = ConfigDict(frozen=True)

    number: int
    title: str
    body: str
    labels: list[str]
    html_url: str
    user: str
    """Login of the author."""
    state: str
    updated_at: datetime


class LabelEvent(BaseModel):
    """A label was put on or taken off an issue."""

    model_config = ConfigDict(frozen=True)

    event: Literal["labeled", "unlabeled"]
    label: str
    actor: str
    """Login of who did it; empty if GitHub no longer names one."""
    created_at: datetime


class Comment(BaseModel):
    """A comment on an issue."""

    model_config = ConfigDict(frozen=True)

    id: int
    body: str
    user: str
    """Login of the author."""
    created_at: datetime


# ----------------------------------------------------------------------------- GitHub's answers


class _User(_Answer):
    login: str


class _Label(_Answer):
    name: str


class _IssueAnswer(_Answer):
    number: int
    title: str
    body: str | None = None
    labels: list[_Label]
    html_url: str
    user: _User | None = None
    state: str
    updated_at: datetime


class _LabelEventAnswer(_Answer):
    event: Literal["labeled", "unlabeled"]
    label: _Label
    actor: _User | None = None
    created_at: datetime


class _CommentAnswer(_Answer):
    id: int
    body: str | None = None
    user: _User | None = None
    created_at: datetime


class _PermissionAnswer(_Answer):
    role_name: str | None = None
    permission: str | None = None


class _RepoAnswer(_Answer):
    private: bool


class _StateAnswer(_Answer):
    state: str


class _CreatedAnswer(_Answer):
    id: int


def _parse[A: _Answer](model: type[A], data: object, what: str) -> A:
    """``data`` read into ``model``; :class:`TrackerError` naming ``what`` and the field if not."""
    return parse(model, data, f"GitHub {what}", TrackerError)


def _is_pull_request(item: object) -> bool:
    return isinstance(item, dict) and "pull_request" in item


def _event_of(item: object) -> object:
    return item.get("event") if isinstance(item, dict) else None


class GithubIssuesApi:
    """The GitHub REST calls for issues. Repositories are given as ``owner/name``.

    ``token`` is a secret reference. ``api_url`` is for GitHub Enterprise. ``request_count`` is the
    number of HTTP requests sent so far, every page and failed attempt included. With ``app``, each
    request uses the GitHub App's installation token for the repository in its path instead.
    """

    def __init__(
        self,
        *,
        token: str,
        api_url: str = DEFAULT_API_URL,
        resolver: SecretResolver | None = None,
        client: httpx.Client | None = None,
        timeout_s: float = 30.0,
        app: GithubApp | None = None,
    ) -> None:
        self._app = app
        self._token_ref = token
        self._api_url = api_url.rstrip("/")
        self._resolver = resolver or SecretResolver()
        self._client = client or httpx.Client(timeout=timeout_s)
        self.request_count = 0

    # ------------------------------------------------------------------------------------- issues

    def list_issues(self, repo: str, label: str, state: str = "open") -> list[Issue]:
        """All issues with ``label``; ``state`` is ``open``, ``closed`` or ``all``."""
        # GitHub reads a comma as a list of labels, and an empty value as no filter at all.
        if not label or "," in label:
            raise TrackerError(f"cannot filter issues by the label {label!r}")
        path = f"{_repo_path(repo)}/issues"
        items = self._paginate(path, {"labels": label, "state": state})
        found = [
            _parse(_IssueAnswer, item, f"GET {path}")
            for item in items
            if not _is_pull_request(item)
        ]
        return [
            Issue(
                number=x.number,
                title=x.title,
                body=x.body or "",
                labels=[label.name for label in x.labels],
                html_url=x.html_url,
                user=_login(x.user),
                state=x.state,
                updated_at=x.updated_at,
            )
            for x in found
        ]

    def label_events(self, repo: str, number: int) -> list[LabelEvent]:
        """The ``labeled`` and ``unlabeled`` events of an issue, oldest first."""
        path = f"{_repo_path(repo)}/issues/{number}/events"
        found = [
            _parse(_LabelEventAnswer, item, f"GET {path}")
            for item in self._paginate(path)
            if _event_of(item) in ("labeled", "unlabeled")
        ]
        return [
            LabelEvent(
                event=x.event, label=x.label.name, actor=_login(x.actor), created_at=x.created_at
            )
            for x in found
        ]

    def issue_state(self, repo: str, number: int) -> str:
        """``open`` or ``closed``; a pull request's number is answered too."""
        path = f"{_repo_path(repo)}/issues/{number}"
        return _parse(_StateAnswer, self._json(self._request("GET", path)), f"GET {path}").state

    def close_issue(self, repo: str, number: int) -> None:
        """Close the issue; closing a closed one changes nothing."""
        self._request("PATCH", f"{_repo_path(repo)}/issues/{number}", json={"state": "closed"})

    # ------------------------------------------------------------------------------ repositories

    def permission(self, repo: str, login: str) -> str:
        """``admin``, ``maintain``, ``write``, ``triage``, ``read`` or ``none``.

        A custom repository role is reported as the built-in permission GitHub maps it to.
        """
        path = f"{_repo_path(repo)}/collaborators/{_segment(login)}/permission"
        data = _parse(_PermissionAnswer, self._json(self._request("GET", path)), f"GET {path}")
        # ``permission`` folds maintain into write and triage into read; ``role_name`` does not.
        for value in (data.role_name, data.permission):
            if value in _PERMISSIONS:
                return str(value)
        raise TrackerError(f"GitHub named no known permission for {login!r} on {repo}")

    def repo_private(self, repo: str) -> bool:
        """Is the repository private."""
        path = _repo_path(repo)
        return _parse(_RepoAnswer, self._json(self._request("GET", path)), f"GET {path}").private

    # ----------------------------------------------------------------------------------- comments

    def list_comments(self, repo: str, number: int) -> list[Comment]:
        """All comments of an issue, oldest first."""
        path = f"{_repo_path(repo)}/issues/{number}/comments"
        found = [_parse(_CommentAnswer, item, f"GET {path}") for item in self._paginate(path)]
        return [
            Comment(id=x.id, body=x.body or "", user=_login(x.user), created_at=x.created_at)
            for x in found
        ]

    def create_comment(self, repo: str, number: int, body: str) -> int:
        """Post a comment and return its id. Not idempotent: every call posts one."""
        path = f"{_repo_path(repo)}/issues/{number}/comments"
        resp = self._request("POST", path, json={"body": body})
        return _parse(_CreatedAnswer, self._json(resp), f"POST {path}").id

    def delete_comment(self, repo: str, comment_id: int) -> None:
        """Delete a comment; one that does not exist is a :class:`~torca.plugins.TrackerError`."""
        self._request("DELETE", f"{_repo_path(repo)}/issues/comments/{comment_id}")

    # ------------------------------------------------------------------------------------- labels

    def add_labels(self, repo: str, number: int, labels: Sequence[str]) -> None:
        """Add ``labels`` to an issue, keeping the ones it has."""
        if not labels:
            return
        path = f"{_repo_path(repo)}/issues/{number}/labels"
        self._request("POST", path, json={"labels": list(labels)})

    def remove_label(self, repo: str, number: int, label: str) -> None:
        """Take ``label`` off an issue; a 404 means it is already gone."""
        path = f"{_repo_path(repo)}/issues/{number}/labels/{_segment(label)}"
        self._request("DELETE", path, ok_statuses=(404,))

    # --------------------------------------------------------------------------------------- HTTP

    def _paginate(self, path: str, params: dict[str, str] | None = None) -> list[object]:
        """Every item of a list endpoint, following the ``next`` links."""
        resp = self._request("GET", path, params={**(params or {}), "per_page": _PER_PAGE})
        items = self._json_list(resp, path)
        while next_url := resp.links.get("next", {}).get("url"):
            resp = self._request("GET", path, url=self._same_origin(next_url))
            items += self._json_list(resp, path)
        return items

    @classmethod
    def _json_list(cls, resp: httpx.Response, path: str) -> list[object]:
        data = cls._json(resp)
        if not isinstance(data, list):
            raise TrackerError(f"GitHub sent an answer to GET {path} that is not a list")
        return list(data)

    def _same_origin(self, url: str) -> str:
        """``url`` if it points where ``api_url`` does, so the token goes nowhere else."""
        try:
            got, want = httpx.URL(url), httpx.URL(self._api_url)
        except httpx.InvalidURL:
            raise TrackerError("GitHub sent an invalid next-page link") from None
        if (got.scheme, got.host, got.port) != (want.scheme, want.host, want.port):
            raise TrackerError("GitHub sent a next-page link to another server; not followed")
        return url

    def _request(
        self,
        method: str,
        path: str,
        *,
        url: str = "",
        params: dict[str, str] | None = None,
        json: Any = None,  # noqa: ANN401 - JSON body
        ok_statuses: Sequence[int] = (),
    ) -> httpx.Response:
        """One request. ``url`` replaces the address of ``path``, which then only names it."""
        token = self._token(path)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "User-Agent": "torca",
        }
        self.request_count += 1
        # ``from None`` below: the causes can quote the Authorization header.
        try:
            resp = self._client.request(
                method, url or self._api_url + path, headers=headers, params=params, json=json
            )
        except httpx.HTTPError as e:
            raise TrackerUnavailable(f"GitHub is unreachable: {type(e).__name__}") from None
        except (httpx.InvalidURL, ValueError) as e:
            raise TrackerError(f"cannot send {method} {path}: {type(e).__name__}") from None
        status = resp.status_code
        if status < 300 or status in ok_statuses:
            return resp
        what = f"GitHub answered {status} for {method} {path}"
        if status == 401:
            raise TrackerError(f"GitHub rejected the token: {what}")
        detail = _message(resp).replace(token, "**********")[:200]
        if status >= 500 or status == 429 or (status == 403 and _rate_limited(resp)):
            raise TrackerUnavailable(f"{what}: {detail}")
        if status in _GONE:
            raise TrackerNotFound(f"{what}: {detail}")
        raise TrackerError(f"{what}: {detail}")

    def _token(self, path: str) -> str:
        if self._app is None:
            try:
                return self._resolver.resolve(self._token_ref).get_secret_value()
            except SecretError as e:
                raise TrackerError(f"cannot resolve the GitHub token: {e}") from e
        parts = path.split("/")
        if len(parts) < 4 or parts[1] != "repos":
            raise TrackerError(f"no repository in {path}, so no GitHub App token for it")
        try:
            return self._app.token(parts[2], parts[3]).get_secret_value()
        except PublisherAuthError as e:
            raise TrackerError(str(e)) from None
        except PublisherError as e:
            raise TrackerUnavailable(str(e)) from None

    @staticmethod
    def _json(resp: httpx.Response) -> Any:  # noqa: ANN401 - JSON body
        try:
            return resp.json()
        except ValueError:
            # A proxy or maintenance page: not an answer from GitHub.
            raise TrackerUnavailable("GitHub sent a reply that is not JSON") from None


def _repo_path(repo: str) -> str:
    if not _REPO.fullmatch(repo) or {".", ".."} & set(repo.split("/")):
        raise TrackerError(f"not a repository in the form owner/name: {repo!r}")
    return f"/repos/{repo}"


def _segment(value: str) -> str:
    """``value`` as one path segment; empty and dot segments would address something else."""
    if value in ("", ".", ".."):
        raise TrackerError(f"not a usable name: {value!r}")
    return quote(value, safe="")


def _login(user: _User | None) -> str:
    return user.login if user else ""


def _rate_limited(resp: httpx.Response) -> bool:
    """Primary limit (nothing remaining) or secondary limit (``Retry-After`` or the message)."""
    return (
        resp.headers.get("x-ratelimit-remaining") == "0"
        or "retry-after" in resp.headers
        or "rate limit" in resp.text.lower()
    )


def _message(resp: httpx.Response) -> str:
    try:
        data = resp.json()
    except ValueError:
        return resp.text
    if not isinstance(data, dict):
        return str(data)
    errors = data.get("errors")
    message = str(data.get("message", ""))
    return f"{message} {errors}" if errors else message
