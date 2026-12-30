"""A small stateful emulator of the Gitea/Forgejo REST API, for tests. No network, no real token.

:class:`GiteaEmulator` answers on a ``respx`` router from in-memory state. Only the JSON fields
torca reads are returned; shapes follow the API description every server publishes at
``/api/swagger``. Endpoints:

- ``GET /user``
- ``GET /repos/{o}/{r}``
- ``GET /repos/{o}/{r}/branches/{branch}``
- ``GET|POST /repos/{o}/{r}/pulls``
- ``GET /repos/{o}/{r}/pulls/{n}``
- ``POST /repos/{o}/{r}/pulls/{n}/merge``
- ``GET|POST /repos/{o}/{r}/labels``
- ``POST /repos/{o}/{r}/issues/{n}/labels``
- ``GET /repos/{o}/{r}/commits/{sha}/status``

Like Gitea, the pull list has no filter by head, a deleted head branch leaves ``head.ref`` as
``refs/pull/<n>/head``, a title starting with ``WIP:`` is a draft, the combined status covers only
the statuses of the returned page and a conflicting merge answers 405 "Please try again later".

Where it is simpler: there is no git behind it, one token has access to every repository, and
mergeability is known at once.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, unquote

import httpx
import respx

__all__ = ["GiteaEmulator"]

DEFAULT_BASE_URL = "http://127.0.0.1:3000/api/v1"
_WORST = ("error", "failure", "warning", "pending", "success", "skipped")


@dataclass
class _Pull:
    number: int
    title: str
    body: str
    head: str
    head_sha: str
    base: str
    state: str = "open"
    merged: bool = False
    merge_commit_sha: str | None = None
    merge_method: str | None = None
    conflict: bool = False
    labels: list[int] = field(default_factory=list)


@dataclass
class _Repo:
    slug: str
    branches: dict[str, str] = field(default_factory=dict)
    pulls: dict[int, _Pull] = field(default_factory=dict)
    labels: dict[int, str] = field(default_factory=dict)
    statuses: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    permissions: dict[str, bool] = field(
        default_factory=lambda: {"admin": False, "push": True, "pull": True}
    )


def _sha(seed: str) -> str:
    return hashlib.sha1(seed.encode(), usedforsecurity=False).hexdigest()


class GiteaEmulator:
    """In-memory Gitea, mounted on ``router`` for every URL under ``base_url``."""

    def __init__(self, router: respx.Router, token: str, base_url: str = DEFAULT_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")
        self.web_url = self.base_url.removesuffix("/api/v1")
        self.token = token
        #: ``(method, path, body)`` of every request, the path relative to the base URL.
        self.requests: list[tuple[str, str, Any]] = []
        #: ``(status, message)``: what the next merge request answers, without merging.
        self.merge_answer: tuple[int, str] | None = None
        #: The largest page the server returns.
        self.max_page = 50
        self.repos: dict[str, _Repo] = {}
        router.route(url__regex=rf"^{re.escape(self.base_url)}/").mock(side_effect=self._handle)

    # -------------------------------------------------------------------------------------- seeds

    def add_repo(self, slug: str) -> _Repo:
        repo = self.repos[slug] = _Repo(slug)
        repo.branches["main"] = _sha(f"{slug}:main")
        return repo

    def add_branch(self, slug: str, branch: str) -> str:
        sha = self.repos[slug].branches[branch] = _sha(f"{slug}:{branch}")
        return sha

    def delete_branch(self, slug: str, branch: str) -> None:
        del self.repos[slug].branches[branch]

    def close_pr(self, slug: str, number: int) -> None:
        self.repos[slug].pulls[number].state = "closed"

    def set_conflict(self, slug: str, number: int) -> None:
        self.repos[slug].pulls[number].conflict = True

    def set_status(self, slug: str, sha: str, context: str, state: str, url: str = "") -> None:
        """Post a commit status; the latest one of a context counts."""
        self.repos[slug].statuses.setdefault(sha, {})[context] = {
            "context": context,
            "status": state,
            "target_url": url,
        }

    # --------------------------------------------------------------------------------------- HTTP

    def _handle(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        rest, _, query_text = url.removeprefix(self.base_url).partition("?")
        path = unquote(rest)
        query = dict(parse_qsl(query_text))
        body = json.loads(request.content) if request.content else None
        self.requests.append((request.method, path, body))
        if request.headers.get("authorization") != f"token {self.token}":
            return _error(401, "invalid token")
        if (request.method, path) == ("GET", "/user"):
            return httpx.Response(200, json={"login": "octo-maintainer"})
        m = re.fullmatch(r"/repos/([^/]+/[^/]+)(/.*)?", path)
        repo = self.repos.get(m.group(1)) if m else None
        if m is None or repo is None:
            return _error(404, "Not Found")
        return self._route(request.method, repo, m.group(2) or "", query, body)

    def _route(
        self, method: str, repo: _Repo, tail: str, query: dict[str, str], body: Any
    ) -> httpx.Response:
        if method == "GET" and tail == "":
            return httpx.Response(200, json={"permissions": repo.permissions})
        if method == "GET" and tail.startswith("/branches/"):
            sha = repo.branches.get(tail.removeprefix("/branches/"))
            if sha is None:
                return _error(404, "branch does not exist")
            return httpx.Response(200, json={"commit": {"id": sha}})
        if tail == "/pulls":
            if method == "POST":
                return self._create(repo, body)
            state = query.get("state", "open")
            pulls = [p for p in repo.pulls.values() if state in ("all", p.state)]
            return httpx.Response(200, json=self._page([self._json(repo, p) for p in pulls], query))
        if m := re.fullmatch(r"/pulls/(\d+)(/merge)?", tail):
            pull = repo.pulls.get(int(m.group(1)))
            if pull is None:
                return _error(404, "Not Found")
            if m.group(2) and method == "POST":
                return self._merge(repo, pull, body)
            return httpx.Response(200, json=self._json(repo, pull))
        if tail == "/labels":
            if method == "POST":
                number = len(repo.labels) + 1
                repo.labels[number] = body["name"]
                return httpx.Response(201, json={"id": number, "name": body["name"]})
            items = [{"id": i, "name": n} for i, n in repo.labels.items()]
            return httpx.Response(200, json=self._page(items, query))
        if method == "POST" and (m := re.fullmatch(r"/issues/(\d+)/labels", tail)):
            repo.pulls[int(m.group(1))].labels += body["labels"]
            return httpx.Response(200, json=[])
        if method == "GET" and (m := re.fullmatch(r"/commits/([0-9a-f]+)/status", tail)):
            found = self._page(list(repo.statuses.get(m.group(1), {}).values()), query)
            states = [s["status"] for s in found]
            state = min(states, key=_WORST.index) if states else ""
            return httpx.Response(200, json={"state": state, "statuses": found or None})
        return _error(404, "Not Found")

    def _page(self, items: list[Any], query: dict[str, str]) -> list[Any]:
        size = min(int(query.get("limit", "30")), self.max_page)
        start = (int(query.get("page", "1")) - 1) * size
        return items[start : start + size]

    def _create(self, repo: _Repo, body: Any) -> httpx.Response:
        head, base = body["head"], body["base"]
        if head not in repo.branches or base not in repo.branches:
            return _error(404, "branch does not exist")
        if any(p.state == "open" and (p.head, p.base) == (head, base) for p in repo.pulls.values()):
            return _error(409, "pull request already exists for these targets")
        number = len(repo.pulls) + 1
        pull = _Pull(number, body["title"], body["body"], head, repo.branches[head], base)
        repo.pulls[number] = pull
        return httpx.Response(201, json=self._json(repo, pull))

    def _merge(self, repo: _Repo, pull: _Pull, body: Any) -> httpx.Response:
        if body.get("Do") not in ("merge", "squash", "rebase"):
            return _error(422, "invalid merge style")
        if self.merge_answer is not None:
            status, message = self.merge_answer
            self.merge_answer = None
            return _error(status, message)
        if pull.state != "open" or pull.title.startswith("WIP:"):
            return _error(405, "Work In Progress PRs cannot be merged")
        if pull.conflict:
            return _error(405, "Please try again later")
        pull.state, pull.merged = "closed", True
        pull.merge_method = body["Do"]
        pull.merge_commit_sha = _sha(f"{repo.slug}:{pull.number}:merged")
        return httpx.Response(200)

    def _json(self, repo: _Repo, pull: _Pull) -> dict[str, Any]:
        ref = pull.head if pull.head in repo.branches else f"refs/pull/{pull.number}/head"
        return {
            "number": pull.number,
            "title": pull.title,
            "state": pull.state,
            "merged": pull.merged,
            "mergeable": not pull.conflict,
            "merge_commit_sha": pull.merge_commit_sha,
            "html_url": f"{self.web_url}/{repo.slug}/pulls/{pull.number}",
            "updated_at": "2026-01-01T00:00:00Z",
            "head": {"ref": ref, "label": pull.head, "sha": pull.head_sha, "repo_id": 1},
            "base": {"ref": pull.base, "repo_id": 1},
        }


def _error(status: int, message: str) -> httpx.Response:
    return httpx.Response(status, json={"message": message})
