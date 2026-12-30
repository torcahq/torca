"""A small stateful emulator of the GitLab REST API (v4), for tests. No network, no real token.

:class:`GitlabEmulator` answers on a ``respx`` router from in-memory state. Endpoints, with the
public documentation they follow (only the JSON fields torca reads are returned):

- ``GET /user``, https://docs.gitlab.com/api/users/
- ``GET /personal_access_tokens/self``, https://docs.gitlab.com/api/personal_access_tokens/
- ``GET /projects/:id``, https://docs.gitlab.com/api/projects/
- ``GET|POST /projects/:id/merge_requests``, ``GET .../:iid`` and ``PUT .../:iid/merge``,
  https://docs.gitlab.com/api/merge_requests/
- ``GET /projects/:id/pipelines/:pid/jobs`` and ``.../bridges``, https://docs.gitlab.com/api/jobs/

Where it is simpler than GitLab: there is no git behind it (branches are not checked, commit ids
are made up), ``:id`` must be the URL-encoded path, a project is visible to every known token, and
only the merge call checks the access level.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import httpx
import pytest
import respx

__all__ = ["GitlabEmulator", "gitlab_api"]

DEFAULT_BASE_URL = "https://gitlab.com/api/v4"
MAINTAINER = 40


@dataclass
class _Token:
    scopes: list[str]
    access_level: int


@dataclass
class MergeRequest:
    """One merge request, with the pipeline of its head."""

    iid: int
    source_branch: str
    target_branch: str
    title: str
    description: str
    labels: list[str]
    state: str = "opened"
    has_conflicts: bool = False
    detailed_merge_status: str = "mergeable"
    source_project_id: int = 1
    squash: bool = False
    merge_commit_sha: str | None = None
    pipeline: dict[str, Any] | None = None
    jobs: list[dict[str, Any]] = field(default_factory=list)
    bridges: list[dict[str, Any]] = field(default_factory=list)

    @property
    def sha(self) -> str:
        return hashlib.sha1(self.source_branch.encode(), usedforsecurity=False).hexdigest()


class GitlabEmulator:
    """In-memory GitLab, mounted on ``router`` for every URL under ``base_url``."""

    def __init__(self, router: respx.Router, base_url: str = DEFAULT_BASE_URL) -> None:
        self.base_url = base_url.rstrip("/")
        parts = urlsplit(self.base_url)
        self._prefix = parts.path
        self.web_url = f"{parts.scheme}://{parts.netloc}{parts.path.removesuffix('/api/v4')}"
        #: ``(method, raw path below the base URL, body)`` of every request.
        self.requests: list[tuple[str, str, Any]] = []
        self.merge_requests: dict[str, list[MergeRequest]] = {}
        self._tokens: dict[str, _Token] = {}
        #: ``(status, message)`` the next merge answers with.
        self.merge_refusal: tuple[int, str] | None = None
        router.route(url__regex=rf"^{re.escape(self.base_url)}(?=[/?]|$)").mock(
            side_effect=self._handle
        )

    # -------------------------------------------------------------------------------------- seeds

    def add_project(self, path: str) -> None:
        self.merge_requests.setdefault(path, [])

    def add_token(
        self, token: str, scopes: tuple[str, ...] = ("api",), access_level: int = MAINTAINER
    ) -> None:
        self._tokens[token] = _Token(list(scopes), access_level)

    def find(self, web_url: str) -> MergeRequest:
        for path, found in self.merge_requests.items():
            for mr in found:
                if self._url(path, mr) == web_url:
                    return mr
        raise KeyError(web_url)

    def set_pipeline(
        self, mr: MergeRequest, status: str, *, failed: tuple[str, ...] = (), ref: str = ""
    ) -> None:
        mr.pipeline = {
            "id": 100 + mr.iid,
            "status": status,
            "sha": mr.sha,
            "ref": ref or mr.source_branch,
            "web_url": f"{self.web_url}/pipelines/{100 + mr.iid}",
        }
        mr.jobs = [{"name": name, "allow_failure": False} for name in failed]

    # ------------------------------------------------------------------------------------ serving

    def _url(self, path: str, mr: MergeRequest) -> str:
        return f"{self.web_url}/{path}/-/merge_requests/{mr.iid}"

    def _json(self, path: str, mr: MergeRequest) -> dict[str, Any]:
        return {
            "iid": mr.iid,
            "web_url": self._url(path, mr),
            "state": mr.state,
            "title": mr.title,
            "source_branch": mr.source_branch,
            "target_branch": mr.target_branch,
            "source_project_id": mr.source_project_id,
            "target_project_id": 1,
            "sha": mr.sha,
            "has_conflicts": mr.has_conflicts,
            "detailed_merge_status": mr.detailed_merge_status,
            "merge_commit_sha": mr.merge_commit_sha,
            "squash_commit_sha": None,
            "updated_at": "2026-01-01T00:00:00Z",
        }

    def _handle(self, request: httpx.Request) -> httpx.Response:
        raw, _, query = request.url.raw_path.decode("ascii").partition("?")
        raw = raw.removeprefix(self._prefix)
        body = json.loads(request.content) if request.content else None
        self.requests.append((request.method, raw, body))
        token = self._tokens.get(
            request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        )
        if token is None:
            return _error(401, "401 Unauthorized")
        # Split before decoding, so that the encoded project path stays one segment.
        seg = [unquote(s) for s in raw.strip("/").split("/")]
        params = parse_qs(query)
        match request.method, seg:
            case "GET", ["user"]:
                return httpx.Response(200, json={"username": "octo-maintainer"})
            case "GET", ["personal_access_tokens", "self"]:
                return httpx.Response(200, json={"scopes": token.scopes, "active": True})
            case method, ["projects", path, *rest] if path in self.merge_requests:
                return self._project(method, path, rest, params, body, token)
        return _error(404, "404 Project Not Found")

    def _project(
        self,
        method: str,
        path: str,
        rest: list[str],
        params: dict[str, list[str]],
        body: Any,
        token: _Token,
    ) -> httpx.Response:
        found = self.merge_requests[path]
        match method, rest:
            case "GET", []:
                access = {"access_level": token.access_level}
                return httpx.Response(
                    200, json={"permissions": {"project_access": access, "group_access": None}}
                )
            case "GET", ["merge_requests"]:
                branch = params.get("source_branch", [""])[0]
                items = [self._json(path, m) for m in reversed(found) if m.source_branch == branch]
                return httpx.Response(200, json=items)
            case "POST", ["merge_requests"]:
                head = body["source_branch"]
                if any(m.source_branch == head and m.state == "opened" for m in found):
                    return _error(409, "Another open merge request already exists")
                labels = body.get("labels", "")
                mr = MergeRequest(
                    iid=len(found) + 1,
                    source_branch=head,
                    target_branch=body["target_branch"],
                    title=body["title"],
                    description=body.get("description", ""),
                    labels=labels.split(",") if labels else [],
                )
                found.append(mr)
                return httpx.Response(201, json=self._json(path, mr))
            case "GET", ["merge_requests", iid]:
                mr = found[int(iid) - 1]
                return httpx.Response(
                    200, json=self._json(path, mr) | {"head_pipeline": mr.pipeline}
                )
            case "PUT", ["merge_requests", iid, "merge"]:
                return self._merge(path, found[int(iid) - 1], body, token)
            case "GET", ["pipelines", pipeline_id, "jobs" | "bridges" as kind]:
                for mr in found:
                    if mr.pipeline and str(mr.pipeline["id"]) == pipeline_id:
                        return httpx.Response(200, json=getattr(mr, kind))
        return _error(404, "404 Not Found")

    def _merge(self, path: str, mr: MergeRequest, body: Any, token: _Token) -> httpx.Response:
        if self.merge_refusal is not None:
            (status, message), self.merge_refusal = self.merge_refusal, None
            return _error(status, message)
        if token.access_level < 30:
            return _error(401, "401 Unauthorized")
        if mr.has_conflicts:
            return _error(422, "Branch cannot be merged")
        if mr.state != "opened" or mr.title.startswith("Draft:"):
            return _error(405, "405 Method Not Allowed")
        if body.get("sha") not in (None, mr.sha):
            return _error(409, "SHA does not match HEAD of source branch")
        mr.state = "merged"
        mr.squash = bool(body.get("squash"))
        commit = hashlib.sha1(f"merge:{mr.sha}".encode(), usedforsecurity=False)
        mr.merge_commit_sha = commit.hexdigest()
        return httpx.Response(200, json=self._json(path, mr))


def _error(status: int, message: str) -> httpx.Response:
    return httpx.Response(status, json={"message": message})


@pytest.fixture
def gitlab_api() -> Iterator[GitlabEmulator]:
    """An empty emulator of ``https://gitlab.com/api/v4``; any other HTTP request fails the test."""
    with respx.mock(assert_all_called=False) as router:
        yield GitlabEmulator(router)
