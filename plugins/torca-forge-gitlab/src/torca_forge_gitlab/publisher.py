"""The ``gitlab`` publisher: merge requests, pipeline status and merge on GitLab (SPEC §12.2).

GitLab is a forge the Bridge works through (a project's ``promote_via``): it reads merge request
and pipeline state and merges. It does not publish from a worker, so :meth:`publish` always
refuses. ``token`` and ``read_token`` are secret references, resolved at the moment of use.

Credential failures (HTTP 401/403) raise :class:`~torca.plugins.PublisherAuthError` whose message
starts with :data:`torca.policy.PUBLISHER_AUTH_DETAIL`. No connection, 5xx and 429 raise
:class:`~torca.plugins.PublisherUnavailable`. Answers are read into the small models below; one
that does not fit is a :class:`~torca.plugins.PublisherError` naming the request and the field.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any
from urllib.parse import quote, unquote, urlsplit

import httpx

from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.forges import CheckState, CheckStatus, MergeMethod, MergeReason, MergeResult
from torca.plugins import (
    CheckResult,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PublishRequest,
    PublishResult,
    PullRequest,
    PullRequestState,
    RepoNotReachable,
)
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.answers import Answer, parse, parse_list
from torca.publishers.github_limits import retry_after_s

__all__ = ["GitlabPublisher"]

DEFAULT_API_URL = "https://gitlab.com/api/v4"
DEVELOPER, OWNER = 30, 50
"""GitLab access levels."""

_RANK = {"open": 0, "merged": 1, "closed": 2}
_MR_URL = re.compile(r"/(?P<path>[^?#]+?)/-/merge_requests/(?P<iid>\d+)/?$")
_DRAFT = re.compile(r"(?i)\s*(draft:|\[draft\]|\(draft\))")
_CHECK_STATES: dict[str, CheckState] = {
    "success": "green",
    "failed": "red",
    "canceled": "red",
    "skipped": "none",
}
"""Head pipeline status to check state; every other status (running, manual, …) is pending."""
_CHECK_MERGE_STATUSES = frozenset(
    {"ci_must_pass", "ci_still_running", "status_checks_must_pass", "external_status_checks"}
)
"""``detailed_merge_status`` values that mean the required checks are not green."""


def _auth_error(what: str) -> PublisherAuthError:
    return PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} {what}")


# ---------------------------------------------------------------------------- GitLab's answers


class _Pipeline(Answer):
    id: int
    web_url: str | None = None
    ref: str | None = None
    sha: str | None = None
    status: str | None = None


class _MergeRequest(Answer):
    iid: int | None = None
    web_url: str
    state: str | None = None
    source_branch: str | None = None
    source_project_id: int | None = None
    target_project_id: int | None = None
    updated_at: datetime | None = None
    sha: str | None = None
    head_pipeline: _Pipeline | None = None
    detailed_merge_status: str | None = None
    has_conflicts: bool | None = None
    merge_commit_sha: str | None = None
    squash_commit_sha: str | None = None


class _Job(Answer):
    name: str
    allow_failure: bool | None = None


class _Token(Answer):
    scopes: list[str] | None = None


class _Access(Answer):
    access_level: int | None = None


class _Permissions(Answer):
    project_access: _Access | None = None
    group_access: _Access | None = None


class _Project(Answer):
    permissions: _Permissions | None = None
    default_branch: str | None = None


class GitlabPublisher:
    """Opens, reads and merges merge requests on GitLab.

    ``read_token`` falls back to ``token``. ``api_url`` is the REST API of a self-hosted server,
    for example ``https://gitlab.example.org/api/v4``.
    """

    PLUGIN_NAME = "gitlab"

    def __init__(
        self,
        *,
        token: str = "",
        read_token: str = "",
        api_url: str = DEFAULT_API_URL,
        resolver: SecretResolver | None = None,
        client: httpx.Client | None = None,
        timeout_s: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.type = "gitlab"
        self._clock = clock
        self._token_ref = token
        self._read_ref = read_token or token
        self._api_url = api_url.rstrip("/")
        self._resolver = resolver or SecretResolver()
        self._client = client or httpx.Client(timeout=timeout_s)

    # ------------------------------------------------------------------------------------ secrets

    def _secret(self, ref: str, what: str) -> SecretValue:
        if not ref:
            raise _auth_error(f"no {what} is configured for this publisher")
        try:
            return self._resolver.resolve(ref)
        except SecretError as e:
            raise _auth_error(f"cannot resolve {what}: {e}") from e

    def _write(self) -> SecretValue:
        return self._secret(self._token_ref, "token")

    def _read(self) -> SecretValue:
        return self._secret(self._read_ref, "read_token")

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        """The write token, the password for git over HTTPS (handed to git through askpass)."""
        return self._write()

    # --------------------------------------------------------------------------------------- HTTP

    def _project_path(self, repo: RepoRef) -> str:
        """``group/sub/name`` from the repository URL."""
        url, api = urlsplit(repo.url), urlsplit(self._api_url)
        path = unquote(url.path).strip("/")
        # A server installed under a path ("/gitlab/api/v4") has that path in its repo URLs too.
        root = api.path.removesuffix("/api/v4").strip("/")
        if root and url.hostname == api.hostname:
            path = path.removeprefix(f"{root}/")
        path = path.removesuffix(".git")
        parts = path.split("/")
        if not url.scheme or len(parts) < 2 or any(p in ("", ".", "..") for p in parts):
            raise PublisherError(f"cannot find the GitLab project in {repo.url!r}")
        return path

    def _project(self, repo: RepoRef) -> str:
        """The API path of the repository's project (the path URL-encoded as its id)."""
        return f"/projects/{quote(self._project_path(repo), safe='')}"

    def _request(
        self,
        method: str,
        path: str,
        secret: SecretValue,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,  # noqa: ANN401 - JSON body
        ok_statuses: Sequence[int] = (),
    ) -> httpx.Response:
        headers = {"Authorization": f"Bearer {secret.get_secret_value()}", "User-Agent": "torca"}
        try:
            resp = self._client.request(
                method, self._api_url + path, headers=headers, params=params, json=json
            )
        except httpx.HTTPError as e:
            raise PublisherUnavailable(f"GitLab is unreachable: {type(e).__name__}") from e
        status = resp.status_code
        if status < 300:
            return resp
        # Before ok_statuses: "not now" is never a refusal the caller reads as an answer.
        if status >= 500 or status == 429:
            raise PublisherUnavailable(
                f"GitLab answered {status} for {method} {path}: {_message(resp)}".rstrip(": "),
                retry_after_s(resp, self._clock()),
            )
        if status in ok_statuses:
            return resp
        if status in (401, 403):
            raise _auth_error(f"GitLab answered {status} for {method} {path}")
        raise PublisherError(f"GitLab answered {status} for {method} {path}: {_message(resp)}")

    # ------------------------------------------------------------------------------------ publish

    def publish(self, req: PublishRequest) -> PublishResult:
        """Always refused: GitLab is only a forge the Bridge works through (``promote_via``)."""
        raise PublisherError("gitlab does not publish from a worker; use a github publisher")

    def open_pull_request(self, req: PublishRequest) -> str:
        """Find the open merge request of ``req.branch`` or open it; return its URL. No push."""
        secret = self._write()
        existing = self._open_mr(req.repo, req.branch, secret)
        if existing is not None:
            return existing
        title = req.title
        if req.draft and not _DRAFT.match(title):
            title = f"Draft: {title}"
        body: dict[str, Any] = {
            "source_branch": req.branch,
            "target_branch": req.base,
            "title": title,
            "description": req.body_md,
        }
        if req.labels:
            body["labels"] = ",".join(req.labels)
        path = f"{self._project(req.repo)}/merge_requests"
        resp = self._request("POST", path, secret, json=body, ok_statuses=(409,))
        if resp.status_code == 409:
            # Someone else opened it between our lookup and now: use that one.
            existing = self._open_mr(req.repo, req.branch, secret)
            if existing is None:
                raise PublisherError(f"GitLab refused the merge request: {_message(resp)}")
            return existing
        return _parse(_MergeRequest, _json(resp), f"POST {path}").web_url

    # ----------------------------------------------------------------------------------- lookups

    def _list(self, repo: RepoRef, head: str, secret: SecretValue) -> list[_MergeRequest]:
        """The merge requests of the branch ``head``, newest first; those of forks left out."""
        path = f"{self._project(repo)}/merge_requests"
        resp = self._request(
            "GET",
            path,
            secret,
            params={"source_branch": head, "state": "all", "per_page": "100"},
        )
        return [
            item
            for item in parse_list(_MergeRequest, _json(resp), f"GitLab GET {path}", PublisherError)
            if item.source_branch == head and item.source_project_id == item.target_project_id
        ]

    def _open_mr(self, repo: RepoRef, head: str, secret: SecretValue) -> str | None:
        for item in self._list(repo, head, secret):
            if _state(item) == "open":
                return item.web_url
        return None

    def _best(self, repo: RepoRef, head: str, secret: SecretValue) -> _MergeRequest | None:
        """The open merge request of ``head``, else a merged one, else the latest closed."""
        found = self._list(repo, head, secret)
        return min(found, key=lambda i: _RANK[_state(i)]) if found else None

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        """The merge request of ``head``: the open one, else merged, else the latest closed."""
        item = self._best(repo, head, self._read())
        if item is None:
            return None
        return PullRequest(
            url=item.web_url,
            number=item.iid,
            head=head,
            state=_state(item),
            updated_at=item.updated_at,
        )

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """``open``, ``merged``, ``closed`` or ``none``."""
        pr = self.find_pr(repo, head)
        return pr.state if pr else "none"

    # ------------------------------------------------------------------------------------- checks

    def check_status(self, repo: RepoRef, head: str) -> CheckStatus:
        """The head pipeline of the merge request of ``head``; ``none`` without either."""
        secret = self._read()
        found = self._best(repo, head, secret)
        if found is None:
            return CheckStatus(state="none")
        project = self._project(repo)
        path = f"{project}/merge_requests/{found.iid}"
        mr = _parse(_MergeRequest, _json(self._request("GET", path, secret)), f"GET {path}")
        pipeline = mr.head_pipeline
        if not pipeline:
            return CheckStatus(state="none")
        url = pipeline.web_url
        # Just after a push the head pipeline can still be the previous commit's. Merged-result and
        # merge-train pipelines run on a temporary commit, so their sha never matches.
        temporary = (pipeline.ref or "").endswith(("/merge", "/train"))
        if not temporary and pipeline.sha != mr.sha:
            return CheckStatus(state="pending", url=url)
        state = _CHECK_STATES.get(str(pipeline.status), "pending")
        failing = self._failed_jobs(project, pipeline.id, secret) if state == "red" else []
        return CheckStatus(state=state, failing=failing, url=url)

    def _failed_jobs(self, project: str, pipeline_id: int, secret: SecretValue) -> list[str]:
        """Names of the failed or canceled jobs that fail the pipeline, trigger jobs included."""
        names: list[str] = []
        for kind in ("jobs", "bridges"):
            path = f"{project}/pipelines/{pipeline_id}/{kind}"
            resp = self._request(
                "GET",
                path,
                secret,
                params={"scope[]": ["failed", "canceled"], "per_page": "100"},
            )
            jobs = parse_list(_Job, _json(resp), f"GitLab GET {path}", PublisherError)
            names += [j.name for j in jobs if not j.allow_failure]
        # A red pipeline without a failed job (a bad CI file, say) still names what failed.
        return list(dict.fromkeys(names)) or [f"pipeline {pipeline_id}"]

    # -------------------------------------------------------------------------------------- merge

    def merge(self, repo: RepoRef, pr_url: str, method: MergeMethod) -> MergeResult:
        """Merge the merge request ``pr_url`` with ``merge`` or ``squash``.

        ``rebase`` is answered ``not_mergeable``: on GitLab it is a project setting, not a choice
        of the merge call.
        """
        m = _MR_URL.search(pr_url)
        wanted = self._project_path(repo).casefold()
        if not m or not f"/{unquote(m['path'])}".casefold().endswith(f"/{wanted}"):
            raise PublisherError(f"{pr_url!r} is not a merge request of {repo.url!r}")
        if method == "rebase":
            return MergeResult(merged=False, reason="not_mergeable")
        secret = self._write()
        path = f"{self._project(repo)}/merge_requests/{m['iid']}"
        mr = _parse(_MergeRequest, _json(self._request("GET", path, secret)), f"GET {path}")
        if _state(mr) != "open":
            return MergeResult(merged=False, reason="not_mergeable")
        resp = self._request(
            "PUT",
            f"{path}/merge",
            secret,
            # ``sha``: GitLab refuses if the branch moved since the line above.
            json={"squash": method == "squash", "sha": mr.sha},
            ok_statuses=(401, 403, 405, 406, 409, 422),
        )
        status = resp.status_code
        if status in (401, 403):
            # The token just read the merge request, so it is valid but may not merge.
            return MergeResult(merged=False, reason="denied")
        if status >= 300:
            now = _parse(_MergeRequest, _json(self._request("GET", path, secret)), f"GET {path}")
            return MergeResult(merged=False, reason=_refusal(status, now))
        data = _parse(_MergeRequest, _json(resp), f"PUT {path}/merge")
        if data.state != "merged":
            return MergeResult(merged=False, reason="not_mergeable")
        sha = data.merge_commit_sha or data.squash_commit_sha or data.sha
        if not sha:
            raise PublisherError(f"GitLab merged {pr_url} but PUT {path}/merge names no commit")
        return MergeResult(merged=True, sha=sha, reason="ok")

    # ------------------------------------------------------------------------------ the repository

    def default_branch(self, repo: RepoRef) -> str | None:
        """The default branch of ``repo``, read with the read token
        (:class:`~torca.plugins.RepoReader`)."""
        path = self._project(repo)
        resp = self._request("GET", path, self._read(), ok_statuses=(403, 404))
        if resp.status_code == 404:
            raise RepoNotReachable("GitLab answered 404: not found, or not allowed to see it")
        if resp.status_code == 403:
            raise RepoNotReachable("GitLab answered 403: the token is not allowed on it")
        return _parse(_Project, _json(resp), f"GET {path}").default_branch or None

    # ------------------------------------------------------------------------------- healthcheck

    def healthcheck(self, repo: RepoRef | None = None) -> CheckResult:
        """Token valid with the ``api`` scope; with ``repo``, at least Developer on the project,
        and a warning if it has Owner rights."""
        try:
            secret = self._write()
            self._request("GET", "/user", secret)
            what = "/personal_access_tokens/self"
            token = _parse(_Token, _json(self._request("GET", what, secret)), f"GET {what}")
            scopes = token.scopes or []
            if "api" not in scopes:
                return CheckResult(
                    ok=False,
                    detail=f"the token needs the api scope; it has: {', '.join(scopes) or 'none'}",
                )
            if repo is None:
                return CheckResult(ok=True, detail="token is valid")
            path = self._project_path(repo)
            api = self._project(repo)
            project = _parse(_Project, _json(self._request("GET", api, secret)), f"GET {api}")
        except PublisherError as e:
            return CheckResult(ok=False, detail=str(e))
        permissions = project.permissions or _Permissions()
        level = max(
            (access.access_level if access else 0) or 0
            for access in (permissions.project_access, permissions.group_access)
        )
        if level < DEVELOPER:
            return CheckResult(ok=False, detail=f"the token cannot push to {path}")
        if level >= OWNER:
            return CheckResult(
                ok=True,
                detail=f"warning: the token has the api scope and Owner rights on {path}; "
                "use a project access token with the Developer or Maintainer role",
            )
        return CheckResult(ok=True, detail=f"token can push to {path}")


def _state(item: _MergeRequest) -> PullRequestState:
    """GitLab's ``opened``, ``locked`` (being merged), ``merged`` or ``closed``."""
    state = item.state
    if state == "merged":
        return "merged"
    return "closed" if state == "closed" else "open"


def _refusal(status: int, mr: _MergeRequest) -> MergeReason:
    """Why GitLab refused a merge (405, 406, 409 or 422), from the merge request read after it."""
    detailed = mr.detailed_merge_status
    if _state(mr) != "open":
        return "not_mergeable"
    if mr.has_conflicts or detailed == "conflict":
        return "conflict"
    if detailed in _CHECK_MERGE_STATUSES:
        return "checks"
    # 406 is "branch cannot be merged"; 409 is a head that moved; 405 is draft, unapproved, …
    return "conflict" if status == 406 else "not_mergeable"


def _parse[A: Answer](model: type[A], data: object, what: str) -> A:
    return parse(model, data, f"GitLab {what}", PublisherError)


def _json(resp: httpx.Response) -> object:
    try:
        data: object = resp.json()
    except ValueError:
        # A proxy or maintenance page; the body is not quoted, it may be long.
        raise PublisherError(
            f"GitLab answered {resp.status_code} without JSON; check that api_url ends in /api/v4"
        ) from None
    return data


def _message(resp: httpx.Response) -> str:
    try:
        data = resp.json()
    except ValueError:
        return resp.text[:200]
    if isinstance(data, dict):
        return str(data.get("message") or data.get("error") or "")[:300]
    return str(data)[:200]
