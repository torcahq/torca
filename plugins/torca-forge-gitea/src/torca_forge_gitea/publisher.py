"""The ``gitea`` publisher: a forge for Gitea and Forgejo, run on the Bridge only (SPEC §12.2).

It is a forge the Bridge works through (a project's ``promote_via``): this class opens a pull
request, reads its commit statuses and merges it through the REST API (``api_url``, for example
``http://127.0.0.1:3000/api/v1``). It does not publish from a worker, so
:meth:`GiteaPublisher.publish` refuses.

The ``token`` and ``read_token`` secrets are only ever handed to git through an askpass helper and
to the forge as an ``Authorization: token`` header. Gitea and Forgejo take the token as the git
password with any user name, so git uses the askpass default, ``x-access-token``.

Credential failures (HTTP 401/403) raise :class:`~torca.plugins.PublisherAuthError` whose message
starts with :data:`torca.policy.PUBLISHER_AUTH_DETAIL`. No connection, 5xx and 429 raise
:class:`~torca.plugins.PublisherUnavailable`. Answers are read into the small models below; one
that does not fit is a :class:`~torca.plugins.PublisherError` naming the request and the field.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime
from typing import Any
from urllib.parse import quote, urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, field_validator

from torca.config.secrets import SecretError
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
    SecretResolver,
    SecretValue,
)
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.answers import Answer, parse, parse_list
from torca.publishers.github_limits import retry_after_s

__all__ = ["GiteaPublisher"]

#: Gitea has no draft flag: a title with this prefix is a draft and cannot be merged.
DRAFT_PREFIX = "WIP: "
_DRAFT_TITLE = re.compile(r"^\s*(wip:|\[wip\])", re.IGNORECASE)
_LABEL_COLOR = "#ededed"
_PAGE_SIZE = 50
_MAX_PAGES = 200
_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
# The commit status states of Gitea and Forgejo. Anything else counts as pending.
_RED = frozenset({"failure", "error", "warning"})
_GREEN = frozenset({"success", "skipped"})


def _auth_error(what: str) -> PublisherAuthError:
    return PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} {what}")


# ----------------------------------------------------------------------------- Gitea's answers


class _Ref(Answer):
    """The head or base of a pull request."""

    ref: str | None = None
    label: str | None = None
    sha: str | None = None
    repo_id: int | None = None


class _Pull(Answer):
    number: int | None = None
    html_url: str
    state: str | None = None
    merged: bool | None = None
    title: str | None = None
    mergeable: bool | None = None
    merge_commit_sha: str | None = None
    updated_at: datetime | None = None
    head: _Ref | None = None
    base: _Ref | None = None


class _Created(Answer):
    number: int
    html_url: str


class _Label(Answer):
    id: int
    name: str


class _Commit(Answer):
    id: str


class _Branch(Answer):
    commit: _Commit


class _Status(Answer):
    status: str | None = None
    state: str | None = None
    context: str | None = None
    target_url: str | None = None


class _Combined(Answer):
    state: str | None = None
    statuses: list[_Status] | None = None


class _User(Answer):
    login: str | None = None


class _Permissions(Answer):
    push: bool | None = None
    admin: bool | None = None


class _Repo(Answer):
    permissions: _Permissions | None = None
    default_branch: str | None = None


class GiteaPublisher:
    """A :class:`~torca.forges.Forge` for one Gitea or Forgejo server.

    ``token`` and ``read_token`` are secret references, resolved at the moment of use.
    ``read_token`` falls back to ``token``. ``api_url`` ends in ``/api/v1``.
    """

    PLUGIN_NAME = "gitea"

    class Config(BaseModel):
        """The keys of ``[publishers.<name>]`` that this plug-in validates."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        api_url: str

        @field_validator("api_url")
        @classmethod
        def _http_url(cls, value: str) -> str:
            parts = urlsplit(value)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise ValueError("must be an http or https URL")
            if "@" in parts.netloc or parts.query or parts.fragment:
                raise ValueError("must hold no credentials, query or fragment")
            return value

    def __init__(
        self,
        *,
        api_url: str,
        token: str = "",
        read_token: str = "",
        resolver: SecretResolver | None = None,
        client: httpx.Client | None = None,
        timeout_s: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.type = "gitea"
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
        """The write token for git over HTTPS (handed to git through the askpass helper)."""
        return self._write()

    # --------------------------------------------------------------------------------------- HTTP

    @staticmethod
    def _repo_path(repo: RepoRef) -> str:
        """``/repos/{o}/{r}``; the last two parts of the path, so a server sub-path works."""
        parts = [p for p in urlsplit(repo.url).path.split("/") if p]
        if len(parts) >= 2:
            owner, name = parts[-2], parts[-1].removesuffix(".git")
            if all(_NAME.fullmatch(p) and p.strip(".") for p in (owner, name)):
                return f"/repos/{owner}/{name}"
        raise PublisherError(f"cannot find owner and repository in {repo.url!r}")

    def _request(
        self,
        method: str,
        path: str,
        secret: SecretValue,
        *,
        params: dict[str, str] | None = None,
        json: Any = None,  # noqa: ANN401 - JSON body
        ok_statuses: Sequence[int] = (),
    ) -> httpx.Response:
        headers = {
            "Authorization": f"token {secret.get_secret_value()}",
            "Accept": "application/json",
            "User-Agent": "torca",
        }
        try:
            resp = self._client.request(
                method, self._api_url + path, headers=headers, params=params, json=json
            )
        except httpx.HTTPError as e:
            raise PublisherUnavailable(f"Gitea is unreachable: {type(e).__name__}") from e
        status = resp.status_code
        if 200 <= status < 300:
            return resp
        # Before ok_statuses: "not now" is never a refusal the caller reads as an answer.
        if status >= 500 or status == 429:
            raise PublisherUnavailable(
                f"Gitea answered {status} for {method} {path}: {_message(resp)}".rstrip(": "),
                retry_after_s(resp, self._clock()),
            )
        if status in ok_statuses:
            return resp
        if status in (401, 403):
            raise _auth_error(f"Gitea answered {status} for {method} {path}")
        raise PublisherError(f"Gitea answered {status} for {method} {path}: {_message(resp)}")

    def _pages(
        self, path: str, secret: SecretValue, params: dict[str, str] | None = None
    ) -> Iterator[object]:
        """The JSON of each page. The server may cap the page size, so the caller ends on an
        empty page."""
        for page in range(1, _MAX_PAGES + 1):
            query = {**(params or {}), "page": str(page), "limit": str(_PAGE_SIZE)}
            yield _json(self._request("GET", path, secret, params=query))
        raise PublisherError(f"Gitea lists more than {_MAX_PAGES} pages for {path}")

    def _list_pages[A: Answer](
        self,
        model: type[A],
        path: str,
        secret: SecretValue,
        params: dict[str, str] | None = None,
    ) -> Iterator[list[A]]:
        """Each page of a list endpoint read into ``model``, up to the first empty one."""
        for page in self._pages(path, secret, params):
            items = parse_list(model, page, f"Gitea GET {path}", PublisherError)
            if not items:
                return
            yield items

    # ------------------------------------------------------------------------------------ publish

    def publish(self, req: PublishRequest, **_: object) -> PublishResult:
        """Refused: this publisher runs on the Bridge only (torca repos, which pushed for it, was
        removed)."""
        raise PublisherError(
            'the "gitea" publisher does not publish from a worker: give the project a '
            'publisher with type = "github" and name this one in its promote_via'
        )

    def open_pull_request(self, req: PublishRequest) -> str:
        """Find the open pull request of ``req.branch`` or open it (draft, labels); no push."""
        secret = self._write()
        existing = self._open_pr(req.repo, req.branch, secret)
        if existing is not None:
            return existing.url
        base = self._repo_path(req.repo)
        title = req.title
        if req.draft and not _DRAFT_TITLE.match(title):
            title = DRAFT_PREFIX + title
        body = {"title": title, "head": req.branch, "base": req.base, "body": req.body_md}
        resp = self._request("POST", f"{base}/pulls", secret, json=body, ok_statuses=(409, 422))
        if resp.status_code in (409, 422):
            # Someone else opened it between our lookup and now: use that one.
            existing = self._open_pr(req.repo, req.branch, secret)
            if existing is None:
                raise PublisherError(f"Gitea refused the pull request: {_message(resp)}")
            return existing.url
        data = _parse(_Created, _json(resp), f"POST {base}/pulls")
        if req.labels:
            ids = self._label_ids(base, req.labels, secret)
            self._request(
                "POST", f"{base}/issues/{data.number}/labels", secret, json={"labels": ids}
            )
        return data.html_url

    def _label_ids(self, base: str, names: Sequence[str], secret: SecretValue) -> list[int]:
        """Gitea takes label ids; create the labels the repository does not have."""
        have: dict[str, int] = {}
        for page in self._list_pages(_Label, f"{base}/labels", secret):
            have.update({item.name: item.id for item in page})
        for name in names:
            if name not in have:
                body = {"name": name, "color": _LABEL_COLOR}
                resp = self._request("POST", f"{base}/labels", secret, json=body)
                have[name] = _parse(_Label, _json(resp), f"POST {base}/labels").id
        return [have[name] for name in names]

    # ----------------------------------------------------------------------------------- lookups

    def _list(
        self, repo: RepoRef, head: str, state: str, secret: SecretValue
    ) -> list[tuple[PullRequest, str]]:
        """The pull requests of branch ``head`` with their head commits, newest first.

        Gitea cannot filter the list by head, so every page is read.
        """
        found = []
        path = f"{self._repo_path(repo)}/pulls"
        for page in self._list_pages(_Pull, path, secret, {"state": state}):
            for item in page:
                if not _has_head(item, head):
                    continue
                if item.merged:
                    st: PullRequestState = "merged"
                elif item.state == "open":
                    st = "open"
                else:
                    st = "closed"
                pr = PullRequest(
                    url=item.html_url,
                    number=item.number,
                    head=head,
                    state=st,
                    updated_at=item.updated_at,
                )
                found.append((pr, (item.head.sha if item.head else None) or ""))
        return sorted(found, key=lambda f: -(f[0].number or 0))

    def _open_pr(self, repo: RepoRef, head: str, secret: SecretValue) -> PullRequest | None:
        found = self._list(repo, head, "open", secret)
        return found[0][0] if found else None

    def _best_pr(
        self, repo: RepoRef, head: str, secret: SecretValue
    ) -> tuple[PullRequest, str] | None:
        rank = {"open": 0, "merged": 1, "closed": 2}
        found = self._list(repo, head, "all", secret)
        return min(found, key=lambda f: rank[f[0].state]) if found else None

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        """The pull request of ``head``: the open one, else a merged one, else the latest closed."""
        best = self._best_pr(repo, head, self._read())
        return best[0] if best else None

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """``open``, ``merged``, ``closed`` (unmerged) or ``none``."""
        pr = self.find_pr(repo, head)
        return pr.state if pr else "none"

    # ------------------------------------------------------------------------------------- checks

    def _head_sha(self, repo: RepoRef, head: str, secret: SecretValue) -> str:
        """The commit of branch ``head``; a deleted branch's is taken from its pull request."""
        if _SHA.fullmatch(head):
            return head
        path = f"{self._repo_path(repo)}/branches/{quote(head)}"
        resp = self._request("GET", path, secret, ok_statuses=(404,))
        if resp.status_code != 404:
            return _parse(_Branch, _json(resp), f"GET {path}").commit.id
        best = self._best_pr(repo, head, secret)
        if best is None or not best[1]:
            raise PublisherError(f"branch {head!r} is not on the forge")
        return best[1]

    def check_status(self, repo: RepoRef, head: str) -> CheckStatus:
        """The combined commit status of ``head`` (a branch or a commit id).

        ``warning`` counts as red, as it is not a success.
        """
        secret = self._read()
        sha = self._head_sha(repo, head, secret)
        path = f"{self._repo_path(repo)}/commits/{sha}/status"
        combined: set[str] = set()
        statuses: list[_Status] = []
        # The server combines only the statuses of the page it returns, so read them all.
        for page in self._pages(path, secret):
            answer = _parse(_Combined, page, f"GET {path}")
            found = answer.statuses or []
            if not found:
                break
            statuses += found
            combined.add(answer.state or "")
        if not statuses:
            return CheckStatus(state="none")
        state: CheckState = "pending"
        if combined & _RED:
            state = "red"
        elif combined <= _GREEN:
            state = "green"
        failed = [s for s in statuses if _status_of(s) in _RED]
        failing: list[str] = []
        if state == "red":
            failing = sorted({s.context or "status" for s in failed}) or ["status"]
        urls = [s.target_url or "" for s in (failed or statuses)]
        url = next((u for u in urls if u.startswith(("http://", "https://"))), None)
        return CheckStatus(state=state, failing=failing, url=url)

    # -------------------------------------------------------------------------------------- merge

    def merge(self, repo: RepoRef, pr_url: str, method: MergeMethod) -> MergeResult:
        """Merge ``pr_url`` with ``merge``, ``squash`` or ``rebase``."""
        base = self._repo_path(repo)
        match = re.search(rf"{re.escape(base.removeprefix('/repos'))}/pulls/(\d+)/?$", pr_url, re.I)
        if not match:
            raise PublisherError(f"{pr_url!r} is not a pull request of {repo.url!r}")
        secret = self._write()
        path = f"{base}/pulls/{match.group(1)}"
        pr = _parse(_Pull, _json(self._request("GET", path, secret)), f"GET {path}")
        if pr.merged or pr.state != "open":
            return MergeResult(merged=False, reason="not_mergeable")
        resp = self._request(
            "POST",
            f"{path}/merge",
            secret,
            json={"Do": method},
            ok_statuses=(403, 405, 409, 422),
        )
        if resp.status_code < 300:
            # The merge answer holds no commit; the pull request names it once merged.
            merged = _parse(_Pull, _json(self._request("GET", path, secret)), f"GET {path}")
            if not merged.merge_commit_sha:
                raise PublisherError(
                    f"Gitea merged {pr_url} but GET {path} names no merge_commit_sha"
                )
            return MergeResult(merged=True, sha=merged.merge_commit_sha, reason="ok")
        return MergeResult(merged=False, reason=self._refusal(resp, path, secret))

    def _refusal(self, resp: httpx.Response, path: str, secret: SecretValue) -> MergeReason:
        if resp.status_code == 403:
            return "denied"
        if resp.status_code == 409:
            return "conflict"
        if resp.status_code == 422:
            return "not_mergeable"
        # 405 covers many refusals: tell them apart by the message and the pull request.
        message = _message(resp).lower()
        if "status check" in message:
            return "checks"
        if "not allowed to merge" in message:
            return "denied"
        pr = _parse(_Pull, _json(self._request("GET", path, secret)), f"GET {path}")
        if pr.merged or pr.state != "open":
            return "not_mergeable"
        if _DRAFT_TITLE.match(pr.title or ""):
            return "not_mergeable"
        return "conflict" if pr.mergeable is False else "not_mergeable"

    # ------------------------------------------------------------------------------ the repository

    def default_branch(self, repo: RepoRef) -> str | None:
        """The default branch of ``repo``, read with the read token
        (:class:`~torca.plugins.RepoReader`)."""
        path = self._repo_path(repo)
        resp = self._request("GET", path, self._read(), ok_statuses=(403, 404))
        if resp.status_code == 404:
            raise RepoNotReachable("Gitea answered 404: not found, or not allowed to see it")
        if resp.status_code == 403:
            raise RepoNotReachable("Gitea answered 403: the token is not allowed on it")
        return _parse(_Repo, _json(resp), f"GET {path}").default_branch or None

    # ------------------------------------------------------------------------------- healthcheck

    def healthcheck(self, repo: RepoRef | None = None) -> CheckResult:
        """Token valid; with ``repo``, push permission too, and a warning if it has ``admin``."""
        try:
            secret = self._write()
            login = _parse(_User, _json(self._request("GET", "/user", secret)), "GET /user").login
            if repo is None:
                return CheckResult(ok=True, detail=f"token is valid ({login})")
            path = self._repo_path(repo)
            answer = _parse(_Repo, _json(self._request("GET", path, secret)), f"GET {path}")
        except PublisherError as e:
            return CheckResult(ok=False, detail=str(e))
        perms = answer.permissions or _Permissions()
        slug = path.removeprefix("/repos/")
        if not (perms.push or perms.admin):
            return CheckResult(ok=False, detail=f"the token cannot push to {slug}")
        if perms.admin:
            return CheckResult(
                ok=True,
                detail=f"warning: the token's user has admin rights on {slug}; "
                "use a user with write access only",
            )
        return CheckResult(ok=True, detail=f"token can push to {slug}")


def _has_head(item: _Pull, branch: str) -> bool:
    """True when the pull request's head is ``branch`` of the repository itself (not of a fork).

    After the branch is deleted, ``head.ref`` reads ``refs/pull/<n>/head`` and only ``head.label``
    still names it.
    """
    head = item.head or _Ref()
    if branch not in (head.ref, head.label):
        return False
    theirs, ours = head.repo_id, (item.base or _Ref()).repo_id
    return not (theirs and ours and theirs > 0 and theirs != ours)


def _status_of(status: _Status) -> str:
    # The state of one status is ``status``; the combined one is ``state``.
    return status.status or status.state or ""


def _parse[A: Answer](model: type[A], data: object, what: str) -> A:
    return parse(model, data, f"Gitea {what}", PublisherError)


def _json(resp: httpx.Response) -> object:
    try:
        return resp.json()
    except ValueError as e:
        raise PublisherError(
            f"Gitea answered {resp.status_code} without JSON; check that api_url ends in /api/v1"
        ) from e


def _message(resp: httpx.Response) -> str:
    try:
        data = resp.json()
    except ValueError:
        return resp.text[:200]
    if isinstance(data, dict):
        return str(data.get("message", ""))[:200]
    return str(data)[:200]
