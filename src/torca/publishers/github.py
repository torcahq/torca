"""The ``github`` publisher, host side (SPEC §5.3, §10.2; R31 F15, F19).

A worker pushes the run branch through :meth:`Workspace.push` (so the push rules apply) and then
finds or opens the pull request through the GitHub REST API. The token is repo-scoped, comes from
the ``file:`` (or ``env:``) secret named in ``[publishers.<name>] token`` and is only ever handed to
git through the workspace's askpass helper and to GitHub as an ``Authorization`` header. The Bridge
uses the same class with ``read_token`` for :meth:`find_pr` and :meth:`pr_state`.

It is a full :class:`~torca.forges.Forge`: :meth:`check_status` and :meth:`merge` too.

Credential failures (HTTP 401/403, or git refusing the token) raise
:class:`~torca.plugins.PublisherAuthError` whose message starts with
:data:`torca.policy.PUBLISHER_AUTH_DETAIL`, so the job flow can copy it into ``JobResult.detail``.
"Not now" (a used-up or secondary rate limit, 5xx, no connection; :mod:`.github_limits`) raises
:class:`~torca.plugins.PublisherUnavailable` with the time GitHub named, whatever the call.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Literal, TypeVar
from urllib.parse import quote, urlsplit

import httpx
from pydantic import BaseModel, ConfigDict

from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.forges import (
    MESSAGE_MAX,
    TITLE_MAX,
    BranchDelete,
    CheckState,
    CheckStatus,
    GuardedMerge,
    GuardedMergeOutcome,
    MergedPull,
    MergeMethod,
    MergeReason,
    MergeResult,
    PullCommits,
    PullFiles,
    Retarget,
    in_prefix,
    merge_refusal,
    never_merge_into,
    outside_text,
)
from torca.host.workspace import (
    DEFAULT_DENY_GLOBS,
    GitError,
    PushRefused,
    TransientGitError,
    WorkspaceError,
)
from torca.plugins import (
    CheckResult,
    Landed,
    MergeCheck,
    OpenPulls,
    PublisherAuthError,
    PublisherError,
    PublisherUnavailable,
    PublishRequest,
    PublishResult,
    PullRequest,
    PullRequestState,
    WorkflowPushRefused,
)
from torca.policy import PUBLISHER_AUTH_DETAIL
from torca.publishers.github_app import GithubApp, shared_app
from torca.publishers.github_limits import SECONDARY_WAIT_S, unavailable
from torca.publishers.github_limits import message as _message
from torca.publishers.github_models import (
    BranchProtection,
    ChangedFile,
    CheckRun,
    CheckRunsPage,
    CommitRef,
    CommitStatus,
    CompareAnswer,
    ContentsAnswer,
    MergeAnswer,
    Page,
    PullDetail,
    PullNumber,
    PullSummary,
    RefAnswer,
    RepoAnswer,
    StatusPage,
    read,
    read_list,
)
from torca.publishers.github_snapshot import (
    WRITE_GAP_S,
    Limits,
    read_open_pulls,
    read_pull_commits,
    shared_limits,
    usage,
)

if TYPE_CHECKING:
    from torca.config.schema import PublisherConfig
    from torca.host.workspace import Workspace
    from torca.publishers.bridge_tokens import BridgeTokens

__all__ = ["GithubPublisher", "origin_auth"]

DEFAULT_API_URL = "https://api.github.com"
API_VERSION = "2022-11-28"
_AUTH_GIT = re.compile(
    r"authentication failed|could not read (username|password)|permission denied"
    r"|\b(401|403)\b|invalid credentials|requested url returned error: 40[13]",
    re.IGNORECASE,
)
# GitHub's wording: "refusing to allow a Personal Access Token to create or update workflow
# `.github/workflows/ci.yml` without `workflow` scope" (GitHub Apps: "`workflows` permission").
_WORKFLOW_REFUSED = re.compile(
    r"refusing to allow [^\n]*?\bworkflow\b[^\n]*?\b(scope|permission)\b", re.IGNORECASE
)
_WORKFLOW_PATH = re.compile(r"\.github/workflows/[^\s`'\")]+")
WORKFLOW_DIR = ".github/workflows/"
_REPOS_PATH = re.compile(r"/repos/([^/]+)/")
_SLUG = re.compile(r"/?([^/\s]+)/([^/\s]+?)(?:\.git)?/?")
PULL_FILES_PAGES = 30
"""Pages of 100 of ``GET /pulls/<n>/files``: GitHub lists at most 3,000 files."""
LANDED_MAX_FILES = 30
_PULL_NUMBER = re.compile(r"/pull/(\d+)/?$")
# How GitHub words a 405 from a rule of the base branch (protection or a ruleset).
_BRANCH_RULE = re.compile(
    r"rule violation|protected branch|review|status check|required|signed|linear history",
    re.IGNORECASE,
)
# Check run conclusions that do not fail a required check on GitHub; all others do.
_P = TypeVar("_P", bound=Page)
_Item = TypeVar("_Item")
_PASSING = frozenset({"success", "neutral", "skipped"})
_SEVERITY: dict[CheckState, int] = {"green": 0, "pending": 1, "red": 2}


def origin_auth(
    publisher: PublisherConfig | None, repo: RepoRef, resolver: SecretResolver | None = None
) -> SecretValue | None:
    """The token with which the Bridge fetches ``repo`` from origin, for its ``promote_via``
    ``publisher``: with ``auth = "app"`` an installation token scoped to the repository, else
    the ``read_token`` (or ``token``). None when there is no publisher or no token, which leaves
    git to the Bridge user's own set-up."""
    if publisher is None:
        return None
    if publisher.auth == "app":
        app = shared_app(
            publisher.app_id or 0,  # the schema requires it with auth = "app"
            publisher.private_key,
            (publisher.api_url or DEFAULT_API_URL).rstrip("/"),
        )
        return app.token(*GithubPublisher._owner_repo(repo))
    ref = publisher.read_token or publisher.token
    return (resolver or SecretResolver()).resolve(ref) if ref else None


def _auth_error(what: str) -> PublisherAuthError:
    return PublisherAuthError(f"{PUBLISHER_AUTH_DETAIL} {what}")


class GithubPublisher:
    """Pushes the result branch and opens pull requests on GitHub.

    ``token`` and ``read_token`` are secret references (``file:`` or ``env:``), resolved at the
    moment of use. ``read_token`` falls back to ``token``. ``api_url`` is for GitHub Enterprise.
    ``workflow_push`` says that ``token`` may change CI workflow files; without it a result that
    does so is not pushed.

    With ``app_id`` and ``private_key`` (a secret reference to the app's PEM key), or ``app``,
    every call uses an installation token of the GitHub App scoped to the one repository
    (:mod:`torca.publishers.github_app`) and ``token`` and ``read_token`` are not used.

    With ``lease`` (a worker whose job says ``publish.credentials = "bridge"``) every token is
    borrowed from the Bridge for the one repository (:mod:`torca.publishers.bridge_tokens`), and
    :attr:`context_auth` gives the token of each context repository on the same GitHub.
    """

    PLUGIN_NAME = "github"

    class Config(BaseModel):
        """The plug-in's own keys of ``[publishers.<name>]`` (``docs/forges.md``)."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        required_checks: list[str] | Literal["branch_protection"] = "branch_protection"
        """The checks :meth:`GithubPublisher.check_status` judges by."""

    def __init__(
        self,
        *,
        token: str = "",
        read_token: str = "",
        api_url: str = DEFAULT_API_URL,
        resolver: SecretResolver | None = None,
        client: httpx.Client | None = None,
        timeout_s: float = 30.0,
        workflow_push: bool = False,
        app_id: int | None = None,
        private_key: str = "",
        app: GithubApp | None = None,
        config: Config | None = None,
        lease: BridgeTokens | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.type = "github"
        self._token_ref = token
        self._read_ref = read_token or token
        self._api_url = api_url.rstrip("/")
        self._resolver = resolver or SecretResolver()
        self._client = client or httpx.Client(timeout=timeout_s)
        self._workflow_push = workflow_push
        if app is None and app_id is not None:
            app = shared_app(app_id, private_key, self._api_url)
        self._app = app
        self._lease = lease
        self._required_checks = (config or GithubPublisher.Config()).required_checks
        self._clock = clock
        self._sleep = sleep
        self._who = "lease" if lease else f"app:{app.app_id}" if app else self._read_ref
        """Whose limit the calls count against (never a token)."""
        self._pushed: dict[str, str] = {}
        """Ref -> commit this instance pushed, so that a publish tried again does not push it
        again."""
        self.context_auth: Callable[[str], SecretValue | None] | None = (
            self._lent_context_token if lease is not None else None
        )
        """With ``lease``: the token for one context repository URL (None off this GitHub);
        else None, and context repositories get the job's token as before."""

    # ------------------------------------------------------------------------------------ secrets

    def _secret(self, ref: str, what: str) -> SecretValue:
        if not ref:
            raise _auth_error(f"no {what} is configured for this publisher")
        try:
            return self._resolver.resolve(ref)
        except SecretError as e:
            raise _auth_error(f"cannot resolve {what}: {e}") from e

    def _write_secret(self, repo: RepoRef) -> SecretValue:
        if self._lease is not None:
            return self._lease.token(repo.url)
        if self._app is not None:
            return self._app.token(*self._owner_repo(repo))
        return self._secret(self._token_ref, "token")

    def _read_secret(self, repo: RepoRef) -> SecretValue:
        if self._lease is not None:
            return self._lease.token(repo.url)
        if self._app is not None:
            return self._app.token(*self._owner_repo(repo))
        return self._secret(self._read_ref, "read_token")

    def _lent_context_token(self, url: str) -> SecretValue | None:
        if self._lease is None or urlsplit(url).hostname != urlsplit(self._web_url()).hostname:
            return None  # not on this GitHub: public, SSH or another forge; no token is sent
        return self._lease.token(url)

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        """The write token for git over HTTPS (handed to git through the askpass helper)."""
        return self._write_secret(repo)

    # --------------------------------------------------------------------------------------- HTTP

    @staticmethod
    def _owner_repo(repo: RepoRef) -> tuple[str, str]:
        path = urlsplit(repo.url).path
        m = _SLUG.fullmatch(path)
        if not m:
            raise PublisherError(f"cannot find owner and repository in {repo.url!r}")
        return m.group(1), m.group(2)

    def _limits(self, owner: str) -> Limits:
        """What is known of the limit; an app (or a lease of one) has a limit per owner."""
        per_owner = self._app is not None or self._lease is not None
        return shared_limits(self._api_url, self._who, owner if per_owner else "")

    def _request(
        self,
        method: str,
        path: str,
        secret: SecretValue,
        *,
        params: dict[str, str] | None = None,
        json: object = None,
        ok_statuses: Sequence[int] = (),
    ) -> httpx.Response:
        headers = {
            "Authorization": f"Bearer {secret.get_secret_value()}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "User-Agent": "torca",
        }
        try:
            resp = self._client.request(
                method, self._api_url + path, headers=headers, params=params, json=json
            )
        except httpx.HTTPError as e:
            raise PublisherUnavailable(f"GitHub is unreachable: {type(e).__name__}") from e
        found = _REPOS_PATH.match(path)
        self._limits(found.group(1) if found else "").seen(resp)
        status = resp.status_code
        if status < 300:
            return resp
        # Before ok_statuses: a used-up limit is never a refusal the caller reads as an answer.
        not_now = unavailable(resp, f"{method} {path}", self._clock())
        if not_now is not None:
            raise not_now
        if status in ok_statuses:
            return resp
        if status in (401, 403):
            raise _auth_error(f"GitHub answered {status} for {method} {path}")
        raise PublisherError(f"GitHub answered {status} for {method} {path}: {_message(resp)}")

    # ------------------------------------------------------------------------------------ publish

    def publish(
        self,
        req: PublishRequest,
        *,
        workspace: Workspace | None = None,
        fence: Callable[[], bool] = lambda: True,
        branch_prefix: str = "torca",
        deny_globs: Sequence[str] = DEFAULT_DENY_GLOBS,
    ) -> PublishResult:
        """Push the result branch, then find or open the pull request (idempotent per head).

        With ``req.push_to`` the result is fast-forwarded onto that branch and no pull request is
        opened; the existing one, if any, is reported. The push rules (F19) are checked before
        any HTTP call. A commit this instance already pushed to the ref is not pushed again (a
        publish tried again after :class:`PublisherUnavailable`); a network error of the push is
        :class:`PublisherUnavailable` too. A result that changes workflow files raises
        :class:`WorkflowPushRefused`: before the push without ``workflow_push``, else when GitHub
        refuses it.
        """
        if workspace is None:
            raise PublisherError("publish() needs the job's workspace")
        ref = req.push_to or req.branch
        workspace.check_push_ref(
            ref, branch_prefix=branch_prefix, push_to=req.push_to, base_branch=req.base
        )
        workflows = _workflow_changes(workspace)
        if workflows and not self._workflow_push:
            raise WorkflowPushRefused(workflows)
        secret = self._write_secret(req.repo)
        head = workspace.head()
        try:
            if self._pushed.get(ref) == head:
                commit = head  # pushed by an earlier try of this publish: not again
            else:
                commit = workspace.push(
                    ref,
                    secret,
                    fence=fence,
                    branch_prefix=branch_prefix,
                    push_to=req.push_to,
                    base_branch=req.base,
                    deny_globs=deny_globs,
                )
                self._pushed[ref] = commit
        except TransientGitError as e:
            raise PublisherUnavailable(f"GitHub is unreachable for git: {e}") from e
        except PushRefused as e:
            _check_workflow_refusal(e, workflows)
            if _AUTH_GIT.search(str(e)):
                raise _auth_error("git push was refused for the token") from e
            raise
        except GitError as e:
            _check_workflow_refusal(e, workflows)
            if _AUTH_GIT.search(str(e)):
                raise _auth_error("git did not accept the token") from e
            raise
        if req.push_to is not None or not req.open_pr:
            existing = self.find_pr(req.repo, ref, _secret=secret)
            return PublishResult(
                branch=ref, commit=commit, pr_url=existing.url if existing else None
            )
        pr_url = self._ensure_pr(req, secret)
        return PublishResult(branch=ref, commit=commit, pr_url=pr_url)

    def open_pull_request(self, req: PublishRequest) -> str:
        """Find the open pull request of ``req.branch`` or open it (draft, labels); no push.

        For a branch that is already on GitHub (the Bridge's promote pushes it first).
        """
        secret = self._write_secret(req.repo)
        return self._ensure_pr(req, secret)

    def _ensure_pr(self, req: PublishRequest, secret: SecretValue) -> str:
        existing = self._open_pr(req.repo, req.branch, secret)
        if existing is None:
            owner, name = self._owner_repo(req.repo)
            body = {
                "title": req.title,
                "head": req.branch,
                "base": req.base,
                "body": req.body_md,
                "draft": req.draft,
            }
            resp = self._request(
                "POST", f"/repos/{owner}/{name}/pulls", secret, json=body, ok_statuses=(422,)
            )
            if resp.status_code == 422:
                # Someone else opened it between our lookup and now: use that one.
                existing = self._open_pr(req.repo, req.branch, secret)
                if existing is None:
                    raise PublisherError(f"GitHub refused the pull request: {_message(resp)}")
                return existing.url
            data = read(resp, PullSummary)
            url = data.html_url
            if req.labels:
                self._request(
                    "POST",
                    f"/repos/{owner}/{name}/issues/{data.number}/labels",
                    secret,
                    json={"labels": list(req.labels)},
                )
            return url
        return existing.url

    # ----------------------------------------------------------------------------------- lookups

    def _list(self, repo: RepoRef, head: str, state: str, secret: SecretValue) -> list[PullRequest]:
        owner, name = self._owner_repo(repo)
        resp = self._request(
            "GET",
            f"/repos/{owner}/{name}/pulls",
            secret,
            params={"head": f"{owner}:{head}", "state": state, "per_page": "30"},
        )
        found = []
        for item in read_list(resp, PullSummary):
            if (item.head.ref if item.head else None) != head:
                continue
            if item.merged_at:
                st: PullRequestState = "merged"
            elif item.state == "open":
                st = "open"
            else:
                st = "closed"
            found.append(
                PullRequest(
                    url=item.html_url,
                    number=item.number,
                    head=head,
                    state=st,
                    updated_at=item.updated_at,
                )
            )
        return found

    def _open_pr(self, repo: RepoRef, head: str, secret: SecretValue) -> PullRequest | None:
        found = self._list(repo, head, "open", secret)
        return found[0] if found else None

    def find_pr(
        self, repo: RepoRef, head: str, *, _secret: SecretValue | None = None
    ) -> PullRequest | None:
        """The pull request of ``head``: the open one, else a merged one, else the latest closed."""
        secret = _secret or self._read_secret(repo)
        found = self._list(repo, head, "all", secret)
        if not found:
            return None
        rank = {"open": 0, "merged": 1, "closed": 2}
        return min(found, key=lambda p: rank[p.state])

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """``open``, ``merged`` (any merge method), ``closed`` (unmerged) or ``none`` (F15)."""
        pr = self.find_pr(repo, head)
        return pr.state if pr else "none"

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        """Every open pull request of ``repo`` in one read (:mod:`.github_snapshot`)."""
        owner, name = self._owner_repo(repo)
        args = (self._client, self._api_url, self._read_secret(repo), owner, name)
        return read_open_pulls(*args, self._limits(owner), self._clock())

    def calls_made(self) -> tuple[int, str]:
        """Calls this publisher's token made so far in this process, and what is left."""
        return usage(self._api_url, self._who, self._clock())

    # ----------------------------------------------------------------------------------- checks

    def check_status(self, repo: RepoRef, head: str) -> CheckStatus:
        """Check runs and commit statuses of ``head`` (read token), judged by the required checks.

        With required names only those count, and one that has not reported is ``pending``.
        Without any, every check counts and a commit without checks is ``none``.
        """
        secret = self._read_secret(repo)
        owner, name = self._owner_repo(repo)
        root = f"/repos/{owner}/{name}"
        # The combined status names the commit, so both reads are of the same one.
        sha, statuses = self._paged(
            f"{root}/commits/{quote(head, safe='/')}/status",
            secret,
            StatusPage,
            lambda page: page.statuses,
        )
        _, runs = self._paged(
            f"{root}/commits/{sha or head}/check-runs",
            secret,
            CheckRunsPage,
            lambda p: p.check_runs,
        )
        seen: dict[str, CheckState] = {}
        reported = [(s.context, _status_state(s)) for s in statuses]
        reported += [(r.name, _run_state(r)) for r in runs]
        for check, state in reported:
            # One name may be reported more than once: the worst one counts.
            if _SEVERITY[state] >= _SEVERITY[seen.get(check, "green")]:
                seen[check] = state
        required, detail = self._required(repo, root, secret)
        if required:
            seen = {check: seen.get(check, "pending") for check in required}
        failing = sorted(check for check, state in seen.items() if state == "red")
        overall: CheckState = "none"
        if seen:
            overall = max(seen.values(), key=_SEVERITY.__getitem__)
        url = f"{self._web_url()}/{owner}/{name}/commit/{sha}/checks" if sha else None
        return CheckStatus(state=overall, failing=failing, url=url, detail=detail)

    def _required(self, repo: RepoRef, root: str, secret: SecretValue) -> tuple[list[str], str]:
        """The required check names (empty: all checks count) and how they were found."""
        if self._required_checks != "branch_protection":
            if not self._required_checks:
                return [], "required_checks is empty: all checks count"
            return list(self._required_checks), "required checks from required_checks"
        base = repo.base_branch
        path = f"{root}/branches/{quote(base, safe='')}/protection/required_status_checks"
        resp = self._request("GET", path, secret, ok_statuses=(403, 404))
        if resp.status_code in (403, 404):  # a rate limit raised PublisherUnavailable already
            return [], (
                f"cannot read the branch protection of {base} (HTTP {resp.status_code}): "
                "all checks count"
            )
        data = read(resp, BranchProtection)
        names = list(data.contexts or [])
        names += [c.context for c in data.checks or []]
        if not names:
            return [], f"the branch protection of {base} requires no checks: all checks count"
        return list(dict.fromkeys(names)), f"required checks from the branch protection of {base}"

    def _paged(
        self,
        path: str,
        secret: SecretValue,
        model: type[_P],
        items: Callable[[_P], Sequence[_Item] | None],
    ) -> tuple[str | None, list[_Item]]:
        """Every item of a list, over all pages, and the ``sha`` of the first page."""
        found: list[_Item] = []
        sha: str | None = None
        page = 1
        while True:
            params = {"per_page": "100", "page": str(page)}
            data = read(self._request("GET", path, secret, params=params), model)
            sha = sha or data.sha
            chunk = items(data) or []
            found += chunk
            if not chunk or len(found) >= (data.total_count or 0):
                return sha, found
            page += 1

    def _web_url(self) -> str:
        if self._api_url == DEFAULT_API_URL:
            return "https://github.com"
        return self._api_url.removesuffix("/api/v3")

    # ------------------------------------------------------------------------------------ merge

    def merge(self, repo: RepoRef, pr_url: str, method: MergeMethod) -> MergeResult:
        """Merge the pull request ``pr_url`` of ``repo`` with the write token.

        A refusal is a result, not an error: ``denied`` (403), ``conflict`` (409, or 405 for a
        pull request that conflicts), ``checks`` (405 naming a status check) and
        ``not_mergeable`` (any other 405: closed, merged, draft, method not allowed, ...).
        """
        owner, name = self._owner_repo(repo)
        found = _PULL_NUMBER.search(pr_url)
        wanted = f"/{owner}/{name}/pull/".casefold()
        if found is None or wanted not in pr_url.casefold():
            raise PublisherError(f"{pr_url!r} is not a pull request of {owner}/{name}")
        secret = self._write_secret(repo)
        path = f"/repos/{owner}/{name}/pulls/{found.group(1)}"
        resp = self._request(
            "PUT",
            f"{path}/merge",
            secret,
            json={"merge_method": method},
            ok_statuses=(403, 405, 409),
        )
        status = resp.status_code
        if status < 300:
            return MergeResult(merged=True, sha=read(resp, MergeAnswer).sha, reason="ok")
        reason: MergeReason
        if status == 403:  # a rate limit raised PublisherUnavailable already: never "denied"
            reason = "denied"
        elif status == 409:
            reason = "conflict"
        else:
            # GitHub answers 405 for a conflicting pull request too: ask which it is.
            data = read(self._request("GET", path, secret), PullDetail)
            if data.state == "open" and (
                data.mergeable is False or data.mergeable_state == "dirty"
            ):
                reason = "conflict"
            elif "status check" in _message(resp).lower():
                reason = "checks"
            else:
                reason = "not_mergeable"
        return MergeResult(merged=False, reason=reason)

    def _pull_path(self, repo: RepoRef, pr_url: str) -> tuple[str, str]:
        """``(owner, /repos/<o>/<r>/pulls/<n>)`` of ``pr_url``, which must be of ``repo``."""
        owner, name = self._owner_repo(repo)
        found = _PULL_NUMBER.search(pr_url)
        wanted = f"/{owner}/{name}/pull/".casefold()
        if found is None or wanted not in pr_url.casefold():
            raise PublisherError(f"{pr_url!r} is not a pull request of {owner}/{name}")
        return owner, f"/repos/{owner}/{name}/pulls/{found.group(1)}"

    def _write(
        self,
        owner: str,
        method: str,
        path: str,
        secret: SecretValue,
        *,
        json: object = None,
        ok_statuses: Sequence[int] = (),
    ) -> httpx.Response:
        """One write: one at a time per credential, :data:`WRITE_GAP_S` apart. After an answer
        that names a time to wait (``retry-after``, a used-up limit) every write raises
        :class:`PublisherUnavailable` without a call until that time: the round ends there."""
        limits = self._limits(owner)
        with limits.write_lock:
            now = self._clock()
            if limits.writes_blocked_until > now:
                raise PublisherUnavailable(
                    "GitHub asked to wait before the next write",
                    limits.writes_blocked_until - now,
                )
            gap = limits.last_write + WRITE_GAP_S - now
            if gap > 0:
                self._sleep(gap)
            try:
                return self._request(method, path, secret, json=json, ok_statuses=ok_statuses)
            except PublisherUnavailable as exc:
                if exc.retry_after_s is not None or "rate limit" in str(exc).lower():
                    wait = exc.retry_after_s if exc.retry_after_s is not None else SECONDARY_WAIT_S
                    limits.writes_blocked_until = self._clock() + wait
                raise
            finally:
                limits.last_write = self._clock()

    def merge_at(
        self,
        repo: RepoRef,
        pr_url: str,
        *,
        base: str,
        expected_head: str,
        method: MergeMethod,
        title: str,
        message: str = "",
        never: Sequence[str] = (),
    ) -> GuardedMerge:
        """Merge ``pr_url`` into ``base`` only while its head is ``expected_head`` (write
        credential: the token, or the app's installation token).

        One ``GET /pulls/<n>`` first: a base that is not ``base``, a head that moved, a pull
        request already merged or closed is answered from it without a write. Then ``PUT
        /pulls/<n>/merge`` with ``sha`` = ``expected_head``, ``commit_title`` and
        ``commit_message``. GitHub: ``sha`` is the "SHA that pull request head must match to
        allow merge", answered with "409 Conflict if sha was provided and pull request head did
        not match"; 405 "if merge cannot be performed" (a conflict, a rule of the base branch, a
        draft); 403 when the credential may not; 422 for a failed validation. An app without the
        ``workflows`` permission may not merge a change of ``.github/workflows/``, whatever the
        status: ``workflow_refused``.
        """
        # The lane's base itself first: a protected branch is refused before any call.
        refusal = merge_refusal(base, base, never) if expected_head else "no checked head commit"
        if refusal is not None:
            return GuardedMerge(outcome="refused", detail=refusal)
        owner, path = self._pull_path(repo, pr_url)
        secret = self._write_secret(repo)
        data = read(self._request("GET", path, secret), PullDetail)
        seen_base = (data.base.ref if data.base else None) or ""
        seen_head = (data.head.sha if data.head else None) or ""
        if data.merged or data.merged_at:
            return GuardedMerge(outcome="already_merged", sha=data.merge_commit_sha or None)
        if data.state != "open":
            return GuardedMerge(outcome="closed")
        refusal = merge_refusal(seen_base, base, never)
        if refusal is not None:
            return GuardedMerge(outcome="refused", detail=refusal)
        if seen_head != expected_head:
            return GuardedMerge(outcome="head_moved", head=seen_head or None)
        if data.draft:
            return GuardedMerge(outcome="not_mergeable", detail="it is a draft")
        body = {
            "merge_method": method,
            "sha": expected_head,
            "commit_title": outside_text(title, TITLE_MAX) or f"Merge pull request {pr_url}",
            "commit_message": outside_text(message, MESSAGE_MAX, one_line=False),
        }
        resp = self._write(
            owner, "PUT", f"{path}/merge", secret, json=body, ok_statuses=(403, 405, 409, 422)
        )
        status = resp.status_code
        if status < 300:
            return GuardedMerge(outcome="merged", sha=read(resp, MergeAnswer).sha)
        said = outside_text(_message(resp), 300)
        outcome: GuardedMergeOutcome
        if _WORKFLOW_REFUSED.search(_message(resp)):
            return GuardedMerge(
                outcome="workflow_refused",
                detail="it changes workflow files and the Bridge's credential has no right on"
                f" workflows: merge it by hand. GitHub: {said}",
            )
        if status == 409:
            outcome = "head_moved"
        elif status == 403:  # a rate limit raised PublisherUnavailable already: never "denied"
            outcome = "denied"
        elif status == 405 and (
            "conflict" in said.lower() or data.mergeable is False or data.mergeable_state == "dirty"
        ):
            outcome = "conflict"
        elif status == 405 and _BRANCH_RULE.search(said):
            outcome = "branch_rule"
        elif "already merged" in said.lower():
            outcome = "already_merged"
        else:
            outcome = "not_mergeable"
        return GuardedMerge(outcome=outcome, detail=said)

    def merged_pull(self, repo: RepoRef, pr_url: str) -> MergedPull | None:
        """One ``GET /pulls/<n>`` (read token): ``merge_commit_sha`` and the base of a merged pull
        request. For an open one GitHub fills ``merge_commit_sha`` with a test merge: that is None
        here."""
        _owner, path = self._pull_path(repo, pr_url)
        data = read(self._request("GET", path, self._read_secret(repo)), PullDetail)
        base = data.base.ref if data.base else None
        if not (data.merged or data.merged_at) or not base or not data.merge_commit_sha:
            return None
        return MergedPull(base=base, sha=data.merge_commit_sha)

    def pull_files(self, repo: RepoRef, pr_url: str) -> PullFiles:
        """The changed files of an open pull request (read token): ``GET /pulls/<n>/files``, 100
        per page until a short page, then ``GET /pulls/<n>`` for its head and the number of
        changed files. ``1 + ceil((files + 1) / 100)`` calls, at most 31.

        The list is read first: a head or a base that changes meanwhile shows in the second
        read, so the caller, which compares both with what it judged, never takes the files of
        one for the other. Fewer files than ``changed_files`` (GitHub stops at
        3,000) is ``complete = False``."""
        _owner, path = self._pull_path(repo, pr_url)
        secret = self._read_secret(repo)
        paths: list[str] = []
        listed = 0
        for page in range(1, PULL_FILES_PAGES + 1):
            params = {"per_page": "100", "page": str(page)}
            chunk = read_list(
                self._request("GET", f"{path}/files", secret, params=params), ChangedFile
            )
            for entry in chunk:
                if entry.previous_filename:
                    paths.append(entry.previous_filename)
                paths.append(entry.filename)
            listed += len(chunk)
            if len(chunk) < 100:
                break
        pr = read(self._request("GET", path, secret), PullDetail)
        head = pr.head.sha if pr.head else None
        base = pr.base.ref if pr.base else None
        if not head or not base or pr.changed_files is None:
            raise PublisherError(
                f"GitHub's answer to GET {path} does not fit: head.sha, base.ref or changed_files "
                "(missing)"
            )
        return PullFiles(
            head_sha=head,
            base=base,
            paths=list(dict.fromkeys(paths)),
            complete=listed >= pr.changed_files,
        )

    def pull_commits(self, repo: RepoRef, pr_url: str) -> PullCommits:
        """The author and committer e-mails of an open pull request's commits (read token): one
        GraphQL query of 1 point, at most 100 commits (:func:`.github_snapshot.read_pull_commits`).
        Asked only for a merger project with ``allowed_emails`` and no torca repos entry."""
        owner, path = self._pull_path(repo, pr_url)
        _owner, name = self._owner_repo(repo)
        number = int(path.rsplit("/", 1)[1])
        args = (self._client, self._api_url, self._read_secret(repo), owner, name, number)
        return read_pull_commits(*args, self._limits(owner), self._clock())

    def contains(self, repo: RepoRef, sha: str, commit: str) -> bool:
        """``GET /compare/<sha>...<commit>``: ``behind`` or ``identical`` means that ``sha`` has
        ``commit``. 404: one of them is not in the repository (any more), so it does not."""
        if sha == commit:
            return True
        owner, name = self._owner_repo(repo)
        path = f"/repos/{owner}/{name}/compare/{quote(sha, safe='')}...{quote(commit, safe='')}"
        resp = self._request("GET", path, self._read_secret(repo), ok_statuses=(404,))
        if resp.status_code == 404:
            return False
        status = read(resp, CompareAnswer).status
        if status not in ("ahead", "behind", "diverged", "identical"):
            raise PublisherError(f"GitHub did not compare two commits of {owner}/{name}")
        return status in ("behind", "identical")

    def retarget(self, repo: RepoRef, pr_url: str, base: str) -> Retarget:
        """``PATCH /pulls/<n>`` with ``base`` (write credential); an open pull request only.
        GitHub: the base "should be an existing branch on the current repository"."""
        owner, path = self._pull_path(repo, pr_url)
        secret = self._write_secret(repo)
        data = read(self._request("GET", path, secret), PullDetail)
        if data.state != "open":
            return Retarget(outcome="not_open")
        if (data.base.ref if data.base else None) == base:
            return Retarget(outcome="unchanged")
        resp = self._write(
            owner, "PATCH", path, secret, json={"base": base}, ok_statuses=(403, 422)
        )
        said = outside_text(_message(resp), 300) if resp.status_code >= 300 else ""
        if resp.status_code == 403:
            return Retarget(outcome="denied", detail=said)
        if resp.status_code == 422:
            return Retarget(outcome="refused", detail=said)
        return Retarget(outcome="retargeted")

    def delete_branch(
        self, repo: RepoRef, name: str, expected_head: str, *, branch_prefix: str
    ) -> BranchDelete:
        """Delete branch ``name`` (write credential) if it is under ``<branch_prefix>/`` and at
        ``expected_head``.

        GitHub's ``DELETE /git/refs/heads/<name>`` takes no expected commit, so the branch is
        read first (``GET /git/ref/heads/<name>``) and left alone when it moved; a push between
        the two calls is not seen. The base of an open pull request (``GET /pulls?base=<name>``)
        is ``kept``: GitHub closes a pull request whose base goes. GitHub answers 204, or 422
        "Validation failed, an attempt was made to delete the default branch" (and for a
        protected branch): ``kept``; a branch that does not exist is ``gone``.
        """
        if not in_prefix(name, branch_prefix):
            return BranchDelete(
                outcome="outside_prefix",
                detail=f"{outside_text(name, 100)!r} is not under {branch_prefix!r}/",
            )
        if never_merge_into(name):
            return BranchDelete(
                outcome="kept", detail=f"torca never deletes {outside_text(name, 100)!r}"
            )
        owner, repo_name = self._owner_repo(repo)
        secret = self._write_secret(repo)
        ref = quote(name, safe="/")
        found = self._request(
            "GET", f"/repos/{owner}/{repo_name}/git/ref/heads/{ref}", secret, ok_statuses=(404,)
        )
        if found.status_code == 404:
            return BranchDelete(outcome="gone")
        data = read(found, RefAnswer)
        sha = data.object.sha if data.object else None
        if sha != expected_head:
            return BranchDelete(outcome="moved", detail=f"the branch is at {str(sha)[:12]}")
        onto = read_list(
            self._request(
                "GET",
                f"/repos/{owner}/{repo_name}/pulls",
                secret,
                params={"state": "open", "base": name, "per_page": "1"},
            ),
            PullNumber,
        )
        if onto:
            return BranchDelete(
                outcome="kept", detail=f"it is the base of pull request #{onto[0].number}"
            )
        resp = self._write(
            owner,
            "DELETE",
            f"/repos/{owner}/{repo_name}/git/refs/heads/{ref}",
            secret,
            ok_statuses=(403, 404, 409, 422),
        )
        said = outside_text(_message(resp), 300) if resp.status_code >= 300 else ""
        if resp.status_code < 300:
            return BranchDelete(outcome="deleted")
        if resp.status_code == 404 or "does not exist" in said.lower():
            return BranchDelete(outcome="gone")
        if resp.status_code == 403:
            return BranchDelete(outcome="denied", detail=said)
        return BranchDelete(outcome="kept", detail=said)

    # ---------------------------------------------------------------------------------- landing

    def base_head(self, repo: RepoRef, base: str) -> str:
        """The commit ``base`` points at on GitHub (``GET /git/ref/heads/<base>``, read token)."""
        secret = self._read_secret(repo)
        owner, name = self._owner_repo(repo)
        data = read(
            self._request(
                "GET", f"/repos/{owner}/{name}/git/ref/heads/{quote(base, safe='/')}", secret
            ),
            RefAnswer,
        )
        sha = data.object.sha if data.object else None
        if not sha:
            raise PublisherError(f"GitHub gave no commit for {owner}/{name} {base}")
        return sha

    def merge_check(
        self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None
    ) -> MergeCheck:
        """Does the pull request of ``head`` still merge? One ``GET /pulls/<n>`` (read token).

        The number comes from ``pr_url``; without it the open pull request of ``head`` is looked
        up first. ``mergeable`` false or ``mergeable_state`` ``dirty`` is a conflict (GitHub
        names no paths); ``mergeable`` null is ``unknown``, as GitHub computes it lazily.
        """
        secret = self._read_secret(repo)
        owner, name = self._owner_repo(repo)
        found = _PULL_NUMBER.search(pr_url or "")
        if found is not None:
            number = int(found.group(1))
        else:
            pr = self._open_pr(repo, head, secret)
            if pr is None or pr.number is None:
                return MergeCheck.unknown(f"no open pull request for {head}")
            number = pr.number
        data = read(
            self._request("GET", f"/repos/{owner}/{name}/pulls/{number}", secret), PullDetail
        )
        if data.state != "open":
            return MergeCheck.unknown(f"pull request {number} is not open")
        if data.mergeable is False or data.mergeable_state == "dirty":
            return MergeCheck.conflict()
        if data.mergeable is None:
            return MergeCheck.unknown("GitHub has not computed mergeability yet")
        return MergeCheck.clean()

    def landed(self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None) -> Landed:
        """Is the work of ``head`` already in ``base``? Read token only; never a guess.

        Proof one: ``GET /compare/<base>...<head>`` says ``behind`` or ``identical`` (the head is
        in the base). With ``pr_url``, proof two: a merged pull request into ``base`` contains the
        pull request's head commit (:meth:`landed_commit`; a batch pull request, also squashed).
        Proof three: every file of the pull request has, in the base, the very blob the pull
        request has (a removed file is absent; a renamed one has moved). A pull request of more
        than :data:`LANDED_MAX_FILES` files is not compared. Blob shas do not see a change of the
        file mode alone; that is harmless here, because the check only runs on a conflict, and a
        result whose files all equal the base cannot conflict with it.

        A refused call or an answer of an unexpected shape is ``unknown``. When GitHub cannot answer
        now (unreachable, rate limit), :class:`PublisherUnavailable` is raised: that is no answer.
        """
        secret = self._read_secret(repo)
        owner, name = self._owner_repo(repo)
        root = f"/repos/{owner}/{name}"
        try:
            cmp_path = f"{root}/compare/{quote(base, safe='')}...{quote(head, safe='')}"
            compared = self._request("GET", cmp_path, secret, ok_statuses=(404,))
            cmp = read(compared, CompareAnswer) if compared.status_code < 300 else None
            if cmp is not None and cmp.status in ("behind", "identical"):
                sha = cmp.merge_base_commit.sha if cmp.merge_base_commit else None
                return Landed.yes(sha or head, "the head of the result is in the base")
            found = _PULL_NUMBER.search(pr_url or "")
            if found is None:
                return Landed.unknown("no pull request to compare files with")
            number = found.group(1)
            pr = read(self._request("GET", f"{root}/pulls/{number}", secret), PullDetail)
            head_sha = pr.head.sha if pr.head else None
            if head_sha:
                merged = self._merged_pull(root, head_sha, base, secret)
                if merged.status == "landed":
                    return merged
            return self._files_landed(root, number, pr, base, secret)
        except PublisherUnavailable:
            raise  # not an answer: the caller asks again later
        except PublisherError as exc:
            return Landed.unknown(str(exc)[:200])
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            return Landed.unknown(f"unexpected answer from GitHub: {type(exc).__name__}")

    def landed_commit(self, repo: RepoRef, sha: str, base: str) -> Landed:
        """Is commit ``sha`` part of a pull request that was merged into ``base``? Read token only.

        ``GET /commits/<sha>/pulls`` lists the pull requests that contain the commit; GitHub keeps
        that link when the pull request is squashed or rebased. A refused call or an answer of an
        unexpected shape is ``unknown``; :class:`PublisherUnavailable` is raised as in
        :meth:`landed`.
        """
        secret = self._read_secret(repo)
        owner, name = self._owner_repo(repo)
        try:
            return self._merged_pull(f"/repos/{owner}/{name}", sha, base, secret)
        except PublisherUnavailable:
            raise  # not an answer: the caller asks again later
        except PublisherError as exc:
            return Landed.unknown(str(exc)[:200])
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            return Landed.unknown(f"unexpected answer from GitHub: {type(exc).__name__}")

    def _merged_pull(self, root: str, sha: str, base: str, secret: SecretValue) -> Landed:
        resp = self._request(
            "GET",
            f"{root}/commits/{quote(sha, safe='')}/pulls",
            secret,
            params={"per_page": "100"},
            ok_statuses=(404, 422),
        )
        if resp.status_code >= 300:
            return Landed.unknown(f"GitHub does not know commit {sha[:12]}")
        for pull in read_list(resp, PullDetail):
            if pull.merged_at and (pull.base.ref if pull.base else None) == base:
                where = pull.html_url or pull.merge_commit_sha
                if where:
                    return Landed.yes(
                        where, f"merged into {base} in pull request #{pull.number} ({sha[:12]})"
                    )
        return Landed.no(f"no merged pull request into {base} contains {sha[:12]}")

    def _files_landed(
        self, root: str, number: str, pr: PullDetail, base: str, secret: SecretValue
    ) -> Landed:
        changed = pr.changed_files or 0
        if changed not in range(1, LANDED_MAX_FILES + 1):
            return Landed.unknown(f"pull request {number} has no files or too many to compare")
        listed = read_list(
            self._request(
                "GET", f"{root}/pulls/{number}/files", secret, params={"per_page": "100"}
            ),
            ChangedFile,
        )
        if len(listed) != changed:
            return Landed.unknown("the file list of the pull request is incomplete")
        for entry in listed:
            path, status = entry.filename, entry.status
            if status == "renamed":
                if entry.previous_filename is None:
                    raise PublisherError(
                        f"GitHub's answer to GET {root}/pulls/{number}/files does not fit: "
                        "previous_filename (missing)"
                    )
                if self._blob(root, entry.previous_filename, base, secret):
                    return Landed.no(f"{entry.previous_filename} still exists in the base")
            blob = self._blob(root, path, base, secret)
            if status in ("removed",):
                if blob is not None:
                    return Landed.no(f"{path} still exists in the base")
            elif blob is None or blob != entry.sha:
                return Landed.no(f"{path} differs in the base")
        last = read_list(
            self._request(
                "GET",
                f"{root}/commits",
                secret,
                params={"sha": base, "path": listed[0].filename, "per_page": "1"},
            ),
            CommitRef,
        )
        sha = last[0].sha if last else None
        ref = (
            sha
            or read(
                self._request("GET", f"{root}/commits/{quote(base, safe='')}", secret), CommitRef
            ).sha
        )
        return Landed.yes(str(ref), f"all {len(listed)} file(s) of the pull request are identical")

    def _blob(self, root: str, path: str, ref: str, secret: SecretValue) -> str | None:
        """The blob sha of ``path`` at ``ref``, or ``None`` when it is not there."""
        resp = self._request(
            "GET",
            f"{root}/contents/{quote(path, safe='/')}",
            secret,
            params={"ref": ref},
            ok_statuses=(404,),
        )
        if resp.status_code == 404:
            return None
        if isinstance(resp.json(), list):  # a folder
            return "?"
        sha = read(resp, ContentsAnswer).sha
        return sha or "?"  # a folder or odd answer never equals a blob

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        """Close the open pull request ``pr_url`` with "Superseded: its work is already in the
        base branch (<ref>)." (write token). One that is not open is left alone."""
        self._close_with(
            repo, pr_url, f"Superseded: its work is already in the base branch ({ref})."
        )

    def close_superseded(self, repo: RepoRef, pr_url: str, new_pr_url: str) -> None:
        """Close the pull request ``pr_url`` that a rebuild replaced, with the comment
        "Superseded by <new_pr_url>." (write token). A pull request that is not open is left
        alone, so a second call does nothing; the branch is not deleted."""
        self._close_with(repo, pr_url, f"Superseded by {new_pr_url}.")

    def _close_with(self, repo: RepoRef, pr_url: str, comment: str) -> None:
        found = _PULL_NUMBER.search(pr_url)
        if found is None:
            raise PublisherError(f"not a pull request URL: {pr_url}")
        number = int(found.group(1))
        secret = self._write_secret(repo)
        owner, name = self._owner_repo(repo)
        path = f"/repos/{owner}/{name}/pulls/{number}"
        if read(self._request("GET", path, secret), PullDetail).state != "open":
            return
        self._request(
            "POST",
            f"/repos/{owner}/{name}/issues/{number}/comments",
            secret,
            json={"body": comment},
        )
        self._request("PATCH", path, secret, json={"state": "closed"})

    # ------------------------------------------------------------------------------- healthcheck

    def healthcheck(self, repo: RepoRef | None = None) -> CheckResult:
        """Token valid; with ``repo``, push permission too, and a warning if it has ``admin``."""
        if self._app is not None:
            return self._app_healthcheck(repo)
        try:
            secret = self._secret(self._token_ref, "token")
            self._request("GET", "/user", secret)
            if repo is None:
                return CheckResult(ok=True, detail="token is valid")
            owner, name = self._owner_repo(repo)
            data = read(
                self._request("GET", f"/repos/{quote(owner)}/{quote(name)}", secret), RepoAnswer
            )
        except PublisherAuthError as e:
            return CheckResult(ok=False, detail=str(e))
        except PublisherError as e:
            return CheckResult(ok=False, detail=str(e))
        repo_perms = data.permissions or {}
        if not (repo_perms.get("push") or repo_perms.get("admin") or repo_perms.get("maintain")):
            return CheckResult(ok=False, detail=f"the token cannot push to {owner}/{name}")
        if repo_perms.get("admin"):
            return CheckResult(
                ok=True,
                detail=f"warning: the token has admin rights on {owner}/{name}; "
                "use a token limited to contents and pull requests",
            )
        return CheckResult(ok=True, detail=f"token can push to {owner}/{name}")

    def _app_healthcheck(self, repo: RepoRef | None) -> CheckResult:
        """The app's JWT is accepted; with ``repo``, it can mint a token that may push there."""
        app = self._app
        if app is None:
            return CheckResult(ok=False, detail="no GitHub App is configured")
        try:
            if repo is None:
                return CheckResult(ok=True, detail=f"GitHub App {app.check()} is valid")
            owner, name = self._owner_repo(repo)
            perms = app.permissions(owner, name)
        except PublisherError as e:
            return CheckResult(ok=False, detail=str(e))
        missing = [
            key for key in ("contents", "pull_requests") if perms and perms.get(key) != "write"
        ]
        if missing:
            return CheckResult(
                ok=False,
                detail=f"the GitHub App may not write {' and '.join(missing)} on {owner}/{name}",
            )
        if perms.get("workflows") == "write":
            return CheckResult(
                ok=True,
                detail=f"warning: the GitHub App may change workflows on {owner}/{name}; "
                "remove the workflows permission",
            )
        return CheckResult(ok=True, detail=f"GitHub App can push to {owner}/{name}")


def _status_state(status: CommitStatus) -> CheckState:
    state = status.state
    if state == "success":
        return "green"
    return "pending" if state == "pending" else "red"


def _run_state(run: CheckRun) -> CheckState:
    if run.status != "completed":
        return "pending"
    return "green" if run.conclusion in _PASSING else "red"


def _workflow_changes(workspace: Workspace) -> list[str]:
    """The workflow files ``HEAD`` changed (or removed) since it left the job's base commit."""
    found = workspace._paths("--name-only", f"{workspace.base_commit}...HEAD")
    return sorted(
        p.encode("utf-8", "surrogateescape").decode("utf-8", "replace")
        for p in found
        if p.startswith(WORKFLOW_DIR)
    )


def _check_workflow_refusal(error: WorkspaceError, changed: list[str]) -> None:
    """Raise :class:`WorkflowPushRefused` if GitHub refused the push for workflow files."""
    text = f"{error}\n{error.remote_status}"
    if _WORKFLOW_REFUSED.search(text):
        paths = changed or sorted(set(_WORKFLOW_PATH.findall(text)))
        raise WorkflowPushRefused(paths) from error
