"""An in-memory, scripted :class:`~torca.forges.Forge` for tests.

Pull requests live in memory, keyed by repository URL and head branch. Nothing is pushed:
:meth:`FakeForge.seed_branch` marks a branch as present, and :meth:`FakeForge.open_pull_request`
refuses a branch that is not (unless the forge was built with ``require_branches=False``).

Scripts:

- :meth:`FakeForge.script_checks` gives the check states of a head, one per
  :meth:`~FakeForge.check_status` call; the last one repeats. A head without a script has no checks
  (``"none"``).
- :meth:`FakeForge.script_merge` gives the results of the next merges of a pull request, in order;
  without one a merge of an open pull request succeeds.
- :meth:`FakeForge.close` closes a pull request without merging it.

Every protocol call is appended to :attr:`FakeForge.calls` as ``(method, args)``.
"""

from __future__ import annotations

import hashlib
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.forges import CheckState, CheckStatus, MergeMethod, MergeResult
from torca.plugins import (
    CheckResult,
    PublisherAuthError,
    PublisherError,
    PublishRequest,
    PullRequest,
    PullRequestState,
)

__all__ = ["FakeForge", "FakePR"]

_RANK = {"open": 0, "merged": 1, "closed": 2}


@dataclass
class FakePR:
    """One pull request held by :class:`FakeForge`."""

    url: str
    number: int
    repo: str
    head: str
    base: str
    title: str
    body_md: str = ""
    draft: bool = False
    labels: list[str] = field(default_factory=list)
    state: PullRequestState = "open"
    merge_method: MergeMethod | None = None
    merge_sha: str | None = None
    updated_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def as_pull_request(self) -> PullRequest:
        return PullRequest(
            url=self.url,
            number=self.number,
            head=self.head,
            state=self.state,
            updated_at=self.updated_at,
        )


class FakeForge:
    """Implements :class:`~torca.forges.Forge` in memory, with scripted checks and merges.

    ``token`` is what :meth:`git_auth` returns (``None``: the remote needs none).
    ``base_url`` prefixes the pull request URLs (``<base_url>/<owner>/<repo>/pull/<n>``).
    """

    def __init__(
        self,
        *,
        token: str | None = None,
        base_url: str = "https://forge.example.com",
        require_branches: bool = True,
    ) -> None:
        self.type = "fake_forge"
        self.base_url = base_url.rstrip("/")
        self.require_branches = require_branches
        self.prs: list[FakePR] = []
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.healthy = True
        self.auth_ok = True
        self._token = token
        self._branches: set[tuple[str, str]] = set()
        self._checks: dict[str, deque[CheckStatus]] = {}
        self._merges: dict[str, deque[MergeResult]] = {}

    # ------------------------------------------------------------------------------- set up

    def seed_branch(self, repo: RepoRef, head: str) -> None:
        """Mark ``head`` as pushed to ``repo``."""
        self._branches.add((repo.url, head))

    def script_checks(
        self,
        head: str,
        states: list[CheckState],
        *,
        failing: list[str] | None = None,
        url: str | None = None,
    ) -> None:
        """The check states of ``head`` for the next :meth:`check_status` calls; the last repeats.

        ``failing`` names the failed checks of every ``red`` state (default ``["ci"]``).
        """
        if not states:
            raise ValueError("script at least one check state")
        names = list(failing) if failing is not None else ["ci"]
        self._checks[head] = deque(
            CheckStatus(state=s, failing=names if s == "red" else [], url=url) for s in states
        )

    def script_merge(self, pr_url: str, *results: MergeResult) -> None:
        """The results of the next :meth:`merge` calls for ``pr_url``, in order."""
        self._merges.setdefault(pr_url, deque()).extend(results)

    def close(self, pr_url: str) -> None:
        """Close the open pull request ``pr_url`` without merging it."""
        pr = self._by_url(pr_url)
        if pr.state == "open":
            pr.state = "closed"
            pr.updated_at = datetime.now(UTC)

    def names(self) -> list[str]:
        """The protocol methods called so far, in order."""
        return [name for name, _ in self.calls]

    # ------------------------------------------------------------------------------- protocol

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        self.calls.append(("git_auth", (repo,)))
        self._check_auth()
        return SecretValue(self._token, "fake:token") if self._token is not None else None

    def open_pull_request(self, req: PublishRequest) -> str:
        self.calls.append(("open_pull_request", (req,)))
        self._check_auth()
        for pr in self.prs:
            if pr.repo == req.repo.url and pr.head == req.branch and pr.state == "open":
                return pr.url
        if self.require_branches and (req.repo.url, req.branch) not in self._branches:
            raise PublisherError(f"branch {req.branch!r} is not on the forge")
        number = len(self.prs) + 1
        pr = FakePR(
            url=f"{self.base_url}/{_slug(req.repo)}/pull/{number}",
            number=number,
            repo=req.repo.url,
            head=req.branch,
            base=req.base,
            title=req.title,
            body_md=req.body_md,
            draft=req.draft,
            labels=list(req.labels),
        )
        self.prs.append(pr)
        return pr.url

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        self.calls.append(("find_pr", (repo, head)))
        self._check_auth()
        found = [p for p in self.prs if p.repo == repo.url and p.head == head]
        if not found:
            return None
        # The open one, else a merged one, else the latest closed (like GithubPublisher).
        best = min(found, key=lambda p: (_RANK[p.state], -p.number))
        return best.as_pull_request()

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        self.calls.append(("pr_state", (repo, head)))
        self._check_auth()
        found = [p for p in self.prs if p.repo == repo.url and p.head == head]
        if not found:
            return "none"
        return min(found, key=lambda p: (_RANK[p.state], -p.number)).state

    def check_status(self, repo: RepoRef, head: str) -> CheckStatus:
        self.calls.append(("check_status", (repo, head)))
        self._check_auth()
        script = self._checks.get(head)
        if not script:
            return CheckStatus(state="none")
        return script.popleft() if len(script) > 1 else script[0]

    def merge(self, repo: RepoRef, pr_url: str, method: MergeMethod) -> MergeResult:
        self.calls.append(("merge", (repo, pr_url, method)))
        self._check_auth()
        pr = self._by_url(pr_url)
        if pr.state != "open":
            return MergeResult(merged=False, reason="not_mergeable")
        script = self._merges.get(pr_url)
        result = script.popleft() if script else None
        if result is not None and not result.merged:
            return result
        sha = (result.sha if result else None) or _sha(f"{pr.url}:{method}")
        pr.state = "merged"
        pr.merge_method = method
        pr.merge_sha = sha
        pr.updated_at = datetime.now(UTC)
        return MergeResult(merged=True, sha=sha, reason="ok")

    def healthcheck(self) -> CheckResult:
        self.calls.append(("healthcheck", ()))
        if not self.auth_ok:
            return CheckResult(ok=False, detail="the token was rejected")
        if not self.healthy:
            return CheckResult(ok=False, detail="the forge is unreachable")
        return CheckResult(ok=True, detail="fake forge is reachable")

    # -------------------------------------------------------------------------------- helpers

    def _check_auth(self) -> None:
        if not self.auth_ok:
            raise PublisherAuthError("the fake forge rejected the token")
        if not self.healthy:
            raise PublisherError("the fake forge is unreachable")

    def _by_url(self, pr_url: str) -> FakePR:
        for pr in self.prs:
            if pr.url == pr_url:
                return pr
        raise PublisherError(f"no pull request {pr_url!r}")


def _slug(repo: RepoRef) -> str:
    path = repo.url.rstrip("/").removesuffix(".git")
    parts = [p for p in path.split("/") if p]
    return "/".join(parts[-2:]) if len(parts) >= 2 else "repo"


def _sha(seed: str) -> str:
    return hashlib.sha1(seed.encode(), usedforsecurity=False).hexdigest()
