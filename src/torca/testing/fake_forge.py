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

It is a :class:`~torca.forges.MergerForge` too: :meth:`~FakeForge.open_pulls`,
:meth:`~FakeForge.merge_at`, :meth:`~FakeForge.retarget` and :meth:`~FakeForge.delete_branch`.
Every seeded branch has a head commit (:meth:`FakeForge.head_of`); :meth:`FakeForge.push` moves
it. :meth:`FakeForge.protect` makes deleting a branch ``kept``; :meth:`FakeForge.script_guarded`
gives the outcomes of the next guarded merges; :attr:`FakeForge.can_merge` False makes them
``denied``. :meth:`FakeForge.without_merger` builds one that has none of these methods.

Every protocol call is appended to :attr:`FakeForge.calls` as ``(method, args)``.
"""

from __future__ import annotations

import hashlib
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.forges import (
    BranchDelete,
    CheckState,
    CheckStatus,
    GuardedMerge,
    MergedPull,
    MergeMethod,
    MergeResult,
    PullFiles,
    Retarget,
    in_prefix,
    merge_refusal,
    never_merge_into,
)
from torca.plugins import (
    CheckResult,
    OpenPull,
    OpenPulls,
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
    author: str = "torca-bot"
    review_decision: str = "none"
    merge_title: str | None = None
    merge_message: str | None = None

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
        self._guarded: dict[str, deque[GuardedMerge]] = {}
        self._heads: dict[tuple[str, str], str] = {}
        self._protected: set[tuple[str, str]] = set()
        self.not_contained: set[tuple[str, str]] = set()
        """``(sha, commit)`` pairs for which :meth:`contains` says no; it says yes otherwise."""
        self.can_merge = True
        """False: every guarded merge is ``denied`` and every branch delete too."""
        self.files: dict[int, list[str]] = {}
        """Changed files per pull request number, for :meth:`pull_files` (none by default)."""
        self.files_incomplete: set[int] = set()
        """Pull requests whose file list :meth:`pull_files` gives as incomplete."""
        self.files_fail: set[int] = set()
        """Pull requests whose file list :meth:`pull_files` cannot read."""

    # ------------------------------------------------------------------------------- set up

    def seed_branch(self, repo: RepoRef, head: str) -> None:
        """Mark ``head`` as pushed to ``repo``."""
        self._branches.add((repo.url, head))
        self._heads.setdefault((repo.url, head), _sha(f"{repo.url}:{head}:0"))

    def head_of(self, repo: RepoRef, head: str) -> str:
        """The head commit of branch ``head`` (made up, stable)."""
        return self._heads.setdefault((repo.url, head), _sha(f"{repo.url}:{head}:0"))

    def push(self, repo: RepoRef, head: str) -> str:
        """Move branch ``head`` to a new commit; return it."""
        sha = _sha(f"{self.head_of(repo, head)}:next")
        self._heads[(repo.url, head)] = sha
        self._branches.add((repo.url, head))
        return sha

    def protect(self, repo: RepoRef, branch: str) -> None:
        """Make ``branch`` protected: deleting it gives ``kept``."""
        self._protected.add((repo.url, branch))

    def script_guarded(self, pr_url: str, *results: GuardedMerge) -> None:
        """The results of the next :meth:`merge_at` calls for ``pr_url`` that pass the guards."""
        self._guarded.setdefault(pr_url, deque()).extend(results)

    @classmethod
    def without_merger(cls, **kwargs: Any) -> FakeForge:  # noqa: ANN401 - FakeForge's keywords
        """A forge without the merger methods (as a publisher that predates them)."""
        return _PlainFakeForge(**kwargs)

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

    # ------------------------------------------------------------------------------- merger

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        self.calls.append(("open_pulls", (repo,)))
        self._check_auth()
        pulls = [
            OpenPull(
                number=p.number,
                url=p.url,
                head=p.head,
                head_sha=self.head_of(repo, p.head),
                base=p.base,
                draft=p.draft,
                mergeable="clean",
                updated_at=p.updated_at,
                title=p.title,
                author=p.author,
                labels=list(p.labels),
                review_decision=p.review_decision,
                checks=self._peek_checks(p.head),
            )
            for p in self.prs
            if p.repo == repo.url and p.state == "open"
        ]
        bases = {p.base: self.head_of(repo, p.base) for p in pulls}
        return OpenPulls(pulls=pulls, base_heads=bases)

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
        self.calls.append(("merge_at", (repo, pr_url, base, expected_head, method, title)))
        refusal = merge_refusal(base, base, never) if expected_head else "no checked head commit"
        if refusal is not None:
            return GuardedMerge(outcome="refused", detail=refusal)
        self._check_auth()
        pr = self._by_url(pr_url)
        if pr.state == "merged":
            return GuardedMerge(outcome="already_merged", sha=pr.merge_sha)
        if pr.state == "closed":
            return GuardedMerge(outcome="closed")
        refusal = merge_refusal(pr.base, base, never)
        if refusal is not None:
            return GuardedMerge(outcome="refused", detail=refusal)
        seen = self.head_of(repo, pr.head)
        if seen != expected_head:
            return GuardedMerge(outcome="head_moved", head=seen)
        if not self.can_merge:
            return GuardedMerge(outcome="denied", detail="the fake forge denies merges")
        if pr.draft:
            return GuardedMerge(outcome="not_mergeable", detail="it is a draft")
        script = self._guarded.get(pr_url)
        result = script.popleft() if script else None
        if result is not None and not result.merged:
            return result
        sha = (result.sha if result else None) or _sha(f"{pr.url}:{method}:{expected_head}")
        pr.state = "merged"
        pr.merge_method = method
        pr.merge_sha = sha
        pr.merge_title = title
        pr.merge_message = message
        pr.updated_at = datetime.now(UTC)
        self._heads[(repo.url, base)] = sha
        return GuardedMerge(outcome="merged", sha=sha)

    def pull_files(self, repo: RepoRef, pr_url: str) -> PullFiles:
        self.calls.append(("pull_files", (repo, pr_url)))
        self._check_auth()
        pr = self._by_url(pr_url)
        if pr.number in self.files_fail:
            raise PublisherError(f"cannot list the files of {pr_url}")
        return PullFiles(
            head_sha=self.head_of(repo, pr.head),
            base=pr.base,
            paths=list(self.files.get(pr.number, [])),
            complete=pr.number not in self.files_incomplete,
        )

    def merged_pull(self, repo: RepoRef, pr_url: str) -> MergedPull | None:
        self.calls.append(("merged_pull", (repo, pr_url)))
        self._check_auth()
        pr = self._by_url(pr_url)
        if pr.state != "merged":
            return None
        return MergedPull(base=pr.base, sha=pr.merge_sha or _sha(f"{pr.url}:merged"))

    def contains(self, repo: RepoRef, sha: str, commit: str) -> bool:
        self.calls.append(("contains", (repo, sha, commit)))
        self._check_auth()
        return (sha, commit) not in self.not_contained

    def retarget(self, repo: RepoRef, pr_url: str, base: str) -> Retarget:
        self.calls.append(("retarget", (repo, pr_url, base)))
        self._check_auth()
        pr = self._by_url(pr_url)
        if pr.state != "open":
            return Retarget(outcome="not_open")
        if pr.base == base:
            return Retarget(outcome="unchanged")
        pr.base = base
        pr.updated_at = datetime.now(UTC)
        return Retarget(outcome="retargeted")

    def delete_branch(
        self, repo: RepoRef, name: str, expected_head: str, *, branch_prefix: str
    ) -> BranchDelete:
        self.calls.append(("delete_branch", (repo, name, expected_head, branch_prefix)))
        if not in_prefix(name, branch_prefix):
            return BranchDelete(outcome="outside_prefix", detail=f"not under {branch_prefix}/")
        if never_merge_into(name):
            return BranchDelete(outcome="kept", detail=f"torca never deletes {name!r}")
        self._check_auth()
        key = (repo.url, name)
        if key not in self._branches:
            return BranchDelete(outcome="gone")
        if self.head_of(repo, name) != expected_head:
            return BranchDelete(outcome="moved")
        onto = [p for p in self.prs if (p.repo, p.base, p.state) == (repo.url, name, "open")]
        if onto:
            return BranchDelete(
                outcome="kept", detail=f"it is the base of pull request #{onto[0].number}"
            )
        if not self.can_merge:
            return BranchDelete(outcome="denied")
        if key in self._protected:
            return BranchDelete(outcome="kept", detail="the branch is protected")
        self._branches.discard(key)
        self._heads.pop(key, None)
        return BranchDelete(outcome="deleted")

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

    def _peek_checks(self, head: str) -> CheckState:
        script = self._checks.get(head)
        return script[0].state if script else "none"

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


class _PlainFakeForge(FakeForge):
    """:class:`FakeForge` without the merger methods (``None`` hides a Protocol member)."""

    open_pulls = None  # type: ignore[assignment]
    merge_at = None  # type: ignore[assignment]
    retarget = None  # type: ignore[assignment]
    delete_branch = None  # type: ignore[assignment]
    pull_files = None  # type: ignore[assignment]
