"""A publisher on bare git repositories and a JSON file of pull requests (SPEC §12.1).

Remotes are bare repositories ``<root>/<slug>.git`` used as ``file://`` URLs, so they need no token
(:meth:`FakePublisher.git_auth` returns ``None``). Pull requests live in ``<root>/prs.json``;
``publish`` is idempotent per head branch, ``push_to`` pushes fast-forward only and opens no pull
request, and the state a test reads back with ``pr_state`` is whatever it set with
:meth:`FakePublisher.set_pr_state`. :meth:`FakePublisher.set_unavailable` makes every call fail like
an unreachable forge; it is kept in a file under ``root``, so it holds across processes.

The real publisher gets its workspace from the job it runs in; ``PublishRequest`` carries none, so
this one takes it in the constructor or as the keyword ``workspace`` of ``publish``.
"""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from torca.contracts.jobspec import RepoRef
from torca.plugins import (
    CheckResult,
    PublisherError,
    PublishRequest,
    PublishResult,
    PullRequest,
    PullRequestState,
    SecretValue,
)

__all__ = ["FakePublisher"]

_PROTECTED = frozenset({"main", "master"})


class FakePublisher:
    """Implements :class:`~torca.plugins.Publisher` on local bare repositories."""

    def __init__(self, root: Path | str, workspace: Path | str | None = None) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.workspace = Path(workspace) if workspace is not None else None
        self._prs = self.root / "prs.json"
        self._unavailable = self.root / "unavailable"

    # -------------------------------------------------------------------------------- remotes

    def remote_path(self, slug: str) -> Path:
        return self.root / f"{slug}.git"

    def remote_url(self, slug: str) -> str:
        return self.remote_path(slug).resolve().as_uri()

    def create_repo(self, slug: str, *, base_branch: str = "main") -> str:
        """Create the bare repository for ``slug`` if missing; return its ``file://`` URL."""
        path = self.remote_path(slug)
        if not path.exists():
            _git(self.root, "init", "-q", "--bare", f"--initial-branch={base_branch}", str(path))
        return self.remote_url(slug)

    # ----------------------------------------------------------------------------- the protocol

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        self._check_available()
        return None

    def publish(self, req: PublishRequest, *, workspace: Path | None = None) -> PublishResult:
        self._check_available()
        work = workspace or self.workspace
        if work is None:
            raise PublisherError("fake publisher has no workspace to push from")
        target = req.push_to or req.branch
        if target in _PROTECTED or target == req.repo.base_branch:
            raise PublisherError(f"refusing to push to {target!r}")
        slug = _slug(req.repo)
        self.create_repo(slug, base_branch=req.repo.base_branch)
        commit = _git(work, "rev-parse", "HEAD")
        try:  # no --force: a non-fast-forward push is refused, as on a real forge
            _git(work, "push", "-q", self.remote_url(slug), f"HEAD:refs/heads/{target}")
        except PublisherError as exc:
            raise PublisherError(f"push to {target!r} refused: {exc}") from exc
        if req.push_to is not None or not req.open_pr:
            return PublishResult(branch=target, commit=commit)
        with self._locked() as prs:
            record = next((p for p in prs if p["repo"] == slug and p["head"] == req.branch), None)
            if record is None:
                number = 1 + max((p["number"] for p in prs if p["repo"] == slug), default=0)
                record = {
                    "repo": slug,
                    "number": number,
                    "url": f"fake://{slug}/pull/{number}",
                    "head": req.branch,
                    "base": req.base,
                    "title": req.title,
                    "body_md": req.body_md,
                    "draft": req.draft,
                    "labels": list(req.labels),
                    "state": "open",
                    "updated_at": _now(),
                }
                prs.append(record)
        return PublishResult(branch=req.branch, commit=commit, pr_url=record["url"])

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        self._check_available()
        slug = _slug(repo)
        for p in self._read():
            if p["repo"] == slug and p["head"] == head:
                return PullRequest(
                    url=p["url"],
                    number=p["number"],
                    head=head,
                    state=p["state"],
                    updated_at=datetime.fromisoformat(p["updated_at"]),
                )
        return None

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        pr = self.find_pr(repo, head)
        return "none" if pr is None else pr.state

    def healthcheck(self) -> CheckResult:
        if self._unavailable.exists():
            return CheckResult(ok=False, detail="fake publisher is unavailable")
        return CheckResult(ok=True, detail="fake")

    # --------------------------------------------------------------------------- test controls

    def set_pr_state(self, repo: RepoRef, head: str, state: PullRequestState) -> None:
        """Script what ``pr_state`` reports for an existing pull request."""
        slug = _slug(repo)
        with self._locked() as prs:
            for p in prs:
                if p["repo"] == slug and p["head"] == head:
                    p["state"], p["updated_at"] = state, _now()
                    return
        raise KeyError(f"no pull request for {slug}:{head}")

    def set_unavailable(self, unavailable: bool = True) -> None:
        """Make every call raise :class:`PublisherError` (``True``) or work again (``False``)."""
        if unavailable:
            self._unavailable.touch()
        else:
            self._unavailable.unlink(missing_ok=True)

    @property
    def unavailable(self) -> bool:
        return self._unavailable.exists()

    def pull_requests(self) -> list[dict[str, Any]]:
        """All recorded pull requests, for assertions."""
        return self._read()

    # ------------------------------------------------------------------------------- internals

    def _check_available(self) -> None:
        if self._unavailable.exists():
            raise PublisherError("fake publisher is unavailable")

    def _read(self) -> list[dict[str, Any]]:
        try:
            data: list[dict[str, Any]] = json.loads(self._prs.read_text())
        except FileNotFoundError:
            return []
        return data

    @contextmanager
    def _locked(self) -> Iterator[list[dict[str, Any]]]:
        """Read, let the caller change, and write back ``prs.json`` under an exclusive lock."""
        with open(self.root / ".prs.lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            prs = self._read()
            yield prs
            tmp = self._prs.with_suffix(".tmp")
            tmp.write_text(json.dumps(prs, indent=2))
            tmp.replace(self._prs)


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _slug(repo: RepoRef) -> str:
    if repo.slug:
        return repo.slug
    return str(repo.url).rstrip("/").rsplit("/", 1)[-1].removesuffix(".git")


def _git(cwd: Path, *args: str) -> str:
    git = shutil.which("git")
    if git is None:
        raise PublisherError("git is not installed")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    done = subprocess.run(  # noqa: S603 - absolute git path, fixed arguments
        [git, *args], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    if done.returncode != 0:
        raise PublisherError(f"git {args[0]} failed: {done.stderr.strip() or done.stdout.strip()}")
    return done.stdout.strip()
