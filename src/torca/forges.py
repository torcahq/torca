"""The ``Forge`` protocol: pull requests, CI checks and merges on a code forge (SPEC §12.2).

Promote (and later the merge gate) talks to a forge only through this protocol, so GitHub, GitLab
and Gitea are interchangeable. A forge is a publisher that can also:

- give the token git pushes with (:meth:`Forge.git_auth`);
- find or open the pull request of a pushed branch (:meth:`Forge.open_pull_request`);
- report the pull request (:meth:`Forge.find_pr`, :meth:`Forge.pr_state`);
- report the CI checks of a head (:meth:`Forge.check_status`) and merge (:meth:`Forge.merge`).

Raise :class:`~torca.plugins.PublisherAuthError` for credential problems and
:class:`~torca.plugins.PublisherError` for everything else. ``torca.testing.conformance.forge``
holds the suite every forge must pass; ``torca.testing.fake_forge.FakeForge`` is the scripted
in-memory one.
"""

from __future__ import annotations

from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.plugins import CheckResult, PublishRequest, PullRequest, PullRequestState

__all__ = [
    "FORGE_METHODS",
    "CheckState",
    "CheckStatus",
    "Forge",
    "MergeMethod",
    "MergeReason",
    "MergeResult",
    "is_forge",
]

CheckState = Literal["pending", "green", "red", "none"]
"""``none``: the head has no checks at all."""

MergeMethod = Literal["merge", "squash", "rebase"]

MergeReason = Literal["ok", "conflict", "not_mergeable", "checks", "denied"]
"""``ok``: merged. ``conflict``: the head conflicts with the base. ``not_mergeable``: closed,
already merged, draft or otherwise refused by the forge. ``checks``: required checks are not
green. ``denied``: the token may not merge."""


class CheckStatus(BaseModel):
    """The combined CI checks of one head."""

    model_config = ConfigDict(frozen=True)

    state: CheckState
    failing: list[str] = Field(default_factory=list)
    """Names of the failed checks (empty unless ``state`` is ``red``)."""
    url: str | None = None
    """Where a person sees the checks, when the forge has such a page."""
    detail: str = ""
    """How the state was decided, when that needs saying (for example which checks count)."""


class MergeResult(BaseModel):
    """What a merge did."""

    model_config = ConfigDict(frozen=True)

    merged: bool
    sha: str | None = None
    """The commit on the base branch after the merge (``None`` when not merged)."""
    reason: MergeReason


@runtime_checkable
class Forge(Protocol):
    """A code forge: pull requests, CI checks and merges (SPEC §12.2)."""

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        """The token for git over HTTPS, or ``None`` when the remote needs none."""
        ...

    def open_pull_request(self, req: PublishRequest) -> str:
        """Find the open pull request of ``req.branch`` or open it; return its URL.

        The branch is already pushed. Idempotent per head: a second call returns the same URL.
        """
        ...

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        """The pull request of ``head`` (the open one first), or ``None``."""
        ...

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """``open``, ``merged``, ``closed``, or ``none`` when there is no pull request."""
        ...

    def check_status(self, repo: RepoRef, head: str) -> CheckStatus:
        """The combined state of the CI checks on ``head``."""
        ...

    def merge(self, repo: RepoRef, pr_url: str, method: MergeMethod) -> MergeResult:
        """Merge the pull request ``pr_url``. Must not raise for a refused merge: return
        ``merged=False`` with the ``reason``."""
        ...

    def healthcheck(self) -> CheckResult:
        """Forge reachable and token valid with the needed rights."""
        ...


#: The members of :class:`Forge`, in the order above.
FORGE_METHODS: tuple[str, ...] = (
    "git_auth",
    "open_pull_request",
    "find_pr",
    "pr_state",
    "check_status",
    "merge",
    "healthcheck",
)


def is_forge(obj: object) -> bool:
    """True when ``obj`` (an instance or a class) has every method of :class:`Forge`.

    Like ``isinstance(obj, Forge)`` this checks names only, not signatures; it also works on a
    plug-in class before it is built.
    """
    return all(callable(getattr(obj, name, None)) for name in FORGE_METHODS)
