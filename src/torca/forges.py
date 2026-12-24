"""The ``Forge`` protocol: pull requests, CI checks and merges on a code forge (SPEC §12.2).

Promote (and later the merge gate) talks to a forge only through this protocol, so GitHub, GitLab
and Gitea are interchangeable. A forge is a publisher that can also:

- give the token git pushes with (:meth:`Forge.git_auth`);
- find or open the pull request of a pushed branch (:meth:`Forge.open_pull_request`);
- report the pull request (:meth:`Forge.find_pr`, :meth:`Forge.pr_state`);
- report the CI checks of a head (:meth:`Forge.check_status`) and merge (:meth:`Forge.merge`).

A forge that the merger can drive also has the optional methods of :class:`MergerForge`, found
by ``isinstance`` (as :class:`~torca.plugins.OpenPullsReader`): a guarded merge
(:meth:`MergerForge.merge_at`, which sends the head commit that was checked), retargeting a pull
request and deleting a branch. A forge without them works as before; :func:`merger_support` says
what it lacks.

Raise :class:`~torca.plugins.PublisherAuthError` for credential problems and
:class:`~torca.plugins.PublisherError` for everything else. ``torca.testing.conformance.forge``
holds the suite every forge must pass; ``torca.testing.fake_forge.FakeForge`` is the scripted
in-memory one.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import RepoRef
from torca.merger_model import NEVER_MERGE_INTO, protected_branch
from torca.plugins import (
    CheckResult,
    OpenPulls,
    PublishRequest,
    PullRequest,
    PullRequestState,
)
from torca.redact import redact

__all__ = [
    "FORGE_METHODS",
    "LABEL_MAX",
    "LOGIN_MAX",
    "MERGER_METHODS",
    "MESSAGE_MAX",
    "NEVER_MERGE_INTO",
    "TITLE_MAX",
    "BranchDelete",
    "BranchDeleteOutcome",
    "CheckState",
    "CheckStatus",
    "Forge",
    "GuardedMerge",
    "GuardedMergeOutcome",
    "MergeMethod",
    "MergeReason",
    "MergeResult",
    "MergedPull",
    "MergerForge",
    "PullCommits",
    "PullCommitsReader",
    "PullFiles",
    "PullFilesReader",
    "Retarget",
    "RetargetOutcome",
    "in_prefix",
    "is_forge",
    "is_merger_forge",
    "merge_refusal",
    "merger_support",
    "never_merge_into",
    "outside_text",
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


# ---------------------------------------------------------------------------------- merger

TITLE_MAX = 200
"""Longest title (of a pull request or a merge commit) kept from outside text."""
MESSAGE_MAX = 4000
"""Longest merge commit message sent."""
LABEL_MAX = 50
LOGIN_MAX = 100
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
"""Control characters, the 8-bit ones (C1, U+0080 to U+009F) too; tab and line feed stay."""


def never_merge_into(branch: str) -> bool:
    """True when ``branch`` matches :data:`NEVER_MERGE_INTO`."""
    return protected_branch(branch) is not None


def in_prefix(branch: str, prefix: str) -> bool:
    """True when ``branch`` is under ``<prefix>/`` (and is not the prefix itself)."""
    prefix = prefix.strip("/")
    return bool(prefix) and branch.startswith(f"{prefix}/") and len(branch) > len(prefix) + 1


def strip_control(text: str) -> str:
    """``text`` without control characters (also U+0080 to U+009F); tab and line feed stay."""
    return _CONTROL.sub("", text)


def outside_text(text: str, limit: int = TITLE_MAX, *, one_line: bool = True) -> str:
    """Text from outside (a title, a branch name, a login, test output), made safe to store and
    show: secrets redacted, control characters removed, at most ``limit`` characters.
    ``one_line`` also turns line breaks into spaces."""
    text = redact(text)
    if one_line:
        text = " ".join(text.split())
    text = strip_control(text)
    return text if len(text) <= limit else text[: max(0, limit - 1)] + "…"


def merge_refusal(base: str, lane_base: str, never: Sequence[str] = ()) -> str | None:
    """Why a merge into ``base`` must not be made by the merger whose lane is ``lane_base``,
    else None. ``never``: branches refused besides :data:`NEVER_MERGE_INTO`. Checked by every
    :meth:`MergerForge.merge_at`, whatever the configuration said."""
    for branch in (lane_base, base):
        if protected_branch(branch, never):
            return f"torca never merges into {outside_text(branch, 100)!r}"
    if base != lane_base:
        return (
            f"the pull request's base is {outside_text(base, 100)!r}, "
            f"not the lane's {outside_text(lane_base, 100)!r}"
        )
    return None


GuardedMergeOutcome = Literal[
    "merged",
    "head_moved",
    "already_merged",
    "closed",
    "conflict",
    "not_mergeable",
    "branch_rule",
    "workflow_refused",
    "denied",
    "refused",
]
"""``merged``: done, ``sha`` is the new base commit. ``head_moved``: the head is not the commit
that was checked (nothing merged; the proof is void). ``already_merged``: someone merged it,
``sha`` is that merge commit when the forge says it. ``closed``: closed without a merge.
``conflict``: it conflicts with its base. ``not_mergeable``: refused for another reason (draft,
method not allowed, not computed yet). ``branch_rule``: a rule of the base branch refuses it
(required reviews, required checks, a ruleset). ``workflow_refused``: it changes workflow files
and the credential has no right on them. Final for this head: a person merges it by hand, the
caller must not try it again every pass. ``denied``: the credential may not merge.
``refused``: torca refused before any call (:func:`merge_refusal`)."""


class GuardedMerge(BaseModel):
    """What :meth:`MergerForge.merge_at` did."""

    model_config = ConfigDict(frozen=True)

    outcome: GuardedMergeOutcome
    sha: str | None = None
    """The base commit after the merge (``merged``, and ``already_merged`` when known)."""
    head: str | None = None
    """The head the forge saw, when it said (``head_moved``)."""
    detail: str = ""
    """The forge's words, redacted and cut."""

    @property
    def merged(self) -> bool:
        return self.outcome == "merged"


RetargetOutcome = Literal["retargeted", "unchanged", "not_open", "refused", "denied"]
"""``unchanged``: the base already was that branch. ``not_open``: merged or closed, left alone.
``refused``: the forge refused the new base (for example it does not exist)."""


class Retarget(BaseModel):
    """What :meth:`MergerForge.retarget` did."""

    model_config = ConfigDict(frozen=True)

    outcome: RetargetOutcome
    detail: str = ""


BranchDeleteOutcome = Literal["deleted", "gone", "kept", "moved", "outside_prefix", "denied"]
"""``gone``: there was no such branch (a second call gives this). ``kept``: the forge refused
(a protected or default branch), or torca did (a branch of :data:`NEVER_MERGE_INTO`, or the base
of an open pull request, which the delete would close). ``moved``: the branch is not at
``expected_head``, so it was left alone. ``outside_prefix``: not under ``<branch_prefix>/``;
nothing was asked."""


class BranchDelete(BaseModel):
    """What :meth:`MergerForge.delete_branch` did."""

    model_config = ConfigDict(frozen=True)

    outcome: BranchDeleteOutcome
    detail: str = ""


class MergedPull(BaseModel):
    """A pull request that is merged: into which branch, and as which commit."""

    model_config = ConfigDict(frozen=True)

    base: str
    sha: str


class PullFiles(BaseModel):
    """The files a pull request changes, as the forge lists them for one head commit."""

    model_config = ConfigDict(frozen=True)

    head_sha: str
    """The head commit the list is of."""
    base: str
    """The branch the pull request goes into: what a file list is compared with."""
    paths: list[str] = Field(default_factory=list)
    """Every changed path: added, changed and deleted files, and both names of a renamed one."""
    complete: bool = True
    """False when the forge listed fewer files than the pull request changes (GitHub lists at
    most 3,000)."""


@runtime_checkable
class PullFilesReader(Protocol):
    """The optional read of a pull request's changed files (the merger's ``hold_paths``)."""

    def pull_files(self, repo: RepoRef, pr_url: str) -> PullFiles:
        """The changed files of the open pull request ``pr_url`` at its current head. An answer
        that does not fit raises :class:`~torca.plugins.PublisherError`."""
        ...


class PullCommits(BaseModel):
    """The author and committer e-mails of a pull request's commits, as the forge lists them for
    one head commit (the merger's identity guard without a torca repos entry). Never shown: the
    e-mails are left out of ``repr`` and go to no event, log line or reason."""

    model_config = ConfigDict(frozen=True)

    head_sha: str
    """The head commit the list is of."""
    base: str
    """The branch the pull request goes into."""
    emails: tuple[str, ...] | None = Field(default=None, repr=False)
    """The author and the committer e-mail of every commit; None when they are not all known (a
    field the credential may not read, more commits than were read, an empty e-mail)."""


@runtime_checkable
class PullCommitsReader(Protocol):
    """The optional read of a pull request's commit e-mails (the merger's ``allowed_emails``)."""

    def pull_commits(self, repo: RepoRef, pr_url: str) -> PullCommits:
        """The commit e-mails of the open pull request ``pr_url`` at its current head. An answer
        that does not fit raises :class:`~torca.plugins.PublisherError`."""
        ...


@runtime_checkable
class MergerForge(Protocol):
    """The optional forge methods the merger needs (with :class:`~torca.plugins.OpenPullsReader`
    for its one read per repository and pass). Writes; each is one forge call or a few, never
    waits on the forge, and a refusal is a result, not an error. "Not now" (a rate limit, a
    ``retry-after``, an outage) raises :class:`~torca.plugins.PublisherUnavailable`: the caller
    ends its round and tries again in a later pass."""

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        """The snapshot (see :class:`~torca.plugins.OpenPullsReader`)."""
        ...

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
        """Merge ``pr_url`` into ``base`` only if its head is still ``expected_head``, with a
        merge commit of ``title`` and ``message``. Refuses (``refused``, no call) a base for
        which :func:`merge_refusal` gives a reason, and a pull request whose base is not
        ``base``. ``never``: the lane's ``never_merge_into``, checked here again."""
        ...

    def merged_pull(self, repo: RepoRef, pr_url: str) -> MergedPull | None:
        """Where ``pr_url`` was merged, or None when it is not merged (or the forge does not name
        the commit). A read: it never merges, whatever happens to the pull request meanwhile."""
        ...

    def contains(self, repo: RepoRef, sha: str, commit: str) -> bool:
        """Whether ``commit`` is ``sha`` or one of its ancestors (one read). An answer that does
        not say raises :class:`~torca.plugins.PublisherError`."""
        ...

    def retarget(self, repo: RepoRef, pr_url: str, base: str) -> Retarget:
        """Make ``base`` the base branch of the open pull request ``pr_url``."""
        ...

    def delete_branch(
        self, repo: RepoRef, name: str, expected_head: str, *, branch_prefix: str
    ) -> BranchDelete:
        """Delete branch ``name`` if it is under ``<branch_prefix>/``, still at ``expected_head``,
        and not the base of an open pull request."""
        ...


#: The members of :class:`MergerForge`.
MERGER_METHODS: tuple[str, ...] = (
    "open_pulls",
    "merge_at",
    "merged_pull",
    "contains",
    "retarget",
    "delete_branch",
)


def is_merger_forge(obj: object) -> bool:
    """True when ``obj`` (an instance or a class) is a :class:`Forge` with every method of
    :class:`MergerForge` (names only, like :func:`is_forge`)."""
    return is_forge(obj) and all(callable(getattr(obj, n, None)) for n in MERGER_METHODS)


def merger_support(obj: object) -> str | None:
    """None when ``obj`` can run a merger, else what it lacks, in words for a person."""
    if is_merger_forge(obj):
        return None
    if not is_forge(obj):
        return "it is not a forge (no pull requests or merges)"
    missing = [n for n in MERGER_METHODS if not callable(getattr(obj, n, None))]
    return f"it has no {', '.join(missing)}"
