"""Plug-in interfaces and the built-in tables (SPEC §5, R8, R31).

Core code and plug-ins share the Protocols and types defined here. There is no ``api_version``
check: plug-ins are found by type name in the tables :data:`TRACKERS`, :data:`RUNNERS`,
:data:`PUBLISHERS` and :data:`NOTIFIERS`, whose values are dotted paths that :func:`load` imports
only on use. Runners may also come from an installed package: an entry point of the group
``torca.runners`` (``<type> = "module:Class"``) adds ``<type>`` to :data:`RUNNERS`, without
importing the package (``docs/writing-plugins.md``). It may not take the name of a built-in type.

So ``available`` never imports a plug-in, and a runner that needs
an optional dependency (``claude_agent``) costs nothing until it is used.

The runner, publisher and notifier tables are discovered at import: every module of
``torca.runners``, ``torca.publishers`` and ``torca.notifiers`` (sub-packages included) is read,
not imported, and each top-level class that sets ``PLUGIN_NAME = "<type>"`` in its body is listed
under that name. Adding a plug-in is therefore one new module. Two classes with one name fail with
:class:`DuplicatePluginError`, and a module-level ``PLUGIN_NAME`` with :class:`PluginLoadError`.
The ``fake`` types live in ``torca_testing`` and stay registered explicitly (:data:`_REGISTERED`).

A plug-in class may define a nested pydantic model ``Config`` (``extra="forbid"``) for the keys of
its config table; :func:`config_model` returns it (see ``docs/plugin-config.md``).

Import boundary: a plug-in module may import only ``torca.contracts`` and ``torca.plugins`` (not
enforced by a test before Release 2). Everything a plug-in needs from elsewhere is therefore
re-exported here: :class:`Outcome`, the item types a tracker returns, and the secret types. Do not
import ``torca.model`` or ``torca.config`` from a plug-in.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import importlib
import importlib.metadata
import importlib.util
import inspect
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic_core import InitErrorDetails

from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.cause import Cause
from torca.contracts.jobspec import RepoRef
from torca.contracts.parts import ItemRef, Limits, QuotaSignal, QuotaWindow, Usage
from torca.host.process import ProcessHost
from torca.model import ClaimResult, Counted, ItemState, Outcome, WorkItem

__all__ = [
    "NOTIFIERS",
    "PUBLISHERS",
    "RUNNERS",
    "TRACKERS",
    "Cause",
    "CheckResult",
    "ClaimResult",
    "Counted",
    "CredentialPlan",
    "DuplicatePluginError",
    "HomeBind",
    "ItemRef",
    "ItemState",
    "Landed",
    "LandedChecker",
    "MergeCheck",
    "MergeChecker",
    "Notification",
    "Notifier",
    "OpenPull",
    "OpenPulls",
    "OpenPullsReader",
    "Outcome",
    "PluginKind",
    "PluginLoadError",
    "PublishRequest",
    "PublishResult",
    "Publisher",
    "PublisherAuthError",
    "PublisherError",
    "PublisherUnavailable",
    "PullRequest",
    "PullRequestState",
    "QuotaSignal",
    "QuotaWindow",
    "RepoNotReachable",
    "RepoReader",
    "RunContext",
    "Runner",
    "RunnerProbe",
    "RunnerRequest",
    "RunnerResult",
    "SecretResolver",
    "SecretValue",
    "TrackerAdapter",
    "TrackerError",
    "TrackerNotFound",
    "TrackerUnavailable",
    "UnknownPluginError",
    "Usage",
    "WorkItem",
    "WorkflowPushRefused",
    "auth_flag_name",
    "auth_key",
    "available",
    "config_model",
    "load",
    "merge_check",
    "validate_config",
]

# ------------------------------------------------------------------------------------------ errors


class TrackerUnavailable(Exception):
    """Transport, 5xx or rate-limit error: retried, never treated as an answer (SPEC §5.1)."""


class TrackerError(Exception):
    """Permanent tracker error (bad config, 4xx)."""


class TrackerNotFound(TrackerError):
    """The tracker no longer has what was asked for (HTTP 404 or 410): a deleted issue, say."""


class PublisherError(Exception):
    """Publishing failed (push refused, pull request could not be opened, remote unreachable)."""


class PublisherAuthError(PublisherError):
    """The publisher's credentials are missing, expired or lack a needed right."""


class PublisherUnavailable(PublisherError):
    """The forge cannot serve the request now but may later: a used-up or secondary rate limit,
    a server error (5xx) or no connection. ``retry_after_s`` is how long the forge asked to wait
    (from its reset time or ``Retry-After``), or None when it named no time. The job flow waits
    and publishes again (``docs/outages.md``)."""

    def __init__(self, message: str, retry_after_s: float | None = None) -> None:
        self.retry_after_s = None if retry_after_s is None else max(0.0, float(retry_after_s))
        super().__init__(message)


class RepoNotReachable(PublisherError):
    """The forge has no such repository for these credentials: it does not exist, or they are not
    allowed on it (GitHub answers "not found" to both). The message says which, when known."""


class WorkflowPushRefused(PublisherError):
    """The result changes CI workflow files and the worker may not push those. ``paths`` lists
    them. Permanent: the same token would be refused again."""

    def __init__(self, paths: Sequence[str]) -> None:
        self.paths = list(paths)
        super().__init__(f"push of workflow files refused: {', '.join(self.paths)}")


# ------------------------------------------------------------------------------------ shared types


def auth_key(runner: str, credentials: str | None = None) -> str:
    """The key of a runner's login state on a machine (probe cache, sticky auth flag): the runner
    name for the machine's login, ``<name>|<reference>`` for an API key reference, so that a bad
    key never blocks the host-login jobs of that runner, nor the reverse. Never a secret value."""
    if not credentials or credentials == "host_login":
        return runner
    return f"{runner}|{credentials}"


def auth_flag_name(runner: str, credentials: str | None = None) -> str:
    """:func:`auth_key` as a file name (``<state_dir>/auth_failed/<this>``): the reference is
    replaced by a short digest, as it may hold ``/``."""
    if not credentials or credentials == "host_login":
        return runner
    return f"{runner}~{hashlib.sha256(credentials.encode()).hexdigest()[:12]}"


class CheckResult(BaseModel):
    """Answer of a ``healthcheck()``."""

    model_config = ConfigDict(frozen=True)

    ok: bool
    detail: str = ""


# ----------------------------------------------------------------------------------------- tracker


@runtime_checkable
class TrackerAdapter(Protocol):
    """Access to one tracker instance. Runs only on the bridge (SPEC §5.1).

    Every write method is idempotent for the same arguments, so that it is safe to call again after
    a crash at any point. Raise :class:`TrackerUnavailable` for transport, 5xx and rate-limit
    errors, and :class:`TrackerError` for permanent ones.
    """

    name: str
    """Config name of this instance."""

    def list_ready(self, limit: int) -> list[WorkItem]:
        """Items that may start now, best first.

        When more than ``limit`` items are ready, the result should still hold the best items of
        every project, so intake can give each project its fair share.

        Must not return items that carry an active claim or a blocked marker, and must fill
        ``runs``, ``attempts`` and ``infra_failures`` from the item's markers.
        """
        ...

    def list_claimed(self) -> list[WorkItem]:
        """Items claimed by torca (claimed, running, in_review), for reconcile.

        Each carries its active claim id in ``extra["claim_id"]``.
        """
        ...

    def get(self, ref: ItemRef) -> WorkItem | None:
        """Current view of one item, or ``None`` if it no longer exists."""
        ...

    def claim(self, item: WorkItem, claim_id: str, run: int) -> ClaimResult:
        """Move the item to ``claimed`` and record a run marker with ``claim_id`` and ``run``.

        Allowed from ``ready`` and from the retry hold. Calling again with the same ``claim_id``
        returns ``ok=True`` without a second marker.
        """
        ...

    def confirm_claim(self, ref: ItemRef, claim_id: str) -> bool:
        """True only if ``claim_id`` is the winning active claim; losers remove their marker."""
        ...

    def set_state(self, ref: ItemRef, state: ItemState, note: str = "") -> None:
        """Map a torca state to the tracker's own."""
        ...

    def comment(self, ref: ItemRef, body_md: str, dedup_key: str) -> None:
        """Post a comment once per ``dedup_key``."""
        ...

    def link_pr(self, ref: ItemRef, pr_url: str) -> None:
        """Attach the pull request to the item."""
        ...

    def release(
        self,
        ref: ItemRef,
        claim_id: str,
        to: Literal["ready", "blocked", "retry"],
        reason_md: str,
        counted: Literal["attempt", "infra", "none"],
    ) -> None:
        """End the run that holds ``claim_id`` and record how it counts.

        ``to="retry"`` keeps the item held by torca (not listed as ready) until the next claim.
        """
        ...

    def healthcheck(self) -> CheckResult:
        """Cheap authenticated call, for ``doctor`` and the ``tracker_down`` pause."""
        ...


# ------------------------------------------------------------------------------------------ runner


class RunnerRequest(BaseModel):
    """What the core asks a runner to do: one agent session (SPEC §5.2)."""

    model_config = ConfigDict(frozen=True)

    job_key: str
    workspace: Path
    """The repository checkout; the only writable tree the agent should need."""
    prompt: str
    model: str | None = None
    """Opaque to the core."""
    limits: Limits
    options: dict[str, Any] = Field(default_factory=dict)
    """Runner-specific, validated by the runner."""
    log_dir: Path


class RunnerResult(BaseModel):
    """What a runner returns: typed evidence of how the session ended (SPEC §5.2).

    ``error_kind`` is the runner's own code (for example ``error_max_turns``); ``raw`` is the
    unmodified payload the outcome was derived from, kept for ``logs/`` and fixtures. It may hold
    anything the agent produced, so write it only to the redacted log.
    """

    outcome: Outcome
    detail: str
    cause: Cause | None = None
    """Why the run ended, where torca decides on it (``JobResult.cause``); ``detail`` is for people.
    A runner that sets none is read from its ``detail`` as an older worker's result would be."""
    cause_paths: list[str] = Field(default_factory=list)
    """The files of :attr:`Cause.MERGE_CONFLICT` (``JobResult.cause_paths``)."""
    summary_md: str = ""
    usage: Usage = Field(default_factory=Usage)
    quota: QuotaSignal | None = None
    windows: list[QuotaWindow] = Field(default_factory=list)
    """The latest numbers seen per usage window during the run (any outcome); may be empty."""
    error_kind: str | None = None
    session_ref: str | None = None
    runner_version: str | None = None
    raw: dict[str, Any] | None = None


class RunnerProbe(BaseModel):
    """Answer of ``Runner.probe()``: is the agent usable here, without spending quota."""

    available: bool
    """The package or binary is present and importable."""
    version: str | None = None
    authenticated: bool | None = None
    """``None`` means it cannot be told without spending quota."""
    detail: str = ""


class HomeBind(BaseModel):
    """A folder under the service user's home that the agent needs (R28 (5)).

    ``path`` is under the home (``~`` allowed, for example ``~/.codex``). ``writable`` is for
    agents that refresh their tokens in place; otherwise the folder is read-only to the agent.
    """

    model_config = ConfigDict(frozen=True)

    path: str
    writable: bool = False


class CredentialPlan(BaseModel):
    """How the core must prepare the agent's environment; applied without knowing what it means.

    ``env`` maps variable names to secret references (``env:`` or ``file:``), never to values.
    ``keep_home`` runs the agent with the service user's real ``HOME`` (host login). ``binds``
    lists home folders the agent needs; only the sandbox uses them (M2-E6-S1b).
    """

    model_config = ConfigDict(frozen=True)

    keep_home: bool = False
    env: dict[str, str] = Field(default_factory=dict)
    binds: list[HomeBind] = Field(default_factory=list)


@dataclass(frozen=True)
class RunContext:
    """What the core gives a runner for one run.

    ``process`` owns process groups, timeout, kill, log capture and redaction. ``emit(type, data)``
    reports a small event (for example a progress line or a quota warning); ``data`` holds no
    secrets. ``cancel_requested()`` is true once the job is to stop.

    ``log_lines(text)`` writes ``text`` (one or more lines, already redacted by the caller) to the
    job's run log, which the web and ``torca jobs logs --follow`` read while the job runs. It is
    not a job event, and it never raises. Without a ``log_sink`` it does nothing.
    """

    process: ProcessHost
    emit: Callable[[str, Mapping[str, Any]], None]
    cancel_requested: Callable[[], bool]
    log_dir: Path
    log_sink: Callable[[str], None] | None = None

    def log_lines(self, text: str) -> None:
        """Send ``text`` to the run log (see the class doc); errors are swallowed."""
        if self.log_sink is not None and text:
            with contextlib.suppress(Exception):  # a broken run log must not end the session
                self.log_sink(text)


@runtime_checkable
class Runner(Protocol):
    """Starts one agent session and returns typed evidence (SPEC §5.2)."""

    def probe(self) -> RunnerProbe:
        """Is the agent available, which version, is it logged in. Spends no meaningful quota."""
        ...

    def credentials(self) -> CredentialPlan:
        """What the agent needs from the environment. torca never copies a login."""
        ...

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        """Run one session to its end and map the evidence to a :class:`RunnerResult`."""
        ...


# -------------------------------------------------------------------------------------- publisher

PullRequestState = Literal["open", "merged", "closed", "none"]


class PublishRequest(BaseModel):
    """What to publish: the result branch and, for forges, its pull request (SPEC §5.3)."""

    model_config = ConfigDict(frozen=True)

    repo: RepoRef
    branch: str
    base: str
    title: str
    body_md: str = ""
    draft: bool = False
    labels: list[str] = Field(default_factory=list)
    open_pr: bool = True
    push_to: str | None = None
    """Push onto this existing branch (fast-forward only) and open no new pull request."""


class PublishResult(BaseModel):
    """Where the result went."""

    branch: str
    commit: str
    pr_url: str | None = None


class PullRequest(BaseModel):
    """A pull request as the forge reports it."""

    url: str
    number: int | None = None
    head: str
    state: PullRequestState = "open"
    updated_at: datetime | None = None


@runtime_checkable
class Publisher(Protocol):
    """Gets the result out of the workspace and reports pull request state (SPEC §5.3).

    ``git_auth``, ``publish`` run on pool hosts; ``find_pr``, ``pr_state`` and ``healthcheck`` also
    run on the bridge, with a read token. Raise :class:`PublisherAuthError` for credential
    problems and :class:`PublisherError` for everything else.
    """

    def git_auth(self, repo: RepoRef) -> SecretValue | None:
        """The token for git over HTTPS, or ``None`` when the remote needs none.

        The caller hands it to git through an askpass helper; it must never be written into the
        workspace or its ``.git/config``.
        """
        ...

    def publish(self, req: PublishRequest) -> PublishResult:
        """Push the result branch and find or open the pull request (idempotent per head)."""
        ...

    def find_pr(self, repo: RepoRef, head: str) -> PullRequest | None:
        """The pull request for ``head``, or ``None``."""
        ...

    def pr_state(self, repo: RepoRef, head: str) -> PullRequestState:
        """``open``, ``merged``, ``closed``, or ``none`` when there is no pull request."""
        ...

    def healthcheck(self) -> CheckResult:
        """Remote reachable and token valid with the needed rights."""
        ...


class MergeCheck(BaseModel):
    """Would a result still merge into its base branch? (``docs/landing.md``)

    ``conflict`` lists the conflicted ``paths`` when the publisher can name them (empty when it
    cannot, as on GitHub). ``unknown`` means "no answer yet": look again next pass; ``detail``
    says why.
    """

    model_config = ConfigDict(frozen=True)

    status: Literal["clean", "conflict", "unknown"]
    paths: list[str] = Field(default_factory=list)
    detail: str = ""

    @classmethod
    def clean(cls) -> MergeCheck:
        return cls(status="clean")

    @classmethod
    def conflict(cls, paths: list[str] | None = None) -> MergeCheck:
        return cls(status="conflict", paths=list(paths or []))

    @classmethod
    def unknown(cls, detail: str) -> MergeCheck:
        return cls(status="unknown", detail=detail)


@runtime_checkable
class RepoReader(Protocol):
    """The optional publisher method that looks at a repository with the Bridge's read access.

    Not part of :class:`Publisher`: a publisher without it still is one, and a new repository of
    it is used without the check.
    """

    def default_branch(self, repo: RepoRef) -> str | None:
        """The default branch of ``repo``; ``None`` when the forge names none (an empty
        repository). Raises :class:`RepoNotReachable` when it is not there or not allowed,
        :class:`PublisherUnavailable` when the forge cannot answer now, and
        :class:`PublisherAuthError` when the credentials themselves are missing or refused."""
        ...


@runtime_checkable
class MergeChecker(Protocol):
    """The optional publisher method of the landing step (R2-LAND-DETECT); read access only.

    Not part of :class:`Publisher`, so a publisher without it still is one: :func:`merge_check`
    answers ``None`` for it and the step skips its projects.
    """

    def base_head(self, repo: RepoRef, base: str) -> str:
        """The commit ``base`` points at now (one cheap read)."""
        ...

    def merge_check(
        self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None
    ) -> MergeCheck | None:
        """Would ``head`` merge cleanly into ``base``? ``pr_url`` is the result's pull request,
        when the caller knows it. ``None`` means this publisher cannot tell."""
        ...


def merge_check(
    publisher: object, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None
) -> MergeCheck | None:
    """``publisher.merge_check(...)``, or ``None`` when the publisher has no such method."""
    if not isinstance(publisher, MergeChecker):
        return None
    return publisher.merge_check(repo, head, base, pr_url=pr_url)


class Landed(BaseModel):
    """Is a result's work already in the base branch? (``docs/landing.md``)

    ``landed`` is proof: the result's head is an ancestor of the base, a pull request merged into
    the base contains the result's head commit, or every file the result changed is identical in
    the base. ``ref`` then names the commit or pull request that carries the work.
    ``not_landed`` means the check ran and the base does not have all of it. ``unknown`` means
    it could not be told; callers treat it like ``not_landed``, never as proof.
    """

    model_config = ConfigDict(frozen=True)

    status: Literal["landed", "not_landed", "unknown"]
    ref: str = ""
    detail: str = ""

    @classmethod
    def yes(cls, ref: str, detail: str = "") -> Landed:
        return cls(status="landed", ref=ref, detail=detail)

    @classmethod
    def no(cls, detail: str = "") -> Landed:
        return cls(status="not_landed", detail=detail)

    @classmethod
    def unknown(cls, detail: str) -> Landed:
        return cls(status="unknown", detail=detail)


@runtime_checkable
class LandedChecker(Protocol):
    """The optional publisher methods that answer :class:`Landed` (read access only), and close
    the old pull request of a result that landed another way (write access, best effort)."""

    def landed(self, repo: RepoRef, head: str, base: str, *, pr_url: str | None = None) -> Landed:
        """Is the work of branch ``head`` (pull request ``pr_url``) already in ``base``?"""
        ...

    def landed_commit(self, repo: RepoRef, sha: str, base: str) -> Landed:
        """Is commit ``sha`` part of a pull request that was merged into ``base``?"""
        ...

    def close_landed(self, repo: RepoRef, pr_url: str, ref: str) -> None:
        """Close ``pr_url`` with a comment that ``ref`` carries its work. Open ones only."""
        ...


class OpenPull(BaseModel):
    """One open pull request in an :class:`OpenPulls` snapshot."""

    model_config = ConfigDict(frozen=True)

    number: int
    url: str
    head: str
    """The head branch (same repository only; pull requests from forks are left out)."""
    head_sha: str = ""
    base: str
    draft: bool = False
    mergeable: Literal["clean", "conflict", "unknown"] = "unknown"
    """``unknown``: the forge has not computed it yet, or the snapshot cannot tell."""
    updated_at: datetime | None = None
    title: str = ""
    """Text from outside: redacted and cut by the reader, shown as text only."""
    author: str = ""
    """The login of whoever opened it (``""`` when the forge does not say)."""
    labels: list[str] = Field(default_factory=list)
    review_decision: Literal[
        "approved", "changes_requested", "review_required", "none", "unknown"
    ] = "unknown"
    """``none``: no review is required. ``unknown``: the snapshot cannot tell."""
    checks: Literal["green", "pending", "red", "none", "unknown"] = "unknown"
    """The combined checks of the head commit; ``none``: it has none; ``unknown``: the snapshot
    cannot tell (then ask :meth:`~torca.forges.Forge.check_status`)."""


class OpenPulls(BaseModel):
    """Every open pull request of one repository, all base branches, read at one moment.

    A snapshot is complete: a reader that could not read every page raises instead of returning one.
    ``base_heads`` maps a base branch to its commit where the read gave it (only bases with an open
    pull request; none from a REST fallback); ``mergeable_known`` is False when the read cannot tell
    ``mergeable`` at all (then every pull request says ``unknown`` and a caller asks as before).
    """

    model_config = ConfigDict(frozen=True)

    pulls: list[OpenPull] = Field(default_factory=list)
    base_heads: dict[str, str] = Field(default_factory=dict)
    mergeable_known: bool = True

    def with_head(self, head: str, base: str | None = None) -> OpenPull | None:
        """The open pull request of branch ``head`` (into ``base`` when given), else None."""
        return next(
            (p for p in self.pulls if p.head == head and (base is None or p.base == base)), None
        )

    def with_url(self, url: str) -> OpenPull | None:
        """The open pull request at ``url``, else None."""
        return next((p for p in self.pulls if p.url == url), None)


@runtime_checkable
class OpenPullsReader(Protocol):
    """The optional forge method that reads all open pull requests of a repository at once
    (BRIDGE-GITHUB-READS). The Bridge reads it once per repository and pass instead of asking
    about every waiting ticket; a publisher without it is asked per ticket as before."""

    def open_pulls(self, repo: RepoRef) -> OpenPulls:
        """The complete snapshot, or raise :class:`PublisherError` (never a partial list)."""
        ...


# --------------------------------------------------------------------------------------- notifier


class Notification(BaseModel):
    """One notice for a person (SPEC §5.4). ``kind`` is the fixed list, Release 2 kinds included."""

    model_config = ConfigDict(frozen=True)

    kind: Literal[
        "quota_pause",
        "resumed",
        "host_offline",
        "auth_expired",
        "route_starved",
        "blocked",
        "flag",
        "verify_pause",
        "budget_reached",
        "gate_failed",
        "forge_down",
        "feeder_down",
        "disk_pressure",
        "host_forgotten",
        "version_skew",
        "merge_conflict",
        "merge_rebuilt",
        "work_stuck",
        "queue_idle",
    ]
    severity: Literal["info", "warning", "error"]
    title: str
    body_md: str = ""
    links: dict[str, str] = Field(default_factory=dict)
    dedup_key: str
    """The same key within the cooldown is sent once (done by the core)."""
    facts: dict[str, str] = Field(default_factory=dict)


@runtime_checkable
class Notifier(Protocol):
    """One delivery channel. A broken channel never fails a flow (SPEC §5.4)."""

    def send(self, n: Notification) -> bool:
        """Deliver ``n``. Must not raise for delivery failures: return ``False``."""
        ...

    def healthcheck(self) -> CheckResult:
        """Can this channel deliver?"""
        ...


# -------------------------------------------------------------------------------- built-in table

PluginKind = Literal["tracker", "runner", "publisher", "notifier"]

TRACKERS: dict[str, str] = {
    "tickets": "torca.trackers.tickets.TicketsTracker",
}

#: Where the plug-ins of each discovered kind live.
_PACKAGES: dict[str, str] = {
    "runner": "torca.runners",
    "publisher": "torca.publishers",
    "notifier": "torca.notifiers",
}
#: Plug-ins listed by hand: the fakes, whose code lives in ``torca_testing``.
_REGISTERED: dict[str, dict[str, str]] = {
    "runner": {"fake": "torca_testing.fake_runner.FakeRunner"},
    "publisher": {"fake": "torca_testing.fake_publisher.FakePublisher"},
    "notifier": {"fake": "torca_testing.fake_notifier.FakeNotifier"},
}


#: Types that are packages of this repository (``plugins/``), not part of the core wheel: by kind,
#: the type and the package that provides it.
PLUGIN_PACKAGES: dict[str, dict[str, str]] = {
    "runner": {
        "codex_cli": "torca-runner-codex",
        "gemini_cli": "torca-runner-gemini",
        "shell": "torca-runner-shell",
    },
    "publisher": {
        "gitea": "torca-forge-gitea",
        "gitlab": "torca-forge-gitlab",
    },
    "tracker": {
        "github_issues": "torca-tracker-github-issues",
    },
}

#: The entry-point group of installed packages, by kind (``<type> = "module:Class"``). A forge is
#: a publisher: it is in ``torca.publishers``.
ENTRY_POINT_GROUPS: dict[str, str] = {
    "runner": "torca.runners",
    "publisher": "torca.publishers",
    "tracker": "torca.trackers",
}
#: The runner group, kept for the code that names it.
RUNNER_ENTRY_POINTS = ENTRY_POINT_GROUPS["runner"]

#: A tracker that needs a deployment of its own on the Bridge names its flow here:
#: ``<tracker type> = "module:flow"``. The Bridge serves it for every configured tracker of the
#: type, on the intake interval, with a concurrency limit of 1.
TRACKER_FLOW_ENTRY_POINTS = "torca.tracker_flows"


#: Where torca and the packages of ``plugins/`` are installed from.
REPOSITORY = "https://github.com/torcahq/torca"


def how_to_install(package: str) -> str:
    """How a plug-in package gets into the environment torca itself runs in.

    The packages of ``plugins/`` are not on PyPI, where anybody could take such a name: the hint
    installs them from the repository, never by their bare name.
    """
    from torca import __version__

    ref = f"v{__version__}" if re.fullmatch(r"\d+\.\d+\.\d+", __version__) else "<ref>"
    source = f"git+{REPOSITORY}@{ref}"
    return (
        "install it together with torca-cli from the repository, keeping the extras and the other "
        "--with packages you use (`uv tool list --show-extras --show-with` shows them): "
        f"`uv tool install --force 'torca-cli @ {source}' "
        f"--with '{package} @ {source}#subdirectory=plugins/{package}'`"
    )


def install_hint(kind: str, type: str) -> str:
    """A hint to install the package of a type that is a plug-in package, else ``""``."""
    package = PLUGIN_PACKAGES.get(kind, {}).get(type)
    return f"; {how_to_install(package)}" if package else ""


def missing_package(kind: str, type: str) -> str | None:
    """The package to install for a ``type`` of ``kind`` that is not available, or ``None``."""
    if kind not in PLUGIN_PACKAGES or type in _table(kind):
        return None
    return PLUGIN_PACKAGES[kind].get(type)


def not_installed_message(kind: str, type: str) -> str | None:
    """The config error for a ``type`` of a package that is not installed, or ``None``."""
    package = missing_package(kind, type)
    if package is None:
        return None
    return f'{kind} type "{type}" is not installed: {how_to_install(package)}'


class UnknownPluginError(ValueError):
    """A config names a plug-in type that is not in the table."""


class PluginLoadError(ImportError):
    """A known plug-in could not be imported (missing module or optional dependency)."""


class DuplicatePluginError(PluginLoadError):
    """Two plug-ins of one kind declare the same ``PLUGIN_NAME``."""


#: Filled at import by :func:`_fill_tables` (see the module docstring); discovery reads source only.
RUNNERS: dict[str, str] = {}
PUBLISHERS: dict[str, str] = {}
NOTIFIERS: dict[str, str] = {}

_TABLES: dict[str, dict[str, str]] = {
    "tracker": TRACKERS,
    "runner": RUNNERS,
    "publisher": PUBLISHERS,
    "notifier": NOTIFIERS,
}


def available(kind: PluginKind) -> list[str]:
    """The type names of ``kind``, sorted. Imports no plug-in."""
    return sorted(_table(kind))


def load(kind: PluginKind, type: str) -> Callable[..., object]:
    """Import and return the plug-in class (not an instance) for ``type``.

    Raises :class:`UnknownPluginError` (naming every available type) for an unknown type, and
    :class:`PluginLoadError` when the module or one of its dependencies cannot be imported.
    """
    table = _table(kind)
    path = table.get(type)
    if path is None:
        raise UnknownPluginError(
            f"unknown {kind} type {type!r}; available: {', '.join(sorted(table))}"
            f"{install_hint(kind, type)}"
        )
    module_name, _, attr = path.rpartition(".")
    try:
        cls: Callable[..., object] = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as exc:
        hint = (
            f"; {how_to_install('torca-testing')}"
            if module_name.startswith("torca_testing")
            else ""
        )
        raise PluginLoadError(f"cannot load {kind} type {type!r} from {path}: {exc}{hint}") from exc
    return cls


def config_model(kind: PluginKind, type: str) -> type[BaseModel] | None:
    """The plug-in's nested ``Config`` model, or ``None`` when it declares none.

    Imports the plug-in (:func:`load`), so it raises what :func:`load` raises.
    """
    model = getattr(load(kind, type), "Config", None)
    if inspect.isclass(model) and issubclass(model, BaseModel):
        return model
    return None


def validate_config(
    kind: PluginKind, type: str, keys: Mapping[str, Any] | None
) -> BaseModel | None:
    """Check ``type`` names a plug-in and validate ``keys`` against its ``Config``.

    Returns the validated ``Config``, or ``None`` when the plug-in declares none; then any key is
    refused as unknown. Raises ``ValueError`` only (a :class:`pydantic.ValidationError` whose
    locations are the keys, or :class:`UnknownPluginError`), also for a plug-in that cannot be
    imported, so that a config model can call it from a validator.
    """
    try:
        model = config_model(kind, type)
    except PluginLoadError as exc:
        raise ValueError(str(exc)) from None
    keys = dict(keys or {})
    if model is not None:
        return model.model_validate(keys)
    if keys:
        raise ValidationError.from_exception_data(
            f"{kind} {type}",
            [InitErrorDetails(type="extra_forbidden", loc=(key,), input=None) for key in keys],
        )
    return None


def _table(kind: str) -> dict[str, str]:
    try:
        table = _TABLES[kind]
    except KeyError:
        raise UnknownPluginError(
            f"unknown plug-in kind {kind!r}; known: {', '.join(sorted(_TABLES))}"
        ) from None
    return table


def _fill_tables() -> None:
    for kind in _TABLES:
        found = _discover(_PACKAGES[kind]) if kind in _PACKAGES else {}
        if kind in ENTRY_POINT_GROUPS:
            found = _merge_entry_points(kind, found, _entry_points(ENTRY_POINT_GROUPS[kind], kind))
        _TABLES[kind].update(_merge(kind, found, _REGISTERED.get(kind, {})))


def _entry_points(group: str = "torca.runners", kind: str = "runner") -> dict[str, str]:
    """``{type: "module.Class"}`` of the installed entry points of ``group`` (not imported)."""
    out: dict[str, str] = {}
    for ep in importlib.metadata.entry_points(group=group):
        module, _, attr = ep.value.partition(":")
        if not attr:
            raise PluginLoadError(
                f"entry point {ep.name!r} ({ep.value}) is not of the form module:Class"
            )
        dotted = f"{module}.{attr.strip()}"
        if out.get(ep.name, dotted) != dotted:
            raise DuplicatePluginError(
                f"two {kind} entry points named {ep.name!r}: {out[ep.name]} and {dotted}"
            )
        out[ep.name] = dotted
    return out


def tracker_flows() -> dict[str, str]:
    """``{tracker type: "module.flow"}`` of the installed ``torca.tracker_flows`` entry points."""
    return _entry_points(TRACKER_FLOW_ENTRY_POINTS, "tracker flow")


def load_tracker_flow(type: str) -> Any:  # noqa: ANN401 - a Prefect flow, which core does not type
    """Import the flow of the tracker ``type`` (:func:`tracker_flows`), or ``None`` without one."""
    path = tracker_flows().get(type)
    if path is None:
        return None
    module_name, _, attr = path.rpartition(".")
    try:
        return getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as exc:
        raise PluginLoadError(
            f"cannot load the flow of tracker type {type!r} from {path}: {exc}"
        ) from exc


def _merge_entry_points(
    kind: str, found: dict[str, str], installed: dict[str, str]
) -> dict[str, str]:
    table = dict(found)
    for name, path in installed.items():
        existing = table.get(name) or _TABLES[kind].get(name)
        if existing is not None and existing != path:
            raise DuplicatePluginError(f"two {kind} plug-ins named {name!r}: {existing} and {path}")
        table[name] = path
    return table


def _merge(kind: str, found: dict[str, str], registered: dict[str, str]) -> dict[str, str]:
    table = dict(found)
    for name, path in registered.items():
        if name in table:
            raise DuplicatePluginError(
                f"two {kind} plug-ins named {name!r}: {table[name]} and {path}"
            )
        table[name] = path
    return table


def _discover(package: str) -> dict[str, str]:
    """``{PLUGIN_NAME: "module.Class"}`` for the classes of ``package`` that declare a name.

    Reads the source of every module (sub-packages included) without importing it.
    """
    spec = importlib.util.find_spec(package)
    if spec is None or not spec.submodule_search_locations:
        return {}
    found: dict[str, str] = {}
    for root in spec.submodule_search_locations:
        base = Path(root)
        for path in sorted(base.rglob("*.py")):
            parts = path.relative_to(base).with_suffix("").parts
            if parts[-1] == "__init__":
                parts = parts[:-1]
            if not all(part.isidentifier() for part in parts):
                continue
            module = ".".join((package, *parts))
            for name, cls in _declared_plugins(path):
                dotted = f"{module}.{cls}"
                if name in found:
                    raise DuplicatePluginError(
                        f"two plug-ins named {name!r} in {package}: {found[name]} and {dotted}"
                    )
                found[name] = dotted
    return found


def _declared_plugins(path: Path) -> list[tuple[str, str]]:
    """``(PLUGIN_NAME, class name)`` for each top-level class of ``path`` that sets one."""
    try:
        tree = ast.parse(path.read_bytes(), filename=str(path))
    except (OSError, SyntaxError, ValueError) as exc:
        raise PluginLoadError(f"cannot read plug-in module {path}: {exc}") from exc
    out = []
    for node in tree.body:
        if _sets_plugin_name(node):
            raise PluginLoadError(f"{path}: set PLUGIN_NAME inside the plug-in class")
        if not isinstance(node, ast.ClassDef):
            continue
        for stmt in node.body:
            value = getattr(stmt, "value", None)
            if (
                _sets_plugin_name(stmt)
                and isinstance(value, ast.Constant)
                and isinstance(value.value, str)
            ):
                out.append((value.value, node.name))
    return out


def _sets_plugin_name(stmt: ast.stmt) -> bool:
    """Whether ``stmt`` assigns ``PLUGIN_NAME`` (``=``, annotated or one of several targets)."""
    if isinstance(stmt, ast.Assign):
        targets = stmt.targets
    elif isinstance(stmt, ast.AnnAssign):
        targets = [stmt.target]
    else:
        return False
    return any(isinstance(t, ast.Name) and t.id == "PLUGIN_NAME" for t in targets)


_fill_tables()
