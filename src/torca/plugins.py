"""Plug-in interfaces and the built-in table (SPEC §5, R31).

Core code and plug-ins share the Protocols and types defined here. Release 1 has no entry points
and no ``api_version`` check: plug-ins are found by type name in the tables :data:`TRACKERS`,
:data:`RUNNERS`, :data:`PUBLISHERS` and :data:`NOTIFIERS`, whose values are dotted paths that
:func:`load` imports only on use. So ``available`` never imports a plug-in, and a runner that needs
an optional dependency (``claude_agent``) costs nothing until it is used. Adding a runner or a
tracker later is one new module and one table line.

Import boundary: a plug-in module may import only ``torca.contracts`` and ``torca.plugins`` (not
enforced by a test before Release 2). Everything a plug-in needs from elsewhere is therefore
re-exported here: :class:`Outcome`, the item types a tracker returns, and the secret types. Do not
import ``torca.model`` or ``torca.config`` from a plug-in.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.contracts.parts import ItemRef, Limits, QuotaSignal, QuotaWindow, Usage
from torca.host.process import ProcessHost
from torca.model import ClaimResult, Counted, ItemState, Outcome, WorkItem

__all__ = [
    "NOTIFIERS",
    "PUBLISHERS",
    "RUNNERS",
    "TRACKERS",
    "CheckResult",
    "ClaimResult",
    "Counted",
    "CredentialPlan",
    "HomeBind",
    "ItemRef",
    "ItemState",
    "Notification",
    "Notifier",
    "Outcome",
    "PluginKind",
    "PluginLoadError",
    "PublishRequest",
    "PublishResult",
    "Publisher",
    "PublisherAuthError",
    "PublisherError",
    "PullRequest",
    "PullRequestState",
    "QuotaSignal",
    "QuotaWindow",
    "RunContext",
    "Runner",
    "RunnerProbe",
    "RunnerRequest",
    "RunnerResult",
    "SecretResolver",
    "SecretValue",
    "TrackerAdapter",
    "TrackerError",
    "TrackerUnavailable",
    "UnknownPluginError",
    "Usage",
    "WorkItem",
    "available",
    "load",
]

# ------------------------------------------------------------------------------------------ errors


class TrackerUnavailable(Exception):
    """Transport, 5xx or rate-limit error: retried, never treated as an answer (SPEC §5.1)."""


class TrackerError(Exception):
    """Permanent tracker error (bad config, 4xx)."""


class PublisherError(Exception):
    """Publishing failed (push refused, pull request could not be opened, remote unreachable)."""


class PublisherAuthError(PublisherError):
    """The publisher's credentials are missing, expired or lack a needed right."""


# ------------------------------------------------------------------------------------ shared types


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
    """

    process: ProcessHost
    emit: Callable[[str, Mapping[str, Any]], None]
    cancel_requested: Callable[[], bool]
    log_dir: Path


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


# --------------------------------------------------------------------------------------- notifier


class Notification(BaseModel):
    """One notice for a person (SPEC §5.4; the fixed list of Release 1)."""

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
RUNNERS: dict[str, str] = {
    "claude_agent": "torca.runners.claude_agent.runner.ClaudeAgentRunner",
    "fake": "torca.runners.fake.FakeRunner",
}
PUBLISHERS: dict[str, str] = {
    "github": "torca.publishers.github.GithubPublisher",
    "repos": "torca.publishers.repos.ReposPublisher",
    "fake": "torca.publishers.fake.FakePublisher",
}
NOTIFIERS: dict[str, str] = {
    "stdout": "torca.notifiers.stdout.StdoutNotifier",
    "command": "torca.notifiers.command.CommandNotifier",
    "fake": "torca.notifiers.fake.FakeNotifier",
}

_TABLES: dict[str, dict[str, str]] = {
    "tracker": TRACKERS,
    "runner": RUNNERS,
    "publisher": PUBLISHERS,
    "notifier": NOTIFIERS,
}


class UnknownPluginError(ValueError):
    """A config names a plug-in type that is not in the table."""


class PluginLoadError(ImportError):
    """A known plug-in could not be imported (missing module or optional dependency)."""


def available(kind: PluginKind) -> list[str]:
    """The type names of ``kind``, sorted. Imports nothing."""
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
        )
    module_name, _, attr = path.rpartition(".")
    try:
        cls: Callable[..., object] = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as exc:
        raise PluginLoadError(f"cannot load {kind} type {type!r} from {path}: {exc}") from exc
    return cls


def _table(kind: str) -> dict[str, str]:
    try:
        return _TABLES[kind]
    except KeyError:
        raise UnknownPluginError(
            f"unknown plug-in kind {kind!r}; known: {', '.join(sorted(_TABLES))}"
        ) from None
