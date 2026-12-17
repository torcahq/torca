"""Trusted-trigger check for GitHub issues (SPEC §10.4 S3, Q14).

On a public repository anyone can open an issue and anyone with triage rights can label it, so a
label alone must not get code run on the pool. The rule: the person who last applied the ready
label must be listed in ``allowed_actors`` (case-insensitive) or have ``write``, ``maintain`` or
``admin`` permission on the repository. If that person cannot be determined, the issue is
untrusted (default deny), on every repository.

This module is pure logic over :class:`TrustLookups`; the GitHub HTTP client satisfies that
Protocol structurally, and the feeder decides what to do with the :class:`Verdict` (it posts the
comment from :func:`explain` for an untrusted issue).
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

__all__ = [
    "TRUSTED_PERMISSIONS",
    "LabelEvent",
    "TrustCheck",
    "TrustLookups",
    "Verdict",
    "explain",
]

TRUSTED_PERMISSIONS = frozenset({"admin", "maintain", "write"})
"""Repository permissions that make a labeller trusted."""

_UNKNOWN_ACTOR = "cannot tell who applied the label"


@dataclass(frozen=True, slots=True)
class LabelEvent:
    """One ``labeled`` or ``unlabeled`` event of an issue.

    ``actor`` is the login that applied or removed the label, or ``None`` when GitHub does not
    say (for example a deleted account)."""

    event: Literal["labeled", "unlabeled"]
    label: str
    actor: str | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class Verdict:
    """The result of :meth:`TrustCheck.check`.

    ``actor`` is the login that last applied the ready label, if known; ``reason`` says why the
    issue is or is not trusted, for logs and the dry run."""

    trusted: bool
    actor: str | None
    reason: str


class TrustLookups(Protocol):
    """What :class:`TrustCheck` needs from GitHub.

    Both methods may raise :class:`~torca.plugins.TrackerUnavailable` (transport, 5xx, rate
    limit) or :class:`~torca.plugins.TrackerError` (4xx, bad config)."""

    def label_events(self, repo: str, number: int) -> Sequence[LabelEvent]:
        """The label events of issue ``number`` in ``repo`` (``owner/name``), oldest first."""
        ...

    def permission(self, repo: str, login: str) -> str:
        """``login``'s permission on ``repo``: ``admin``, ``maintain``, ``write``, ``triage``,
        ``read`` or ``none``."""
        ...


class TrustCheck:
    """Decides whether the person who last applied an issue's ready label may trigger work.

    Call :meth:`new_pass` at the start of every feeder pass: permissions are cached for one pass
    only (one lookup per repository and login), so a permission change takes effect on the next
    pass.

    Lookup failures are not answers. A :class:`~torca.plugins.TrackerUnavailable` or
    :class:`~torca.plugins.TrackerError` raised by the lookups propagates unchanged from
    :meth:`check`; the caller skips that issue for this pass, posts no comment, and tries again on
    the next pass. A failed permission lookup is not cached.
    """

    def __init__(self, lookups: TrustLookups, *, allowed_actors: Collection[str]) -> None:
        self._lookups = lookups
        self._allowed = frozenset(a.casefold() for a in allowed_actors)
        self._permissions: dict[tuple[str, str], str] = {}

    def new_pass(self) -> None:
        """Forget the permissions looked up in the previous pass."""
        self._permissions.clear()

    def check(self, repo: str, number: int, ready_label: str) -> Verdict:
        """Whether issue ``number`` in ``repo`` was labelled ``ready_label`` by a trusted person.

        Only the most recent ``labeled`` event for ``ready_label`` counts (label names compare
        case-insensitively, as on GitHub). No such event, or an event without an actor, gives an
        untrusted verdict. Lookup errors propagate (see the class docstring)."""
        actor = self._last_labeller(repo, number, ready_label)
        if actor is None:
            return Verdict(trusted=False, actor=None, reason=_UNKNOWN_ACTOR)
        if actor.casefold() in self._allowed:
            return Verdict(trusted=True, actor=actor, reason=f"{actor} is in allowed_actors")
        permission = self._permission(repo, actor)
        if permission in TRUSTED_PERMISSIONS:
            return Verdict(
                trusted=True, actor=actor, reason=f"{actor} has {permission} permission on {repo}"
            )
        return Verdict(
            trusted=False,
            actor=actor,
            reason=f"{actor} has {permission or 'no'} permission on {repo} "
            "and is not in allowed_actors",
        )

    def _last_labeller(self, repo: str, number: int, ready_label: str) -> str | None:
        wanted = ready_label.casefold()
        applied = [
            (event.created_at, index, event.actor)
            for index, event in enumerate(self._lookups.label_events(repo, number))
            if event.event == "labeled" and event.label.casefold() == wanted
        ]
        if not applied:
            return None
        # Newest by time; for equal times the later one in the list wins.
        _, _, actor = max(applied, key=lambda e: (e[0], e[1]))
        return actor or None

    def _permission(self, repo: str, login: str) -> str:
        key = (repo.casefold(), login.casefold())
        cached = self._permissions.get(key)
        if cached is None:
            cached = self._lookups.permission(repo, login).casefold()
            self._permissions[key] = cached
        return cached


def explain(
    verdict: Verdict,
    repo: str,
    number: int,
    ready_label: str,
    allowed_actors: Collection[str],
) -> tuple[str, str]:
    """The comment for an untrusted issue and its dedup key.

    The body says why the issue was not started, who may trigger work, and how: a maintainer
    removes and re-applies the label. The key, ``untrusted:<repo>#<number>:<actor or ?>``, is the
    same for every pass, so the feeder posts the comment once per labeller."""
    who = f"`{verdict.actor}`" if verdict.actor else "an unknown account"
    lines = [
        f"torca did not start this issue: the `{ready_label}` label was applied by {who}, "
        "who may not trigger work here.",
        "",
        "Work starts only when the label is applied by someone with write, maintain or admin "
        "permission on this repository"
        + (
            ", or by one of: " + ", ".join(f"`{a}`" for a in sorted(allowed_actors)) + "."
            if allowed_actors
            else "."
        ),
        f"To run it, a maintainer removes the `{ready_label}` label and applies it again.",
    ]
    key = f"untrusted:{repo}#{number}:{verdict.actor or '?'}"
    return "\n".join(lines), key
