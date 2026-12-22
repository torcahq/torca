"""One open-pull-request snapshot per repository and read token per reconcile pass
(BRIDGE-GITHUB-READS, ``docs/landing.md`` "How often torca asks GitHub").

:class:`PassPulls` lives for one pass. It builds each publisher once, and reads the snapshot of a
(publisher, repository) when it is first needed (:meth:`PassPulls.snapshot`); the reconcile
pass's pull request check and the step ``landing_detect`` share it. Nothing is kept for the next
pass. A failed or deferred read is ``None``: callers skip those tickets this pass and never read
it as "closed" or "merged".

It also settles closed pull requests that a rebuild superseded (:func:`settled`): once the
answer is known it costs no call until the ticket gets another pull request, or the pull request
is in the open list again. After :data:`SETTLED_FOR` it is asked about once more, so that a pull
request opened (or reopened) and merged between two passes is noticed within a day.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Protocol, runtime_checkable

from torca.contracts.jobspec import RepoRef
from torca.plugins import (
    OpenPulls,
    OpenPullsReader,
    PluginLoadError,
    Publisher,
    PublisherError,
    PublisherUnavailable,
    UnknownPluginError,
)
from torca.redact import redact
from torca.store import Store

__all__ = ["REOPENED", "SETTLED", "SETTLED_FOR", "PassPulls", "reopen", "settle", "settled"]

_log = logging.getLogger(__name__)

SETTLED = "pr.settled"
"""A closed, superseded pull request: nothing more to ask about it (data ``pr_url``)."""
REOPENED = "pr.reopened"
"""A settled pull request was in the open list again: ask about it again once it leaves it."""
SETTLED_FOR = timedelta(days=1)
"""How long a settled pull request is not asked about."""


@runtime_checkable
class CallCounter(Protocol):
    """Optional: a publisher that counts its calls (``github``)."""

    def calls_made(self) -> tuple[int, str]: ...


def _repo_key(repo: RepoRef) -> str:
    return repo.url.strip().rstrip("/").removesuffix(".git").lower()


class PassPulls:
    """What one pass knows about pull requests: its publishers and their snapshots."""

    def __init__(self, build: Callable[[str], Publisher | None]) -> None:
        self._build = build
        self._publishers: dict[str, Publisher | None] = {}
        self._snapshots: dict[tuple[str, str], OpenPulls | None] = {}
        self._calls_at: dict[str, int] = {}
        self._failed: dict[tuple[str, str], PublisherError] = {}
        self._unbuilt: dict[str, str] = {}

    def publisher(self, name: str) -> Publisher | None:
        """The publisher ``[publishers.<name>]``, built once per pass (None if it cannot be)."""
        if name not in self._publishers:
            try:
                built = self._build(name)
            except (UnknownPluginError, PluginLoadError) as exc:
                _log.warning("reconcile: cannot build publisher %s: %s", name, exc)
                self._unbuilt[name] = redact(str(exc)) or type(exc).__name__
                built = None
            self._publishers[name] = built
            if isinstance(built, CallCounter):
                self._calls_at[name] = built.calls_made()[0]
        return self._publishers[name]

    def reads_snapshots(self, name: str) -> bool:
        return isinstance(self.publisher(name), OpenPullsReader)

    def snapshot(self, name: str, repo: RepoRef) -> OpenPulls | None:
        """The open pull requests of ``repo`` as publisher ``name`` sees them, read once per pass.
        ``None``: the read failed, was incomplete or was put off for the limit (logged once)."""
        key = (name, _repo_key(repo))
        if key not in self._snapshots:
            publisher = self.publisher(name)
            found: OpenPulls | None = None
            if isinstance(publisher, OpenPullsReader):
                try:
                    found = publisher.open_pulls(repo)
                except PublisherUnavailable as exc:
                    _log.info("reconcile: pull requests of %s not read now: %s", repo.url, exc)
                    self._failed[key] = exc
                except PublisherError as exc:
                    self._failed[key] = exc
                    _log.warning(
                        "reconcile: cannot read the pull requests of %s: %s",
                        repo.url,
                        redact(str(exc)),
                    )
            self._snapshots[key] = found
        return self._snapshots[key]

    def failure(self, name: str, repo: RepoRef) -> PublisherError | None:
        """Why the snapshot of ``repo`` by ``name`` is None in this pass, when a call failed."""
        return self._failed.get((name, _repo_key(repo)))

    def build_failure(self, name: str) -> str | None:
        """Why publisher ``name`` could not be built in this pass (redacted)."""
        return self._unbuilt.get(name)

    def log_calls(self) -> None:
        """One debug line: the calls each publisher made in this pass, and what is left."""
        parts: list[str] = []
        for name, before in sorted(self._calls_at.items()):
            publisher = self._publishers.get(name)
            if isinstance(publisher, CallCounter):
                now, left = publisher.calls_made()
                parts.append(f"{name} {now - before} ({left})")
        if parts:
            _log.debug("reconcile: forge calls this pass: %s", "; ".join(parts))


# ----------------------------------------------------------------------- settled pull requests


def _last(store: Store, pr_url: str) -> tuple[int, str, datetime] | None:
    with store.read() as db:
        row = db.execute(
            "SELECT id, type, ts FROM events WHERE type IN (?, ?)"
            " AND json_extract(data_json, '$.pr_url') = ? ORDER BY id DESC LIMIT 1",
            (SETTLED, REOPENED, pr_url),
        ).fetchone()
    if row is None:
        return None
    return int(row[0]), str(row[1]), datetime.fromisoformat(str(row[2]))


def settled(store: Store, pr_url: str) -> bool:
    """Whether ``pr_url`` was settled less than :data:`SETTLED_FOR` ago and has not been open
    again since."""
    last = _last(store, pr_url)
    return last is not None and last[1] == SETTLED and store.clock() - last[2] < SETTLED_FOR


def settle(store: Store, pr_url: str, ticket_id: int | None, why: str) -> None:
    """Remember that ``pr_url`` needs no more reads for now (or until :func:`reopen`)."""
    if settled(store, pr_url):
        return
    last = _last(store, pr_url)
    since = last[0] if last is not None else 0
    store.append_event(
        SETTLED,
        dedup_key=f"{SETTLED}:{pr_url}:{since}",
        ticket_id=ticket_id,
        data={"pr_url": pr_url, "why": why},
    )


def reopen(store: Store, pr_url: str, ticket_id: int | None) -> None:
    """``pr_url`` is open again: forget that it was settled."""
    last = _last(store, pr_url)
    if last is None or last[1] != SETTLED:
        return
    store.append_event(
        REOPENED,
        dedup_key=f"{REOPENED}:{pr_url}:{last[0]}",
        ticket_id=ticket_id,
        data={"pr_url": pr_url},
    )
