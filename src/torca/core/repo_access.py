"""Access to a repository the Bridge has not reached yet (LEAN-REPOS-DB).

A repository made by a ticket or by ``torca repo add`` is not checked when it is made: the ticket
is enough. Just before intake would use it, the publisher is asked once for the repository, with
the Bridge's read access. If it answers, the repository is marked reached and its default branch is
kept (the base branch of a repository whose ``base_branch`` was not set). If the repository is not
found, or the credentials are not allowed on it, every ready ticket of it becomes ``blocked`` with a
comment that names the repository and the step to take. A blocked ticket is not tried again;
``torca ticket requeue`` makes it ready, and the check then runs again. When the forge cannot
answer (an outage, a rate limit), the tickets wait for the next pass. torca never creates a
repository on the forge.
"""

from __future__ import annotations

import logging
import os
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from torca import repo_store
from torca.config.resolve import project_for
from torca.config.schema import TorcaConfig
from torca.contracts.jobspec import RepoRef
from torca.model import ItemState, WorkItem
from torca.plugins import ItemRef, PublisherUnavailable, RepoNotReachable, RepoReader
from torca.redact import redact
from torca.store import Store, StoreError
from torca.trackers.tickets import TicketsTracker

__all__ = ["BLOCKED_NOTE", "check_ready", "remote_default_branch"]

_log = logging.getLogger(__name__)

BLOCKED_NOTE = "the publisher cannot reach the repository"
#: Most repositories checked in one pass, so a flood of new ones cannot stall intake.
_PER_PASS = 8


def remote_default_branch(url: str) -> str | None:
    """The branch ``HEAD`` of the remote at ``url`` points to, read with no credentials and no
    prompt; ``None`` when it cannot be read (a private repository, no network)."""
    env = {"GIT_TERMINAL_PROMPT": "0", "PATH": os.environ.get("PATH", ""), "GIT_ASKPASS": "true"}
    try:
        done = subprocess.run(  # noqa: S603 - fixed arguments, the url is checked at registration
            ["git", "ls-remote", "--symref", "--", url, "HEAD"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
            env=env,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if done.returncode != 0:
        return None
    for line in done.stdout.splitlines():
        if line.startswith("ref: refs/heads/") and line.endswith("\tHEAD"):
            return line.removeprefix("ref: refs/heads/").removesuffix("\tHEAD").strip() or None
    return None


def _message(name: str, address: str, publisher: str, detail: str) -> str:
    return (
        f'The publisher "{publisher}" cannot reach the repository {name} ({address}): '
        f"{redact(detail) or 'no access'}. Give it access (create the repository on the forge "
        "if it does not exist: torca never does; for a GitHub App, allow the app on this "
        "repository), then run `torca ticket requeue <id>`."
    )


@dataclass(frozen=True)
class _Look:
    """What one look at a repository says. ``use``: its tickets may go on. ``refused``: why they
    must stop. Neither: the forge cannot answer now, so they wait for the next pass."""

    use: bool = False
    reached: bool = False
    branch: str | None = None
    refused: str | None = None


def _look(publisher: object, entry: repo_store.Entry) -> _Look:
    """Ask the publisher for the repository. Only "not found" and "not allowed" stop a ticket.

    Without an answer about the repository itself (a publisher that has no such call, or a Bridge
    without a working read token, whose workers may well have access), the tickets go on and the
    default branch is read without credentials."""
    if isinstance(publisher, RepoReader):
        try:
            branch = publisher.default_branch(
                RepoRef(url=entry.address, base_branch=entry.base_branch or "main")
            )
            return _Look(use=True, reached=True, branch=branch)
        except RepoNotReachable as error:
            return _Look(refused=str(error))
        except PublisherUnavailable as error:
            _log.warning("repository %s: not checked now, next pass: %s", entry.name, error)
            return _Look()
        except Exception as error:
            _log.warning("repository %s: access could not be checked: %s", entry.name, error)
    else:
        _log.info("repository %s: its publisher has no access check", entry.name)
    branch = remote_default_branch(entry.address)
    return _Look(use=True, reached=branch is not None, branch=branch)


def check_ready(
    config: TorcaConfig,
    store: Store,
    tracker: TicketsTracker,
    items: Sequence[WorkItem],
    publisher_of: Callable[[TorcaConfig, str], object],
) -> list[WorkItem]:
    """The ``items`` that may go on: those of a repository that was reached or is not checked
    (one made by the file), without the ones just blocked and those whose forge cannot answer
    now. Writes only for repositories that were never checked. A problem with one repository
    never stops the pass."""
    with store.read() as db:
        unchecked = {
            e.name: e for e in repo_store.rows(db) if e.how != "file" and not e.access_checked_at
        }
    if not unchecked or store.read_only:
        return list(items)
    by_repo: dict[str, list[WorkItem]] = {}
    for item in items:
        project = project_for(item, config)
        if project in unchecked:
            by_repo.setdefault(project, []).append(item)
    held_back: set[ItemRef] = set()
    for number, name in enumerate(sorted(by_repo)):
        waiting = by_repo[name]
        if number >= _PER_PASS:  # looked at in a later pass, and not used before that
            held_back.update(i.ref for i in waiting)
            continue
        entry = unchecked[name]
        try:
            publisher = publisher_of(config, entry.publisher)
        except Exception as error:
            _log.warning("repository %s: its publisher cannot be used: %s", name, error)
            publisher = None
        look = _look(publisher, entry)
        if look.reached:
            try:
                repo_store.mark_reached(store, name, default_branch=look.branch)
            except StoreError as error:
                _log.warning("repository %s: %s", name, error)
        if look.use:
            if look.branch is None and entry.base_branch is None:
                _log.warning("repository %s: no default branch found; main is used", name)
            continue
        held_back.update(i.ref for i in waiting)
        if look.refused is None:
            continue
        note = _message(name, entry.address, entry.publisher, look.refused)
        for item in waiting:
            try:
                tracker.comment(item.ref, note, f"repo_access:{name}")
                tracker.set_state(item.ref, ItemState.BLOCKED, BLOCKED_NOTE)
            except Exception as error:
                _log.warning("ticket %s could not be blocked: %s", item.ref, error)
    return [i for i in items if i.ref not in held_back]
