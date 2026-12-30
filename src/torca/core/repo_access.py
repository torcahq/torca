"""Access to a repository the Bridge has not reached yet (LEAN-REPOS-DB).

A repository made by a ticket or by ``torca repo add`` is not checked when it is made: the ticket
is enough. Just before intake would use it, the publisher is asked once whether it can reach the
repository. If it can, the repository is marked reached and its default branch is read (the base
branch of a repository whose ``base_branch`` was not set). If it cannot (not found, or the GitHub
App is not allowed on it), every ready ticket of the repository becomes ``blocked`` with a comment
that names the repository and the step to take. A blocked ticket is not tried again;
``torca ticket requeue`` makes it ready, and the check then runs again. torca never creates a
repository on the forge.
"""

from __future__ import annotations

import logging
import os
import subprocess
from collections.abc import Sequence

from torca import repo_store
from torca.config.resolve import project_for
from torca.contracts.jobspec import RepoRef
from torca.model import ItemState, WorkItem
from torca.plugins import ItemRef, PublisherError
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


def check_ready(
    config: object, store: Store, tracker: TicketsTracker, items: Sequence[WorkItem]
) -> list[WorkItem]:
    """The ``items`` that may go on: those of a repository that was reached or is not checked
    (one made by the file), without the ones just blocked. Writes only for repositories that
    were never checked."""
    from torca.config.schema import TorcaConfig
    from torca.core.reconcile import bridge_publisher  # reconcile imports intake

    assert isinstance(config, TorcaConfig)  # noqa: S101 - typed loosely to avoid an import cycle
    try:
        with store.read() as db:
            unchecked = {
                e.name: e
                for e in repo_store.rows(db)
                if e.how != "file" and not e.access_checked_at
            }
    except Exception:
        return list(items)
    if not unchecked or store.read_only:
        return list(items)
    by_repo: dict[str, list[WorkItem]] = {}
    for item in items:
        project = project_for(item, config)
        if project in unchecked:
            by_repo.setdefault(project, []).append(item)
    held_back: set[ItemRef] = set()
    for name in sorted(by_repo)[:_PER_PASS]:
        entry = unchecked[name]
        publisher = bridge_publisher(config, entry.publisher)
        if publisher is None:
            continue
        repo = RepoRef(url=entry.address, base_branch=entry.base_branch or "main")
        try:
            try:
                result = publisher.healthcheck(repo)  # type: ignore[call-arg]
            except TypeError:
                result = publisher.healthcheck()
        except PublisherError as error:
            result = None
            _log.warning("repository %s: access not checked now: %s", name, error)
        if result is None:
            continue
        if result.ok:
            branch = None
            if entry.base_branch is None:
                branch = remote_default_branch(entry.address)
                if branch is None:
                    _log.warning(
                        "repository %s: its default branch could not be read; main is used", name
                    )
            try:
                repo_store.mark_reached(store, name, default_branch=branch)
            except StoreError as error:
                _log.warning("repository %s: %s", name, error)
            continue
        note = _message(name, entry.address, entry.publisher, result.detail)
        for item in by_repo[name]:
            held_back.add(item.ref)
            try:
                tracker.comment(item.ref, note, f"repo_access:{name}")
                tracker.set_state(item.ref, ItemState.BLOCKED, BLOCKED_NOTE)
            except Exception as error:
                _log.warning("ticket %s could not be blocked: %s", item.ref, error)
    return [i for i in items if i.ref not in held_back]
