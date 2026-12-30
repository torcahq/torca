"""Refresh a project's base branch in torca repos before intake submits its jobs.

A job of a project whose publisher has ``type = "repos"`` clones from the project's torca repos
entry, not from the forge. Right before intake submits such a job, :class:`BaseRefresher` makes
sure the entry exists (:meth:`~torca.codestore.CodeStore.ensure_entry`) and fetches the base
branch from origin (:meth:`~torca.codestore.CodeStore.refresh_base`, which never prunes: the
``torca/*`` result branches exist only in the entry).

The fetch uses the credentials of the project's ``promote_via`` publisher: an installation token
of the GitHub App with ``auth = "app"``, else its ``read_token`` (else ``token``), or the Bridge
user's own git credentials when there is none. Results are cached per instance, so one
intake pass fetches each entry at most once.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from torca import paths
from torca.bases import project_base
from torca.codestore import CodeStore
from torca.config.schema import TorcaConfig
from torca.config.secrets import SecretResolver, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.publishers.github import origin_auth
from torca.redact import get_redactor

__all__ = ["BaseRefresher", "RefreshResult", "default_refresher"]

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RefreshResult:
    """The outcome of one refresh.

    ``ok`` is True when the base branch was fetched; ``commit`` is then its new commit. When the
    fetch failed, ``ok`` is False and ``reason`` says why; ``commit`` is None. ``stale`` is True
    when the fetch failed but the entry still has the base branch from an earlier fetch, so a
    job can start from it.
    """

    ok: bool
    commit: str | None
    reason: str
    stale: bool = False


class BaseRefresher:
    """Refreshes the base branch of ``repos`` projects in ``store``, at most once per project."""

    def __init__(
        self,
        config: TorcaConfig,
        store: CodeStore,
        *,
        resolver: SecretResolver | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self._resolver = resolver or SecretResolver()
        self._cache: dict[str, RefreshResult] = {}

    def __call__(self, project: str) -> RefreshResult:
        return self.refresh(project)

    def refresh(self, project: str) -> RefreshResult:
        """Ensure the project's entry and fetch its base branch. Never raises."""
        cached = self._cache.get(project)
        if cached is None:
            cached = self._cache[project] = self._refresh(project)
        return cached

    def _refresh(self, project: str) -> RefreshResult:
        proj = self.config.projects.get(project)
        if proj is None:
            return RefreshResult(ok=False, commit=None, reason=f"unknown project {project!r}")
        publisher = self.config.publishers.get(proj.publisher)
        if publisher is None or publisher.type != "repos":
            return RefreshResult(ok=True, commit=None, reason="not a torca repos project")
        try:
            token = self._token(project)
            self.store.ensure_entry(project, origin=proj.repo, branch_prefix=proj.branch_prefix)
            commit = self.store.refresh_base(project, project_base(proj), token)
        except Exception as exc:  # a failed refresh must not stop intake
            reason = get_redactor().redact(f"refresh of {project_base(proj)} failed: {exc}")
            return RefreshResult(
                ok=False, commit=None, reason=reason, stale=self._has_base(project)
            )
        _log.info("torca repos: %s/%s is at %s", project, project_base(proj), commit)
        return RefreshResult(ok=True, commit=commit, reason="")

    def _token(self, project: str) -> SecretValue | None:
        proj = self.config.projects[project]
        publisher = self.config.publishers.get(proj.promote_via) if proj.promote_via else None
        repo = RepoRef(url=proj.repo, base_branch=project_base(proj))
        return origin_auth(publisher, repo, self._resolver)

    def _has_base(self, project: str) -> bool:
        base = project_base(self.config.projects[project])
        try:
            return self.store.exists(project) and self.store.has_branch(project, base)
        except Exception:  # an unreadable entry counts as no base
            return False


def default_refresher(config: TorcaConfig) -> BaseRefresher:
    """The Bridge's refresher: the store at ``[repos].path`` (else ``<data dir>/repos``)."""
    bridge = config.bridge
    installation = bridge.installation or paths.installation_id(paths.data_dir(bridge.data_dir))
    root = paths.repos_dir(bridge.data_dir, None)
    return BaseRefresher(config, CodeStore(root, installation=installation))
