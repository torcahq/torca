"""``torca repos list``, ``fetch`` and ``url``: the entries of torca repos (SPEC §8.2a).

A project is in torca repos when its publisher has ``type = "repos"``; its entry carries the
project's name. These functions read the Bridge's configuration, store and repos folder, so they
run on the Bridge.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Sequence

from torca import paths
from torca.codestore import CodeStore, CodeStoreError, clone_url
from torca.config.load import load_config
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.config.secrets import SecretError, SecretValue
from torca.contracts.jobspec import RepoRef
from torca.control import NotFound, ViewModel
from torca.model import ItemState
from torca.plugins import PublisherError
from torca.publishers.github import origin_auth
from torca.redact import redact, redact_model
from torca.store import Store, StoreError, Ticket

__all__ = [
    "EntryView",
    "FetchRow",
    "FetchView",
    "ListView",
    "NoSshHost",
    "ReposError",
    "UrlView",
    "fetch",
    "list_entries",
    "url",
]


class ReposError(Exception):
    """The tickets or the repos folder cannot be read (exit 1)."""


class NoSshHost(Exception):
    """``[repos].ssh_host`` is unset, so there is no URL for other machines (exit 2)."""


class EntryView(ViewModel):
    """One project of torca repos. ``waiting`` counts the result branches whose ticket is
    ``in_review`` without a pull request. ``error`` says why the entry could not be read."""

    project: str
    path: str
    exists: bool
    origin: str | None = None
    base_branch: str
    base_commit: str | None = None
    result_branches: int = 0
    waiting: int = 0
    error: str | None = None


class ListView(ViewModel):
    entries: list[EntryView]


class FetchRow(ViewModel):
    """What ``fetch`` did for one project: ``commit`` of the base branch, or ``error``."""

    project: str
    ok: bool
    created: bool = False
    base_branch: str
    commit: str | None = None
    error: str | None = None


class FetchView(ViewModel):
    projects: list[FetchRow]


class UrlView(ViewModel):
    project: str
    url: str
    """The clone URL, or with ``--local`` the path of the entry."""


def _repos_projects(config: TorcaConfig) -> dict[str, ProjectConfig]:
    """The projects whose publisher has ``type = "repos"``, by name."""
    return {
        name: project
        for name, project in sorted(config.projects.items())
        if (publisher := config.publishers.get(project.publisher)) and publisher.type == "repos"
    }


def _require(config: TorcaConfig, name: str) -> ProjectConfig:
    project = _repos_projects(config).get(name)
    if project is not None:
        return project
    if name in config.projects:
        raise NotFound(f'project "{name}" does not use a "repos" publisher')
    raise NotFound(f'no project "{name}" in the configuration')


def _code_store(config: TorcaConfig) -> CodeStore:
    installation = config.bridge.installation or paths.installation_id(
        paths.data_dir(config.bridge.data_dir)
    )
    root = paths.repos_dir(config.bridge.data_dir, config.repos.path)
    return CodeStore(root, installation=installation)


def _token(config: TorcaConfig, project: ProjectConfig) -> SecretValue | None:
    """The token that reads the project's origin, for its ``promote_via`` publisher
    (:func:`~torca.publishers.github.origin_auth`), else none, which leaves git to the Bridge
    user's set-up."""
    if project.promote_via is None:
        return None
    publisher = config.publishers[project.promote_via]
    return origin_auth(publisher, RepoRef(url=project.repo, base_branch=project.base_branch))


def _entry(store: CodeStore, name: str, project: ProjectConfig, held: list[Ticket]) -> EntryView:
    path = paths.repos_entry(None, str(store.root), name)
    base = project.base_branch
    try:
        if not store.exists(name):
            return EntryView(project=name, path=str(path), exists=False, base_branch=base)
        origin = next((e.origin for e in store.list_entries() if e.name == name), None)
        branches = store.result_branches(name, project.branch_prefix)
        # CodeStore has no public "commit of a branch".
        commit = store._commit(name, f"refs/heads/{base}")
    except (CodeStoreError, OSError) as error:
        return EntryView(
            project=name, path=str(path), exists=True, base_branch=base, error=str(error)
        )
    waiting = {t.branch for t in held if t.project == name and not t.pr_url} & branches.keys()
    return EntryView(
        project=name,
        path=str(path),
        exists=True,
        origin=None if origin is None else redact(origin),
        base_branch=base,
        base_commit=commit,
        result_branches=len(branches),
        waiting=len(waiting),
    )


def list_entries(config_path: str | os.PathLike[str] | None) -> ListView:
    """Every project of torca repos with the state of its entry. Creates no entry."""
    config = load_config(config_path)
    projects = _repos_projects(config)
    try:
        held = Store.in_data_dir(config.bridge.data_dir).list_tickets([ItemState.IN_REVIEW])
        store = _code_store(config)
    except (StoreError, sqlite3.Error, OSError, ValueError) as error:
        raise ReposError(redact(str(error))) from error
    return redact_model(
        ListView(entries=[_entry(store, name, p, held) for name, p in projects.items()])
    )


def fetch(config_path: str | os.PathLike[str] | None, names: Sequence[str] = ()) -> FetchView:
    """Create the entry of each named project (default: all) if needed and refresh its base.

    A name that is not a project of torca repos raises before anything is fetched. A project
    that fails gets a row with ``error`` and does not stop the others.
    """
    config = load_config(config_path)
    if names:
        projects = {name: _require(config, name) for name in names}
    else:
        projects = _repos_projects(config)
    try:
        store = _code_store(config)
    except (OSError, ValueError) as error:
        raise ReposError(redact(str(error))) from error

    rows = []
    for name, project in projects.items():
        base = project.base_branch
        created = False
        try:
            existed = store.exists(name)
            store.ensure_entry(name, project.repo, branch_prefix=project.branch_prefix)
            created = not existed
            commit = store.refresh_base(name, base, _token(config, project))
        except (CodeStoreError, PublisherError, SecretError, OSError) as error:
            rows.append(
                FetchRow(
                    project=name, ok=False, created=created, base_branch=base, error=str(error)
                )
            )
        else:
            rows.append(
                FetchRow(project=name, ok=True, created=created, base_branch=base, commit=commit)
            )
    return redact_model(FetchView(projects=rows))


def url(config_path: str | os.PathLike[str] | None, name: str, *, local: bool = False) -> UrlView:
    """The clone URL workers get for the project's entry, or with ``local`` its path.

    The entry need not exist yet.
    """
    config = load_config(config_path)
    _require(config, name)
    entry = paths.repos_entry(config.bridge.data_dir, config.repos.path, name)
    if local:
        return UrlView(project=name, url=str(entry))
    if not config.repos.ssh_host:
        raise NoSshHost(
            "[repos] ssh_host is not set: set it in torca.toml to how workers reach the Bridge "
            "over SSH, or use --local for the path on this machine"
        )
    return UrlView(project=name, url=clone_url(entry, config.repos.ssh_host))
