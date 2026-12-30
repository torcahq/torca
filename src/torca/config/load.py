"""Find, read and validate ``torca.toml`` (with ``projects/*.toml``) and ``host.toml``."""

import logging
import os
import tomllib
from collections.abc import Container, Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError

from torca.config.schema import HostConfig, TorcaConfig
from torca.paths import config_dir

_log = logging.getLogger(__name__)

REMOVED_MERGER_MESSAGE = "no longer part of torca (it moved to torca-merger), ignored"
"""What a file is told about a setting of the merger, which left torca (``docs/merger.md``)."""

REMOVED_GATE_MESSAGE = "no longer part of torca, ignored (docs/removed-gate.md)"
"""What a file is told about ``[gate]`` and ``[projects.<p>.gate]``, which left torca with the
merge gate (merging is not torca's job)."""

REMOVED_MESSAGE = "no longer part of torca, ignored"
"""What a file is told about a setting of tiers, sizes or kinds (LEAN-TIERS-OUT)."""

REMOVED_REPOS_MESSAGE = "no longer part of torca, ignored (docs/removed-repos.md)"
"""What a file is told about ``[repos]`` and ``promote``, which left torca with torca repos."""

_warned: set[tuple[str, str]] = set()
"""``(file, key)`` pairs this process has logged, so a long-lived process logs each once. Only
the log is deduplicated; nothing else reads it."""


class ConfigError(Exception):
    """A configuration that cannot be used.

    ``problems`` holds ``(dotted path, message)`` pairs; the path is ``""`` for a whole file.
    Messages never repeat the offending value.
    """

    def __init__(self, source: Path, problems: Iterable[tuple[str, str]]) -> None:
        self.source = source
        self.problems = list(problems)
        lines = [f"{path}: {message}" if path else message for path, message in self.problems]
        super().__init__("\n".join([f"invalid configuration {source}", *lines]))


def _read_toml(path: Path) -> dict[str, Any]:
    try:
        with path.open("rb") as file:
            return tomllib.load(file)
    except OSError as error:
        raise ConfigError(path, [("", f"cannot read: {error.strerror}")]) from None
    except UnicodeDecodeError:
        raise ConfigError(path, [("", "not a UTF-8 file")]) from None
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(path, [("", f"not valid TOML: {error}")]) from None


def _validate[Model: BaseModel](model: type[Model], data: dict[str, Any], source: Path) -> Model:
    try:
        return model.model_validate(data)
    except ValidationError as error:
        problems = []
        for item in error.errors(include_url=False, include_input=False):
            # "[key]" marks an invalid table name; it is not part of the path.
            path = ".".join(str(part) for part in item["loc"] if part != "[key]")
            if item["type"] == "extra_forbidden":
                message = "unknown key"
            elif item["type"] == "missing":
                message = "required key is missing"
            else:
                message = item["msg"].removeprefix("Value error, ")
            problems.append((path, message))
        raise ConfigError(source, problems) from None


def _merge_projects(data: dict[str, Any], folder: Path, main: Path) -> dict[str, Path]:
    """Add the ``[projects.<name>]`` tables of every ``*.toml`` file in ``folder`` to ``data``.

    Returns the file of each project that came from ``folder``.
    """
    files = sorted(folder.glob("*.toml"))
    origins: dict[str, Path] = {}
    if not files:
        return origins
    projects = data.setdefault("projects", {})
    if not isinstance(projects, dict):
        raise ConfigError(main, [("projects", "expected a table")])
    sources = dict.fromkeys(projects, main)
    for file in files:
        content = _read_toml(file)
        extra = [key for key in content if key != "projects"]
        if extra:
            message = "only [projects.<name>] tables are allowed in this file"
            raise ConfigError(file, [(key, message) for key in extra])
        tables = content.get("projects", {})
        if not isinstance(tables, dict):
            raise ConfigError(file, [("projects", "expected a table")])
        for name, table in tables.items():
            if name in projects:
                message = f"duplicate project, already defined in {sources[name]}"
                raise ConfigError(file, [(f"projects.{name}", message)])
            projects[name] = table
            sources[name] = origins[name] = file
    return origins


def _name_files(
    problems: Iterable[tuple[str, str]], origins: dict[str, Path]
) -> list[tuple[str, str]]:
    """Say which file a problem is in when it is not the main one."""
    named = []
    for path, message in problems:
        section, _, rest = path.partition(".")
        file = origins.get(rest.partition(".")[0]) if section == "projects" else None
        named.append((path, f"{message} (in {file})" if file else message))
    return named


def _publisher_names(config: TorcaConfig) -> set[str]:
    """Declared publishers plus ``fake``, the test publisher that needs no table or secret."""
    return {*config.publishers, "fake"}


def _dangling_references(config: TorcaConfig) -> list[tuple[str, str]]:
    references: list[tuple[str, str, str, Container[str]]] = [
        ("defaults.runner", "runner", config.defaults.runner, config.runners),
        ("defaults.route", "route", config.defaults.route, config.routes),
    ]
    for name, project in config.projects.items():
        prefix = f"projects.{name}"
        references.append(
            (f"{prefix}.publisher", "publisher", project.publisher, _publisher_names(config))
        )
        if project.runner is not None:
            references.append((f"{prefix}.runner", "runner", project.runner, config.runners))
        if project.route is not None:
            references.append((f"{prefix}.route", "route", project.route, config.routes))
    return [
        (path, f'unknown {kind} "{target}": there is no [{kind}s.{target}] table')
        for path, kind, target, known in references
        if target not in known
    ]


def _load_data(path: str | os.PathLike[str] | None) -> tuple[dict[str, Any], Path, dict[str, Path]]:
    """The raw ``torca.toml`` with its ``projects/*.toml`` merged in, its path, and the file of
    each project that came from ``projects/``."""
    named = path or os.environ.get(CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "torca.toml"
    data = _read_toml(source) if named or source.exists() else {}
    origins = _merge_projects(data, source.parent / "projects", source)
    return data, source, origins


def _drop_removed(
    data: dict[str, Any], source: Path, origins: dict[str, Path]
) -> list[tuple[str, str, str]]:
    """Take the settings of removed parts out of ``data``; return ``(file, key, message)`` for
    each: ``[merger]``, ``[projects.<name>.merger]``; ``[tiers]``, ``[sizes]``, ``[tickets] kinds``
    and ``label_prefix``, and ``tier`` and ``size`` of ``[defaults]`` and of each project; for torca
    repos ``[repos]`` (also in ``host.toml``) and ``promote`` of a project; and for the merge gate
    ``[gate]`` and ``[projects.<name>.gate]``. A publisher with ``type = "repos"`` is not dropped:
    its job could not run, so the schema refuses it."""
    found: list[tuple[str, str, str]] = []
    if "repos" in data:
        del data["repos"]
        found.append((str(source), "repos", REMOVED_REPOS_MESSAGE))
    if "gate" in data:
        del data["gate"]
        found.append((str(source), "gate", REMOVED_GATE_MESSAGE))
    if "merger" in data:
        del data["merger"]
        found.append((str(source), "merger", REMOVED_MERGER_MESSAGE))

    def drop(table: object, prefix: str, keys: tuple[str, ...], file: Path) -> None:
        if isinstance(table, dict):
            for key in keys:
                if key in table:
                    del table[key]
                    found.append((str(file), f"{prefix}{key}", REMOVED_MESSAGE))

    drop(data, "", ("tiers", "sizes"), source)
    drop(data.get("tickets"), "tickets.", ("kinds", "label_prefix"), source)
    drop(data.get("defaults"), "defaults.", ("tier", "size"), source)
    projects = data.get("projects")
    if isinstance(projects, dict):
        for name, table in projects.items():
            file = origins.get(name, source)
            if isinstance(table, dict) and "merger" in table:
                del table["merger"]
                found.append((str(file), f"projects.{name}.merger", REMOVED_MERGER_MESSAGE))
            drop(table, f"projects.{name}.", ("tier", "size"), file)
            if isinstance(table, dict) and "gate" in table:
                del table["gate"]
                found.append((str(file), f"projects.{name}.gate", REMOVED_GATE_MESSAGE))
            if isinstance(table, dict) and "promote" in table:
                del table["promote"]
                found.append((str(file), f"projects.{name}.promote", REMOVED_REPOS_MESSAGE))
    return found


def removed_settings(
    path: str | os.PathLike[str] | None = None, *, host: bool = False
) -> list[tuple[str, str, str]]:
    """``(file, key, message)`` for each setting in the files that belongs to a removed part.
    ``host`` reads ``host.toml`` instead. A file that cannot be read gives none: the loader
    reports that."""
    try:
        if host:
            named = path or os.environ.get(HOST_CONFIG_VAR)
            source = Path(named).expanduser() if named else config_dir() / "host.toml"
            data = _read_toml(source) if named or source.exists() else {}
            origins: dict[str, Path] = {}
        else:
            data, source, origins = _load_data(path)
    except ConfigError:
        return []
    return _drop_removed(data, source, origins)


def load_config(path: str | os.PathLike[str] | None = None) -> TorcaConfig:
    """Load ``torca.toml``.

    The file is ``path`` (the ``--config`` option), else ``TORCA_CONFIG``, else ``torca.toml``
    in the config folder. Only the last may be absent, which gives the built-in defaults.
    ``projects/*.toml`` next to the file are merged in. Settings of a removed part are ignored
    with a warning in the log (:func:`removed_settings`). Raises :class:`ConfigError`.
    """
    data, source, origins = _load_data(path)
    old_repos = data.get("repos")
    legacy_path = old_repos.get("path") if isinstance(old_repos, dict) else None
    for file, key, message in _drop_removed(data, source, origins):
        if (file, key) not in _warned:
            _warned.add((file, key))
            _log.warning("%s: [%s] is %s", file, key, message)
    try:
        config = _validate(TorcaConfig, data, source)
        if problems := _dangling_references(config):
            raise ConfigError(source, problems)
    except ConfigError as error:
        raise ConfigError(source, _name_files(error.problems, origins)) from None
    if isinstance(legacy_path, str) and legacy_path:
        config.keep_legacy_repos_path(legacy_path)  # for `torca backup`, which keeps the bundles
    return config


def load_host_config(path: str | os.PathLike[str] | None = None) -> HostConfig:
    """Load ``host.toml``: ``path`` (``--host-config``), else ``TORCA_HOST_CONFIG``, else the one
    in the config folder, else the defaults."""
    named = path or os.environ.get(HOST_CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "host.toml"
    data = _read_toml(source) if named or source.exists() else {}
    for file, key, message in _drop_removed(data, source, {}):
        if (file, key) not in _warned:
            _warned.add((file, key))
            _log.warning("%s: [%s] is %s", file, key, message)
    return _validate(HostConfig, data, source)


CONFIG_VAR = "TORCA_CONFIG"
HOST_CONFIG_VAR = "TORCA_HOST_CONFIG"


@contextmanager
def config_paths_for_children(
    config: str | os.PathLike[str] | None, host_config: str | os.PathLike[str] | None = None
) -> Iterator[None]:
    """Export ``--config`` / ``--host-config`` as ``TORCA_CONFIG`` / ``TORCA_HOST_CONFIG`` while a
    long-running command runs, so the flow-run processes it starts (``bridge run``'s served flows,
    ``worker run``'s jobs) read the same files; the environment is restored afterwards."""
    chosen = {CONFIG_VAR: config, HOST_CONFIG_VAR: host_config}
    saved = {name: os.environ.get(name) for name in chosen}
    try:
        for name, value in chosen.items():
            if value is not None:
                os.environ[name] = str(Path(value).expanduser().resolve())
        yield
    finally:
        for name, old in saved.items():
            if old is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = old
