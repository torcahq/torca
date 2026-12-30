"""Find, read and validate ``torca.toml`` (with ``projects/*.toml``) and ``host.toml``."""

import logging
import os
import tomllib
from collections.abc import Container, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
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


PROJECTS_TABLE_MESSAGE = (
    "[projects.<name>] is the old name of [repos.<name>]; still read for this release "
    "(run `torca config migrate --write` to rename it)"
)
"""What a file with a ``[projects.<name>]`` table is told (LEAN-REPOS-CONFIG): once per file."""


@dataclass
class _Profiles:
    """The repository profiles of the files: ``tables`` by name, where each was written."""

    main: Path
    tables: dict[str, Any] = field(default_factory=dict)
    #: ``"repos"`` or ``"projects"``: the table a profile was written in.
    sections: dict[str, str] = field(default_factory=dict)
    #: The file of each profile (the main file or one of ``projects/``).
    files: dict[str, Path] = field(default_factory=dict)
    #: The files that wrote a ``[projects.*]`` table, in the order they were read.
    legacy_files: list[Path] = field(default_factory=list)

    def add(self, file: Path, section: str, tables: object) -> None:
        if not isinstance(tables, dict):
            raise ConfigError(file, [(section, "expected a table")])
        if section == "projects" and file not in self.legacy_files:
            self.legacy_files.append(file)
        for name, table in tables.items():
            if name in self.tables:
                if self.sections[name] == section:
                    message = f"duplicate project, already defined in {self.files[name]}"
                else:
                    message = (
                        f"the same name is in [projects.{name}] and [repos.{name}] "
                        f"(the other is in {self.files[name]}): use one"
                    )
                raise ConfigError(file, [(f"{section}.{name}", message)])
            self.tables[name] = table
            self.sections[name] = section
            self.files[name] = file


def _read_profiles(data: dict[str, Any], source: Path) -> _Profiles:
    """Take the profiles out of ``data`` (``[repos.<name>]`` and ``[projects.<name>]`` of the
    main file and of every file of ``projects/`` beside it) and leave ``data["projects"]`` as the
    one table the schema reads. What of ``[repos]`` is no table is the old setting of the removed
    code store, and stays for :func:`_drop_removed`."""
    found = _Profiles(source)
    if "projects" in data:
        found.add(source, "projects", data.pop("projects"))
    old_repos = data.get("repos")
    if isinstance(old_repos, dict):
        tables = {name: value for name, value in old_repos.items() if isinstance(value, dict)}
        if tables:
            found.add(source, "repos", tables)
            rest = {name: value for name, value in old_repos.items() if name not in tables}
            if rest:
                data["repos"] = rest
            else:
                del data["repos"]
    for file in sorted((source.parent / "projects").glob("*.toml")):
        content = _read_toml(file)
        extra = [key for key in content if key not in ("projects", "repos")]
        if extra:
            message = "only [repos.<name>] tables (or the old [projects.<name>]) are allowed here"
            raise ConfigError(file, [(key, message) for key in extra])
        for section in ("repos", "projects"):
            if section in content:
                found.add(file, section, content[section])
    data["projects"] = found.tables
    return found


def _name_files(problems: Iterable[tuple[str, str]], found: _Profiles) -> list[tuple[str, str]]:
    """Say which file a problem is in when it is not the main one, and name the table the
    profile was written in."""
    named = []
    for path, message in problems:
        section, _, rest = path.partition(".")
        name = rest.partition(".")[0]
        if section == "projects" and name in found.sections:
            path = f"{found.sections[name]}.{rest}"
            file = found.files[name]
            if file != found.main:
                message = f"{message} (in {file})"
        named.append((path, message))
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


def _load_data(path: str | os.PathLike[str] | None) -> tuple[dict[str, Any], Path, _Profiles]:
    """The raw ``torca.toml`` with its profiles (``[repos.*]``, ``[projects.*]`` and the files of
    ``projects/``) merged into ``data["projects"]``, its path, and where each was written."""
    named = path or os.environ.get(CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "torca.toml"
    data = _read_toml(source) if named or source.exists() else {}
    return data, source, _read_profiles(data, source)


def _drop_removed(
    data: dict[str, Any], source: Path, found_in: _Profiles | None = None
) -> list[tuple[str, str, str]]:
    """Take the settings of removed parts out of ``data``; return ``(file, key, message)`` for
    each: ``[merger]``, ``[projects.<name>.merger]``; ``[tiers]``, ``[sizes]``, ``[tickets] kinds``
    and ``label_prefix``, and ``tier`` and ``size`` of ``[defaults]`` and of each project; for torca
    repos ``[repos]`` (also in ``host.toml``) and ``promote`` of a project; and for the merge gate
    ``[gate]`` and ``[projects.<name>.gate]``. A publisher with ``type = "repos"`` is not dropped:
    its job could not run, so the schema refuses it."""
    found: list[tuple[str, str, str]] = []
    profiles = found_in or _Profiles(source)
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
            file = profiles.files.get(name, source)
            section = profiles.sections.get(name, "projects")
            if isinstance(table, dict) and "merger" in table:
                del table["merger"]
                found.append((str(file), f"{section}.{name}.merger", REMOVED_MERGER_MESSAGE))
            drop(table, f"{section}.{name}.", ("tier", "size"), file)
            if isinstance(table, dict) and "gate" in table:
                del table["gate"]
                found.append((str(file), f"{section}.{name}.gate", REMOVED_GATE_MESSAGE))
            if isinstance(table, dict) and "promote" in table:
                del table["promote"]
                found.append((str(file), f"{section}.{name}.promote", REMOVED_REPOS_MESSAGE))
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
            return _drop_removed(data, source)
        data, source, profiles = _load_data(path)
    except ConfigError:
        return []
    return _drop_removed(data, source, profiles)


def legacy_tables(path: str | os.PathLike[str] | None = None) -> list[tuple[str, str]]:
    """``(file, message)`` for each file that still writes ``[projects.<name>]``: the old name
    of ``[repos.<name>]``, read for this release. A file that cannot be read gives none."""
    try:
        _data, _source, profiles = _load_data(path)
    except ConfigError:
        return []
    return [(str(file), PROJECTS_TABLE_MESSAGE) for file in profiles.legacy_files]


def settings_notices(
    path: str | os.PathLike[str] | None = None,
    host_path: str | os.PathLike[str] | None = None,
) -> list[str]:
    """One line for each old name and each setting of a removed part in ``torca.toml`` (with
    ``projects/``) and ``host.toml``. None of them is an error, so loading a file says nothing:
    ``config validate``, ``config migrate``, ``doctor`` and the start of a service do."""
    removed = [*removed_settings(path), *removed_settings(host_path, host=True)]
    return [
        *(f"{file}: {message}" for file, message in legacy_tables(path)),
        *(f"{file}: [{key}] is {message}" for file, key, message in removed),
    ]


def log_settings_notices(
    path: str | os.PathLike[str] | None = None,
    host_path: str | os.PathLike[str] | None = None,
) -> None:
    """Log :func:`settings_notices`; a long-running service calls this once, when it starts."""
    for notice in settings_notices(path, host_path):
        _log.warning("%s", notice)


def load_config(path: str | os.PathLike[str] | None = None, *, store: bool = True) -> TorcaConfig:
    """Load ``torca.toml``.

    The file is ``path`` (the ``--config`` option), else ``TORCA_CONFIG``, else ``torca.toml``
    in the config folder. Only the last may be absent, which gives the built-in defaults.
    The profiles (``[repos.<name>]``, and the old ``[projects.<name>]``) of the files of
    ``projects/`` next to it are merged in. Settings of a removed part are ignored, and old
    names are read, without a word here (:func:`settings_notices`). Raises :class:`ConfigError`.

    Once the repositories were imported into the Bridge's store, ``projects`` is what the store
    holds (LEAN-REPOS-DB); ``store=False`` does not look at the store (``torca restore`` must not
    touch the data folder).
    """
    data, source, profiles = _load_data(path)
    old_repos = data.get("repos")
    legacy_path = old_repos.get("path") if isinstance(old_repos, dict) else None
    _drop_removed(data, source, profiles)
    try:
        config = _validate(TorcaConfig, data, source)
        if problems := _dangling_references(config):
            raise ConfigError(source, problems)
    except ConfigError as error:
        raise ConfigError(source, _name_files(error.problems, profiles)) from None
    config.keep_profile_sections(profiles.sections)
    config.keep_file_projects()
    from torca import repo_store  # Here: it imports the schema.

    if store:
        repo_store.overlay(config)  # LEAN-REPOS-DB: once imported, the store holds the profiles
    if isinstance(legacy_path, str) and legacy_path:
        config.keep_legacy_repos_path(legacy_path)  # for `torca backup`, which keeps the bundles
    return config


def load_host_config(path: str | os.PathLike[str] | None = None) -> HostConfig:
    """Load ``host.toml``: ``path`` (``--host-config``), else ``TORCA_HOST_CONFIG``, else the one
    in the config folder, else the defaults."""
    named = path or os.environ.get(HOST_CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "host.toml"
    data = _read_toml(source) if named or source.exists() else {}
    _drop_removed(data, source)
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
