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

log = logging.getLogger("torca.config")

IGNORED = "no longer part of torca, ignored"
"""What a warning says of a setting of a removed part (LEAN-REPOS-STORE-OUT)."""


def _drop_removed(data: dict[str, Any], *, host: bool) -> list[tuple[str, str]]:
    """Take the settings of removed parts out of ``data``; one warning for each.

    They are warnings, not errors, for one release: a Bridge and its workers are upgraded one
    after the other and must start on their present files. ``[repos]`` (``torca repos``) in both
    files and ``promote`` of a project are removed; a publisher with ``type = "repos"`` is an
    error (its job could not run), so it is left for the schema to refuse.
    """
    found: list[tuple[str, str]] = []
    if "repos" in data:
        del data["repos"]
        found.append(("repos", f"[repos] is {IGNORED}"))
    projects = data.get("projects")
    if not host and isinstance(projects, dict):
        for name, table in projects.items():
            if isinstance(table, dict) and "promote" in table:
                del table["promote"]
                found.append((f"projects.{name}.promote", f"promote is {IGNORED}"))
    return found


def _warn(source: Path, found: list[tuple[str, str]]) -> None:
    for path, message in found:
        log.warning("%s: %s: %s", source, path, message)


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


def load_config(path: str | os.PathLike[str] | None = None) -> TorcaConfig:
    """Load ``torca.toml``.

    The file is ``path`` (the ``--config`` option), else ``TORCA_CONFIG``, else ``torca.toml``
    in the config folder. Only the last may be absent, which gives the built-in defaults.
    ``projects/*.toml`` next to the file are merged in. Raises :class:`ConfigError`.
    """
    named = path or os.environ.get(CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "torca.toml"
    data = _read_toml(source) if named or source.exists() else {}
    origins = _merge_projects(data, source.parent / "projects", source)
    found = _drop_removed(data, host=False)
    try:
        config = _validate(TorcaConfig, data, source)
        if problems := _dangling_references(config):
            raise ConfigError(source, problems)
    except ConfigError as error:
        raise ConfigError(source, _name_files(error.problems, origins)) from None
    config.load_warnings.extend(_name_files(found, origins))
    _warn(source, config.load_warnings)
    return config


def load_host_config(path: str | os.PathLike[str] | None = None) -> HostConfig:
    """Load ``host.toml``: ``path`` (``--host-config``), else ``TORCA_HOST_CONFIG``, else the one
    in the config folder, else the defaults."""
    named = path or os.environ.get(HOST_CONFIG_VAR)
    source = Path(named).expanduser() if named else config_dir() / "host.toml"
    data = _read_toml(source) if named or source.exists() else {}
    found = _drop_removed(data, host=True)
    config = _validate(HostConfig, data, source)
    config.load_warnings.extend(found)
    _warn(source, found)
    return config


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
