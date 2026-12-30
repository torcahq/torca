"""``torca config``: check the configuration files and show what they amount to."""

import os

from pydantic import Field

from torca.config.load import (
    ConfigError,
    legacy_tables,
    load_config,
    load_host_config,
    removed_settings,
)
from torca.config.schema import (
    HostConfig,
    ProjectConfig,
    TorcaConfig,
)
from torca.control import NotFound, ViewModel
from torca.redact import redact, redact_model

StrPath = str | os.PathLike[str]


class Failure(ViewModel):
    """One problem in a configuration file. ``key`` is ``""`` when it concerns the whole file."""

    file: str
    key: str
    message: str


class ValidationView(ViewModel):
    """The result of ``config validate``."""

    ok: bool
    failures: list[Failure]
    warnings: list[Failure] = Field(default_factory=list)
    """Settings of a part that left torca: ignored, not an error."""


class ConfigView(ViewModel):
    """``torca.toml`` and ``host.toml`` as torca reads them."""

    config: TorcaConfig
    host: HostConfig


class ProjectView(ViewModel):
    """One project of ``torca.toml``."""

    name: str
    project: ProjectConfig


def validate(config_path: StrPath | None, host_config_path: StrPath | None) -> ValidationView:
    """Load both files and collect the problems of each.

    Secret references are checked for their form only; nothing is resolved.
    """
    failures: list[Failure] = []
    warnings: list[Failure] = []
    for load, path in ((load_config, config_path), (load_host_config, host_config_path)):
        try:
            loaded = load(path)
            if isinstance(loaded, TorcaConfig):
                warnings.extend(_unused_project_keys(loaded, path))
        except ConfigError as error:
            failures.extend(
                Failure(file=str(error.source), key=redact(key), message=redact(message))
                for key, message in error.problems
            )
    warnings.extend(
        Failure(file=file, key="projects", message=message)
        for file, message in legacy_tables(config_path)
    )
    warnings.extend(
        Failure(file=file, key=redact(key), message=message)
        for file, key, message in [
            *removed_settings(config_path),
            *removed_settings(host_config_path, host=True),
        ]
    )
    return ValidationView(ok=not failures, failures=failures, warnings=warnings)


def _unused_project_keys(config: TorcaConfig, path: StrPath | None) -> list[Failure]:
    """A warning for each key a repository profile still sets that means nothing in a profile:
    ``weight`` and ``max_running`` (its queue decides, ``docs/ticket-queues.md``) and the
    ``budget`` windows (``docs/configuration.md``)."""
    advice = {
        "weight": "set it on its queue (torca queue set --weight)",
        "max_running": "set it on its queue (torca queue set --max-running)",
        "budget": "a repository profile has no budget windows; use [budget] for the caps "
        "(the windows set here are still counted for this release)",
    }
    return [
        Failure(
            file=str(path) if path is not None else "torca.toml",
            key=f"{config.profile_section(name)}.{name}.{key}",
            message=f"{key} of a repository profile is not used any more: {text}",
        )
        for name, project in config.projects.items()
        for key, text in advice.items()
        if key in project.model_fields_set
    ]


def _resolve(name: str, project: ProjectConfig, config: TorcaConfig) -> ProjectConfig:
    """Fill the unset keys of ``project`` from ``[defaults]``, and its runner."""
    defaults = config.defaults
    runner = project.runner or defaults.runner
    return project.model_copy(
        update={
            "model": project.model or defaults.model,
            "timeout_s": project.timeout_s or defaults.timeout_s,
            "max_turns": project.max_turns or defaults.max_turns,
            "runner": runner,
            "route": project.route or defaults.route,
            "repo_settings": project.repo_settings or config.runners[runner].repo_settings,
        }
    )


def show(
    config_path: StrPath | None, host_config_path: StrPath | None, *, resolved: bool
) -> ConfigView:
    """The whole configuration. With ``resolved``, projects show the values they inherit."""
    config = load_config(config_path)
    if resolved:
        projects = {name: _resolve(name, item, config) for name, item in config.projects.items()}
        config = config.model_copy(update={"projects": projects})
    return redact_model(ConfigView(config=config, host=load_host_config(host_config_path)))


def show_project(config_path: StrPath | None, name: str, *, resolved: bool) -> ProjectView:
    """One project. Raises :class:`~torca.control.NotFound` for an unknown name."""
    config = load_config(config_path)
    project = config.projects.get(name)
    if project is None:
        raise NotFound(f'no project "{name}" in the configuration')
    if resolved:
        project = _resolve(name, project, config)
    return redact_model(ProjectView(name=name, project=project))
