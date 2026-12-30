"""``torca config``: check the configuration files and show what they amount to."""

import os

from pydantic import Field

from torca.config.load import ConfigError, load_config, load_host_config
from torca.config.schema import (
    PROJECT_ONLY_MERGER_KEYS,
    HostConfig,
    ProjectConfig,
    ProjectMergerConfig,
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
    #: Things that still load but no longer do anything (a project's ``weight``); never fail it.
    warnings: list[Failure] = Field(default_factory=list)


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
    return ValidationView(ok=not failures, failures=failures, warnings=warnings)


def _unused_project_keys(config: TorcaConfig, path: StrPath | None) -> list[Failure]:
    """A warning for each ``weight`` and ``max_running`` a project still sets: its queue decides
    its share and limit (``docs/ticket-queues.md``)."""
    return [
        Failure(
            file=str(path) if path is not None else "torca.toml",
            key=f"projects.{name}.{key}",
            message=f"{key} of a project is not used any more: set it on its queue "
            "(torca queue set --weight / --max-running)",
        )
        for name, project in config.projects.items()
        for key in ("weight", "max_running")
        if key in project.model_fields_set
    ]


def _resolved_merger(name: str, config: TorcaConfig) -> ProjectMergerConfig | None:
    """The merger settings in effect for project ``name``; None when no file sets any."""
    if config.merger is None and config.projects[name].merger is None:
        return None
    settings = config.merger_of(name)
    resolved = {
        key: getattr(settings, key)
        for key in ProjectMergerConfig.model_fields
        if key not in PROJECT_ONLY_MERGER_KEYS
    }
    resolved["publisher"] = config.merger_publisher(config.projects[name])
    return ProjectMergerConfig.model_validate(resolved)


def _resolve(name: str, project: ProjectConfig, config: TorcaConfig) -> ProjectConfig:
    """Fill the unset keys of ``project`` from ``[defaults]``, its runner and ``[merger]``."""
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
            "merger": _resolved_merger(name, config),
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
