"""``torca bridge``: set up the Prefect objects and run the Bridge."""

import os
import sqlite3
from collections.abc import Callable
from pathlib import Path

from pydantic import Field

from torca import backup, bridge, paths, prefect_io
from torca.config.load import config_paths_for_children, load_config
from torca.control import ViewModel
from torca.store import DB_NAME, MIGRATIONS, Store, StoreError

StrPath = str | os.PathLike[str]


class ChangeView(ViewModel):
    """One Prefect object that ``apply`` created, updated, left alone or reports as removed."""

    kind: str
    name: str
    action: str
    detail: str


class ApplyView(ViewModel):
    """The result of ``bridge apply``."""

    dry_run: bool
    changes: list[ChangeView]


class UpgradeView(ViewModel):
    """The result of ``bridge upgrade``. A dry run has only the steps."""

    dry_run: bool
    steps: list[str]
    backup: str | None = None
    schema_before: int | None = None
    schema_after: int | None = None
    changes: list[ChangeView] = Field(default_factory=list)


class UpgradeFailed(Exception):
    """A step of ``bridge upgrade`` failed."""


def _view(changes: list[prefect_io.Change], dry_run: bool) -> ApplyView:
    return ApplyView(
        dry_run=dry_run,
        changes=[
            ChangeView(kind=c.kind.value, name=c.name, action=c.action.value, detail=c.detail)
            for c in changes
        ],
    )


def apply(config_path: StrPath | None, dry_run: bool = False) -> ApplyView:
    """Create or update the Prefect objects of the configuration; with ``dry_run``, only list."""
    cfg = load_config(config_path)
    bridge.configure_prefect(cfg)
    try:
        return _view(prefect_io.apply(cfg, dry_run=dry_run), dry_run)
    finally:
        prefect_io.reset()


def run(config_path: StrPath | None, on_applied: Callable[[ApplyView], None]) -> None:
    """Apply, report what changed to ``on_applied``, then serve the control flows until stopped."""
    cfg = load_config(config_path)
    bridge.configure_prefect(cfg)
    try:
        on_applied(_view(prefect_io.apply(cfg), dry_run=False))
        with config_paths_for_children(config_path):  # the served flows load the same file
            bridge.serve_control(cfg)
    finally:
        prefect_io.reset()


def upgrade(
    config_path: StrPath | None,
    on_backup: Callable[[Path], None],
    dry_run: bool = False,
) -> UpgradeView:
    """Back up, migrate the store and apply, while holding the Bridge lock.

    The new torca must be installed already. ``on_backup`` gets the backup folder as soon as it
    is written, so that it is known even if a later step fails. With ``dry_run``, only the steps
    are listed and nothing is created or changed. Raises :class:`torca.bridge.BridgeRunning`
    while ``bridge run`` holds the lock and :class:`UpgradeFailed` when a step fails.
    """
    cfg = load_config(config_path)
    data = paths.data_dir(cfg.bridge.data_dir)
    steps = [
        "check that `torca bridge run` is stopped",
        f"back up the store and the config folder to {data / 'backups'}",
        f"migrate the store {data / DB_NAME} to schema version {len(MIGRATIONS)}",
        "apply the Prefect objects (`torca bridge apply`)",
    ]
    if dry_run:
        if bridge.bridge_running(data):
            steps[0] += " (it is running now: the upgrade would be refused)"
        return UpgradeView(dry_run=True, steps=steps)
    # Held to the end, so that no Bridge can start between the steps.
    with bridge.bridge_lock(data):
        try:
            folder, manifest = backup.create_backup(
                data,
                paths.config_dir(),
                repos_dir=paths.repos_dir(cfg.bridge.data_dir, cfg.legacy_repos_path),
            )
        except (backup.BackupError, OSError, sqlite3.Error) as error:
            raise UpgradeFailed(f"backup failed, nothing was upgraded: {error}") from error
        on_backup(folder)
        try:
            Store(data / DB_NAME)  # opening it runs the migrations
        except (StoreError, OSError, sqlite3.Error) as error:
            raise UpgradeFailed(f"migration failed: {error}") from error
        try:
            applied = apply(config_path)
        except prefect_io.PrefectUnavailable:
            raise  # exit 3
        except prefect_io.PrefectError as error:
            raise UpgradeFailed(f"apply failed: {error}") from error
    return UpgradeView(
        dry_run=False,
        steps=steps,
        backup=str(folder),
        schema_before=manifest.store_schema_version,
        schema_after=len(MIGRATIONS),
        changes=applied.changes,
    )
