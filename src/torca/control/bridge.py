"""``torca bridge``: set up the Prefect objects and run the Bridge."""

import os
from collections.abc import Callable

from torca import bridge, prefect_io
from torca.config.load import config_paths_for_children, load_config
from torca.control import ViewModel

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
