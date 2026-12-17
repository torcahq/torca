"""The host janitor: delete finished job folders after a retention period (SPEC §11.7).

The Watchkeeper calls :func:`maybe_run` on every tick; ``torca janitor`` runs one pass by hand.
See ``docs/janitor.md``.
"""

from __future__ import annotations

import contextlib
import logging
import os
import shutil
import stat
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

__all__ = ["STAMP_FILE", "maybe_run", "plan_cleanup", "rmtree", "run_cleanup"]

log = logging.getLogger(__name__)

STAMP_FILE = "janitor.last"
"""``<state_dir>/janitor.last``: the wall time of the last scheduled pass."""


def rmtree(path: Path) -> None:
    """Delete a file, link or folder tree, also below folders that were made read-only."""

    def onexc(func: Callable[..., Any], p: str, exc: BaseException) -> None:
        if isinstance(exc, FileNotFoundError):
            return
        if isinstance(exc, PermissionError):
            with contextlib.suppress(OSError):
                os.chmod(os.path.dirname(p), stat.S_IRWXU)
            func(p)
            return
        raise exc

    if path.is_symlink() or path.is_file():
        path.unlink(missing_ok=True)
    elif path.exists():
        shutil.rmtree(path, onexc=onexc)


def plan_cleanup(
    scratch: Path, now: float, keep_days: int, active_keys: Iterable[str]
) -> list[Path]:
    """The job folders to delete: finished, and last updated more than ``keep_days`` ago.

    Never an unfinished job or one in ``active_keys``, and never a folder that is not really
    inside ``<scratch>/jobs`` (a linked job folder, or a linked ``jobs`` folder).
    """
    # Imported here: the Watchkeeper imports this module.
    from torca.host.watchkeeper import read_jobs

    jobs_dir = scratch.resolve() / "jobs"
    active = set(active_keys)
    planned: list[Path] = []
    for job in read_jobs(scratch):
        if job.active or job.job_key in active or now - job.updated_at <= keep_days * 86400:
            continue
        if job.root.resolve().parent != jobs_dir:
            log.warning("not deleting %s: it is outside %s", job.root, jobs_dir)
            continue
        planned.append(job.root)
    return planned


def run_cleanup(paths: Sequence[Path], dry_run: bool) -> list[Path]:
    """Delete the job folders ``paths`` (from :func:`plan_cleanup`).

    Returns the folders deleted, or with ``dry_run`` the ones that would be. A folder that cannot
    be deleted is logged and left out.
    """
    if dry_run:
        return list(paths)
    deleted: list[Path] = []
    for path in paths:
        try:
            if path.is_symlink():
                log.warning("not deleting %s: it is a link", path)
                continue
            # meta.json goes last, so that a pass that fails half way is tried again.
            for entry in path.iterdir():
                if entry.name != "meta.json":
                    rmtree(entry)
            rmtree(path)
        except Exception as exc:  # one broken folder must not stop the Watchkeeper
            log.warning("cannot delete %s: %s", path, exc)
            continue
        deleted.append(path)
    if deleted:
        log.info("the janitor deleted %d finished job folder(s)", len(deleted))
    return deleted


def maybe_run(
    scratch: Path,
    state_dir: Path,
    now: float,
    *,
    keep_days: int,
    interval_s: float,
    active_keys: Callable[[], Iterable[str]],
) -> list[Path]:
    """One pass, unless the last one was less than ``interval_s`` ago. Returns the folders deleted.

    The time of the last pass is kept in ``state_dir``, so a restart does not reset it.
    """
    stamp = state_dir / STAMP_FILE
    try:
        last: float | None = float(stamp.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        last = None
    # A time in the future means the clock was set back: run, and record the new time.
    if last is not None and 0 <= now - last < interval_s:
        return []
    try:
        state_dir.mkdir(parents=True, exist_ok=True)
        stamp.write_text(f"{now}\n", encoding="utf-8")
    except OSError as exc:
        log.warning("the janitor is not running: cannot write %s: %s", stamp, exc)
        return []
    return run_cleanup(plan_cleanup(scratch, now, keep_days, active_keys()), dry_run=False)
