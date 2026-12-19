"""The host janitor: archive and delete finished job folders (SPEC §11.6, §11.7 stages 3 and 5).

Stage 3: a finished job folder is deleted after a retention period, first archived as
``<archive_dir>/<host>/<yyyy-mm>/<job>.tar.gz`` (``meta.json``, ``logs/``, ``out/``) unless the
archive is off. Stage 5: when scratch runs low on space, finished job folders go oldest first, then
the configured git mirrors under scratch (:func:`relieve`).

The Watchkeeper calls :func:`maybe_run` on every tick and :func:`relieve` on every check;
``torca janitor`` runs one stage 3 pass by hand. See ``docs/janitor.md``.
"""

from __future__ import annotations

import contextlib
import glob
import logging
import os
import re
import shutil
import stat
import tarfile
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from torca.config.schema import HostConfig

__all__ = [
    "ARCHIVED_PARTS",
    "CONSOLE_LOG",
    "EVICT_MARGIN",
    "PRESSURE_FACTOR",
    "STAMP_FILE",
    "Archive",
    "archive_job",
    "archive_settings",
    "disk_pressure",
    "evict",
    "find_archive",
    "maybe_run",
    "plan_cleanup",
    "plan_console_purge",
    "prune_archives",
    "purge_console",
    "relieve",
    "rmtree",
    "run_cleanup",
]

log = logging.getLogger(__name__)

STAMP_FILE = "janitor.last"
"""``<state_dir>/janitor.last``: the wall time of the last scheduled pass."""

ARCHIVED_PARTS = ("meta.json", "logs", "out")
"""What of a job folder goes into its archive (SPEC §11.6)."""

CONSOLE_LOG = "logs/console.log"
"""The console text of a job, relative to its folder: kept ``console_keep_days``, never archived."""

EVICT_MARGIN = 1.1
"""Eviction goes on until free space is above ``min_free_disk_gb`` times this."""

PRESSURE_FACTOR = 2.0
"""The host report says ``disk_pressure`` below ``min_free_disk_gb`` times this."""

_GB = 1024**3


@dataclass(frozen=True)
class Archive:
    """Where and for how long archives of deleted job folders are kept."""

    dir: Path
    host: str
    keep_days: int


def archive_settings(host: HostConfig, state_dir: Path) -> Archive | None:
    """The archive of ``host.toml`` ``[janitor]``, or ``None`` when ``archive = false``."""
    cfg = host.janitor
    if not cfg.archive:
        return None
    folder = Path(cfg.archive_dir).expanduser() if cfg.archive_dir else state_dir / "archive"
    return Archive(dir=folder, host=host.name, keep_days=cfg.archive_keep_days)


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


def plan_console_purge(
    scratch: Path, now: float, keep_days: int, active_keys: Iterable[str]
) -> list[Path]:
    """The ``logs/console.log`` files to delete: of finished jobs last updated more than
    ``keep_days`` ago, with the same safety rules as :func:`plan_cleanup`."""
    from torca.host.watchkeeper import read_jobs

    jobs_dir = scratch.resolve() / "jobs"
    active = set(active_keys)
    planned: list[Path] = []
    for job in read_jobs(scratch):
        if job.active or job.job_key in active or now - job.updated_at <= keep_days * 86400:
            continue
        if job.root.resolve().parent != jobs_dir:
            continue
        path = job.root / CONSOLE_LOG
        # A link is removed as a link; a folder or a missing file is not ours to delete.
        if path.is_symlink() or path.is_file():
            planned.append(path)
    return planned


def purge_console(
    scratch: Path, now: float, keep_days: int, active_keys: Iterable[str], *, dry_run: bool = False
) -> list[Path]:
    """Delete the console logs of :func:`plan_console_purge`. Returns the files deleted (with
    ``dry_run``, the ones that would be). A file that cannot be deleted is logged and left out."""
    planned = plan_console_purge(scratch, now, keep_days, active_keys)
    if dry_run:
        return planned
    deleted: list[Path] = []
    for path in planned:
        try:
            path.unlink()
        except FileNotFoundError:
            continue
        except OSError as exc:
            log.warning("cannot delete the console log %s: %s", path, exc)
            continue
        deleted.append(path)
    if deleted:
        log.info("the janitor deleted %d console log(s)", len(deleted))
    return deleted


def _archive_name(host: str) -> str:
    return host.replace("/", "_").replace("\\", "_") or "host"


def archive_job(root: Path, archive: Archive, now: float) -> Path:
    """Write ``<dir>/<host>/<yyyy-mm>/<job>.tar.gz`` of ``meta.json``, ``logs/`` and ``out/``
        of the job folder ``root``, read it back to check it, and return its path.

        The month is the month of ``now`` (UTC). An existing archive is never replaced: a second one
    gets the name ``<job>.<n>.tar.gz``. Links are stored as links, never followed. Raises
        ``OSError`` or ``tarfile.TarError`` if the archive cannot be written or does not read back.
    """
    month = datetime.fromtimestamp(now, tz=UTC).strftime("%Y-%m")
    folder = archive.dir / _archive_name(archive.host) / month
    folder.mkdir(parents=True, exist_ok=True)
    # Never replace an archive: a pass that failed half way would archive what is left.
    dest = folder / f"{root.name}.tar.gz"
    n = 1
    while dest.exists():
        n += 1
        dest = folder / f"{root.name}.{n}.tar.gz"
    tmp = dest.with_name(f".{dest.name}.{os.getpid()}.tmp")
    try:
        written: list[str] = []
        console = f"{root.name}/{CONSOLE_LOG}"  # console text is never archived
        with tarfile.open(tmp, "w:gz") as tar:
            for part in ARCHIVED_PARTS:
                path = root / part
                if path.exists() or path.is_symlink():
                    tar.add(
                        path,
                        arcname=f"{root.name}/{part}",
                        recursive=True,
                        filter=lambda info: None if info.name == console else info,
                    )
                    written.append(f"{root.name}/{part}")
        # Read every byte back: a bad gzip stream or a short file fails here, before the delete.
        with tarfile.open(tmp, "r:gz") as tar:
            names = set()
            for member in tar:
                names.add(member.name)
                if member.isfile():
                    data = tar.extractfile(member)
                    if data is None or len(data.read()) != member.size:
                        raise tarfile.TarError(f"{member.name} does not read back")
        missing = [name for name in written if name not in names]
        if missing:
            raise tarfile.TarError(f"{', '.join(missing)} missing from the archive")
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)
    return dest


def find_archive(root: Path, archive: Archive) -> Path | None:
    """An existing archive of the job folder ``root`` (``<job>.tar.gz`` or ``<job>.<n>.tar.gz`` in
    any month folder of this host), or ``None``.

    A folder whose delete failed after a good archive is not archived again on the next pass.
    """
    pattern = re.compile(rf"{re.escape(root.name)}(\.\d+)?\.tar\.gz")
    base = archive.dir / _archive_name(archive.host)
    try:
        months = sorted(p for p in base.iterdir() if p.is_dir() and not p.is_symlink())
    except OSError:
        return None
    for month in months:
        for path in sorted(month.glob(f"{glob.escape(root.name)}*.tar.gz")):
            if pattern.fullmatch(path.name) and path.is_file():
                return path
    return None


def prune_archives(archive: Archive, now: float) -> list[Path]:
    """Delete archives last written more than ``keep_days`` ago, and month folders left empty.

    Returns the archives deleted.
    """
    base = archive.dir / _archive_name(archive.host)
    deleted: list[Path] = []
    try:
        months = sorted(p for p in base.iterdir() if p.is_dir() and not p.is_symlink())
    except OSError:
        return deleted
    for month in months:
        for path in sorted(month.glob("*.tar.gz")):
            try:
                if not path.is_file() or now - path.stat().st_mtime <= archive.keep_days * 86400:
                    continue
                path.unlink()
            except OSError as exc:
                log.warning("cannot delete the archive %s: %s", path, exc)
                continue
            deleted.append(path)
        with contextlib.suppress(OSError):
            month.rmdir()  # only when empty
    if deleted:
        log.info("the janitor deleted %d old archive(s)", len(deleted))
    return deleted


def run_cleanup(
    paths: Sequence[Path],
    dry_run: bool,
    *,
    archive: Archive | None = None,
    now: float | None = None,
    archive_required: bool = True,
) -> list[Path]:
    """Delete the job folders ``paths`` (from :func:`plan_cleanup`), each archived first when
    ``archive`` is given (stage 3) and it has no archive yet (:func:`find_archive`).

    Returns the folders deleted, or with ``dry_run`` the ones that would be. A folder that cannot
    be archived or deleted is logged and left out (and, if its archive failed, left in place).
    With ``archive_required=False`` (eviction: free space comes first) a folder whose archive
    fails is deleted without one.
    """
    if dry_run:
        return list(paths)
    deleted: list[Path] = []
    for path in paths:
        try:
            if path.is_symlink():
                log.warning("not deleting %s: it is a link", path)
                continue
            if archive is not None and find_archive(path, archive) is None:
                try:
                    archive_job(
                        path, archive, now if now is not None else datetime.now(UTC).timestamp()
                    )
                except (OSError, tarfile.TarError) as exc:
                    if archive_required:
                        raise
                    log.warning("deleting %s without an archive: %s", path, exc)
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
    archive: Archive | None = None,
    console_keep_days: int | None = None,
) -> list[Path]:
    """One pass, unless the last one was less than ``interval_s`` ago. Returns the folders deleted.

    With ``archive``, each folder is archived before it is deleted, and old archives are pruned.
    With ``console_keep_days``, ``logs/console.log`` of finished jobs older than that is deleted.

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
    if console_keep_days is not None:
        try:
            purge_console(scratch, now, console_keep_days, active_keys())
        except Exception as exc:  # the console purge must not stop the folder pass
            log.warning("the janitor cannot purge console logs: %s", exc)
    planned = plan_cleanup(scratch, now, keep_days, active_keys())
    deleted = run_cleanup(planned, dry_run=False, archive=archive, now=now)
    if archive is not None:
        prune_archives(archive, now)
    return deleted


# ------------------------------------------------------------------------- stage 5: eviction


def _free_gb(scratch: Path, free_bytes: Callable[[Path], int]) -> float:
    path = scratch
    while not path.exists() and path != path.parent:
        path = path.parent
    return free_bytes(path) / _GB


def _inside(path: Path, folder: Path) -> bool:
    """Whether ``path`` (links resolved) is strictly inside ``folder``."""
    resolved = path.resolve()
    return resolved != folder and resolved.is_relative_to(folder)


def evict(
    scratch: Path,
    min_free_gb: float,
    *,
    active_keys: Iterable[str],
    free_bytes: Callable[[Path], int] | None = None,
    archive: Archive | None = None,
    mirrors: Sequence[Path] = (),
    now: float | None = None,
) -> list[Path]:
    """Stage 5: when scratch has less than ``min_free_gb`` free, delete finished job folders
    oldest first (archived first with ``archive``, but deleted anyway if the archive fails), then
    the git ``mirrors`` that are under scratch, until more than ``min_free_gb`` times
    :data:`EVICT_MARGIN` is free.

    Never an unfinished job, one in ``active_keys``, or anything not really inside scratch.
    Returns what was deleted.
    """
    from torca.host.watchkeeper import read_jobs

    free_of = free_bytes or (lambda path: shutil.disk_usage(path).free)
    if _free_gb(scratch, free_of) >= min_free_gb:
        return []
    target = min_free_gb * EVICT_MARGIN
    root = scratch.resolve()
    jobs_dir = root / "jobs"
    active = set(active_keys)
    stamp = now if now is not None else datetime.now(UTC).timestamp()
    finished = sorted(
        (job for job in read_jobs(scratch) if not job.active and job.job_key not in active),
        key=lambda job: (job.updated_at, job.root.name),
    )
    deleted: list[Path] = []
    for job in finished:
        if job.root.resolve().parent != jobs_dir:
            log.warning("not evicting %s: it is outside %s", job.root, jobs_dir)
            continue
        deleted += run_cleanup(
            [job.root], dry_run=False, archive=archive, now=stamp, archive_required=False
        )
        if _free_gb(scratch, free_of) > target:
            break
    else:
        for mirror in mirrors:
            if _free_gb(scratch, free_of) > target:
                break
            mirror = mirror.expanduser()
            if mirror.is_symlink() or not mirror.exists():
                continue
            if (
                not _inside(mirror, root)
                or _inside(mirror, jobs_dir)
                or mirror.resolve() == jobs_dir
            ):
                log.warning("not evicting the mirror %s: it is not a mirror under %s", mirror, root)
                continue
            try:
                rmtree(mirror)
            except OSError as exc:
                log.warning("cannot delete the mirror %s: %s", mirror, exc)
                continue
            deleted.append(mirror)
    if deleted:
        log.warning(
            "scratch was low on space: the janitor evicted %d folder(s); %.1f GB free now",
            len(deleted),
            _free_gb(scratch, free_of),
        )
    return deleted


def disk_pressure(free_gb: float | None, min_free_gb: float, guard_ok: bool) -> bool:
    """Whether the host report says ``disk_pressure``: the disk guard failed, or scratch has
    less than ``min_free_gb`` times :data:`PRESSURE_FACTOR` free."""
    if not guard_ok:
        return True
    return free_gb is not None and free_gb < min_free_gb * PRESSURE_FACTOR


def relieve(
    scratch: Path,
    min_free_gb: float,
    *,
    guard_ok: bool,
    active_keys: Callable[[], Iterable[str]],
    free_bytes: Callable[[Path], int] | None = None,
    archive: Archive | None = None,
    mirrors: Sequence[Path] = (),
    now: float | None = None,
) -> bool:
    """Run :func:`evict` if scratch is low, then return :func:`disk_pressure` for the report.

    Never raises: a failure is logged and the host reported under pressure.
    """
    free_of = free_bytes or (lambda path: shutil.disk_usage(path).free)
    try:
        if _free_gb(scratch, free_of) < min_free_gb:
            evict(
                scratch,
                min_free_gb,
                active_keys=active_keys(),
                free_bytes=free_of,
                archive=archive,
                mirrors=mirrors,
                now=now,
            )
        free: float | None = _free_gb(scratch, free_of)
    except Exception as exc:  # the janitor must never stop the Watchkeeper
        log.warning("the janitor cannot check free space on %s: %s", scratch, exc)
        return True
    return disk_pressure(free, min_free_gb, guard_ok)
