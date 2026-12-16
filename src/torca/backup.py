"""Dated backups of the Bridge's data: the store and the config folder.

A backup is a folder named by UTC time (``YYYYMMDDTHHMMSSZ``) holding ``store.sqlite3``,
``config.tar.gz`` and ``manifest.json``. Restore is built against this format.
"""

import contextlib
import hashlib
import logging
import os
import re
import shutil
import sqlite3
import tarfile
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel

from torca import __version__
from torca.store import BUSY_TIMEOUT_MS, DB_NAME

STORE_FILE = "store.sqlite3"
CONFIG_FILE = "config.tar.gz"
MANIFEST_FILE = "manifest.json"
LAST_BACKUP_FILE = "last_backup"
DEFAULT_KEEP = 14

_NAME_FORMAT = "%Y%m%dT%H%M%SZ"
_NAME_PATTERN = re.compile(r"[0-9]{8}T[0-9]{6}Z")

log = logging.getLogger(__name__)


class BackupError(Exception):
    """A backup that cannot be made."""


class FileEntry(BaseModel):
    """The size and SHA-256 of one file of a backup."""

    size: int
    sha256: str


class Manifest(BaseModel):
    """``manifest.json``."""

    format: Literal[1] = 1
    torca_version: str
    store_schema_version: int
    created_at: datetime
    files: dict[str, FileEntry]


def _copy_store(source: Path, target: Path) -> int:
    """Copy the store with SQLite's online backup API; returns the copy's schema version."""
    if not source.is_file():
        raise BackupError(f"there is no store at {source}")
    # Not through Store, which would upgrade the schema; "rw" never creates a missing file.
    uri = f"{source.resolve().as_uri()}?mode=rw"
    timeout = BUSY_TIMEOUT_MS / 1000
    with (
        contextlib.closing(sqlite3.connect(uri, uri=True, timeout=timeout)) as db,
        contextlib.closing(sqlite3.connect(target)) as copy,
    ):
        db.backup(copy)
        row = copy.execute("SELECT version FROM schema_version").fetchone()
    if row is None:
        raise BackupError(f"{source} has no schema version")
    return int(row[0])


def _archive_config(folder: Path, target: Path) -> None:
    """Write the contents of ``folder`` to a ``tar.gz`` that only its owner can read."""
    descriptor = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with open(descriptor, "wb") as file:
        os.fchmod(file.fileno(), 0o600)  # whatever the umask says
        # Symlinks are followed: the backup must hold the files, not links to the lost disk.
        with tarfile.open(fileobj=file, mode="w:gz", dereference=True) as archive:
            if folder.is_dir():
                for path in sorted(folder.iterdir()):
                    archive.add(path, arcname=path.name)
            else:
                log.warning("there is no config folder at %s; the archive is empty", folder)


def _entry(path: Path) -> FileEntry:
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256")
    return FileEntry(size=path.stat().st_size, sha256=digest.hexdigest())


def _prune(target: Path, keep: int, newest: Path) -> None:
    """Delete the oldest backup folders so that ``keep`` remain, ``newest`` among them."""
    older = sorted(
        path
        for path in target.iterdir()
        if _NAME_PATTERN.fullmatch(path.name)
        and path.name != newest.name
        and path.is_dir()
        and not path.is_symlink()
    )
    for path in older[: max(len(older) - (keep - 1), 0)]:
        shutil.rmtree(path)


def create_backup(
    data_dir: Path,
    config_dir: Path,
    *,
    target: Path | None = None,
    keep: int = DEFAULT_KEEP,
    now: datetime | None = None,
) -> tuple[Path, Manifest]:
    """Back up the store and the config folder; returns the new folder and its manifest.

    ``target`` defaults to ``<data_dir>/backups``. After the backup is written, its time is
    recorded in ``data_dir`` and the oldest backups beyond ``keep`` are deleted. Raises
    :class:`BackupError`, :class:`OSError` or :class:`sqlite3.Error`; a failed backup leaves
    no backup folder behind and deletes none.
    """
    if keep < 1:
        raise ValueError(f"keep must be at least 1, got {keep}")
    created = (now or datetime.now(UTC)).astimezone(UTC).replace(microsecond=0)
    target = target if target is not None else data_dir / "backups"
    target.mkdir(parents=True, exist_ok=True)
    folder = target / created.strftime(_NAME_FORMAT)
    if folder.exists():
        raise BackupError(f"{folder} already exists; try again in a second")

    # Built under another name (mode 0700), so that a backup folder is always complete.
    partial = Path(tempfile.mkdtemp(prefix=".partial-", dir=target))
    try:
        schema = _copy_store(data_dir / DB_NAME, partial / STORE_FILE)
        (partial / STORE_FILE).chmod(0o600)
        _archive_config(config_dir, partial / CONFIG_FILE)
        manifest = Manifest(
            torca_version=__version__,
            store_schema_version=schema,
            created_at=created,
            files={name: _entry(partial / name) for name in (STORE_FILE, CONFIG_FILE)},
        )
        (partial / MANIFEST_FILE).write_text(
            manifest.model_dump_json(indent=2) + "\n", encoding="utf-8"
        )
        partial.rename(folder)
    finally:
        shutil.rmtree(partial, ignore_errors=True)  # already gone after a successful rename

    (data_dir / LAST_BACKUP_FILE).write_text(created.isoformat() + "\n", encoding="utf-8")
    _prune(target, keep, folder)
    return folder, manifest


def last_backup_at(data_dir: Path) -> datetime | None:
    """When the last successful backup was made, or ``None`` if none is recorded."""
    try:
        text = (data_dir / LAST_BACKUP_FILE).read_text(encoding="utf-8")
        when = datetime.fromisoformat(text.strip())
    except (FileNotFoundError, ValueError):
        return None
    return when if when.tzinfo is not None else None
