"""Restore the Bridge store from a backup folder (``torca restore``).

A backup folder holds ``store.sqlite3``, ``config.tar.gz`` and ``manifest.json``. Everything is
checked before anything changes. The current store is moved aside, never deleted.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import shutil
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pydantic import BaseModel, NonNegativeInt, ValidationError

from torca.bridge import BridgeRunning, bridge_lock, bridge_running
from torca.store import DB_NAME, MIGRATIONS

BACKUP_FORMAT = 1
MANIFEST_NAME = "manifest.json"
STORE_NAME = "store.sqlite3"
CONFIG_ARCHIVE_NAME = "config.tar.gz"
BUNDLES_DIR = "repos"

#: Files SQLite keeps next to a database. A leftover one would be applied to the restored file.
_SIDECARS = ("-wal", "-shm", "-journal")


class RestoreError(Exception):
    """The backup cannot be restored."""


class _File(BaseModel):
    size: NonNegativeInt
    sha256: str


class _Manifest(BaseModel):
    format: int
    torca_version: str
    store_schema_version: int
    created_at: datetime
    files: dict[str, _File]


@dataclass(frozen=True, slots=True)
class RestorePlan:
    """A checked backup and where it goes."""

    backup: Path
    store: Path
    torca_version: str
    created_at: datetime
    store_sha256: str
    bundles: tuple[Path, ...] = ()
    """The torca repos bundles, which are never unpacked automatically."""

    @property
    def config_archive(self) -> Path:
        """The config backup, which is never unpacked automatically."""
        return self.backup / CONFIG_ARCHIVE_NAME


def _sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _is_bundle(name: str) -> bool:
    folder, _, file = name.partition("/")
    return folder == BUNDLES_DIR and file == Path(file).name and file.endswith(".bundle")


def _manifest(folder: Path) -> _Manifest:
    path = folder / MANIFEST_NAME
    try:
        manifest = _Manifest.model_validate_json(path.read_bytes())
    except FileNotFoundError:
        raise RestoreError(f"{path} is missing: not a backup folder") from None
    except ValidationError as error:
        raise RestoreError(f"{path} is not a valid manifest: {error}") from None
    if manifest.format != BACKUP_FORMAT:
        raise RestoreError(
            f"unknown backup format {manifest.format}; this torca reads format {BACKUP_FORMAT}"
        )
    return manifest


def _schema_version(store: Path) -> int:
    # immutable: SQLite must not create -wal or -shm files in the backup folder.
    uri = f"{store.resolve().as_uri()}?mode=ro&immutable=1"
    try:
        with contextlib.closing(sqlite3.connect(uri, uri=True)) as db:
            row = db.execute("SELECT version FROM schema_version").fetchone()
    except sqlite3.DatabaseError as error:
        raise RestoreError(f"{store} is not a torca store: {error}") from None
    if row is None:
        raise RestoreError(f"{store} is not a torca store: it has no schema version")
    return int(row[0])


def check(backup: Path, data_dir: Path) -> RestorePlan:
    """Check the backup folder and return what :func:`restore` would do. Changes nothing.

    Raises :class:`RestoreError`, also while the Bridge is running.
    """
    if bridge_running(data_dir):
        raise RestoreError(
            "stop the Bridge first: it is running (for example "
            "`systemctl --user stop torca-bridge.service`)"
        )
    manifest = _manifest(backup)
    for name in (STORE_NAME, CONFIG_ARCHIVE_NAME):
        if name not in manifest.files:
            raise RestoreError(f"the manifest does not list {name}")
    for name, expected in manifest.files.items():
        if name != Path(name).name and not _is_bundle(name):
            raise RestoreError(f"the manifest lists a file outside the backup folder: {name!r}")
        path = backup / name
        if not path.is_file():
            raise RestoreError(f"{path} is missing")
        if path.stat().st_size != expected.size:
            raise RestoreError(f"{path} has the wrong size: the backup is damaged")
        if _sha256(path) != expected.sha256:
            raise RestoreError(f"{path} has the wrong SHA-256: the backup is damaged")
    # The file is what counts, but a manifest that claims a newer schema is refused too.
    version = max(manifest.store_schema_version, _schema_version(backup / STORE_NAME))
    if version > len(MIGRATIONS):
        raise RestoreError(
            f"the backup has store schema version {version}; this torca knows up to "
            f"{len(MIGRATIONS)}. Upgrade torca."
        )
    return RestorePlan(
        backup=backup.resolve(),
        store=data_dir / DB_NAME,
        torca_version=manifest.torca_version,
        created_at=manifest.created_at,
        store_sha256=manifest.files[STORE_NAME].sha256,
        bundles=tuple(
            backup.resolve() / name for name in sorted(manifest.files) if _is_bundle(name)
        ),
    )


def aside_path(store: Path, now: datetime) -> Path:
    """The name the current store gets when it is moved aside at ``now``."""
    return store.with_name(f"{store.name}.before-restore-{now.astimezone(UTC):%Y%m%dT%H%M%SZ}")


def restore(plan: RestorePlan) -> Path | None:
    """Put the backup's store in place and return where the old one went (``None``: there was none).

    Holds the Bridge lock meanwhile, so that no Bridge starts halfway through.
    """
    store = plan.store
    try:
        with bridge_lock(store.parent):
            aside = aside_path(store, datetime.now(UTC))
            previous = aside if store.exists() else None
            moves = [
                (source, target)
                for suffix in ("", *_SIDECARS)
                if (source := store.with_name(store.name + suffix)).exists()
                for target in [aside.with_name(aside.name + suffix)]
            ]
            if any(target.exists() for _, target in moves):
                raise RestoreError(f"{aside} already exists; try again in a second")
            handle, name = tempfile.mkstemp(prefix=f"{store.name}.restore-", dir=store.parent)
            os.close(handle)
            partial = Path(name)
            try:
                shutil.copyfile(plan.backup / STORE_NAME, partial)
                if _sha256(partial) != plan.store_sha256:
                    raise RestoreError("the backup changed while it was being copied")
                with partial.open("rb") as file:
                    os.fsync(file.fileno())
                # The sidecars keep their suffix, so the old store still opens with its WAL.
                for source, target in moves:
                    source.rename(target)
                partial.replace(store)
            finally:
                partial.unlink(missing_ok=True)
    except BridgeRunning as error:
        raise RestoreError(f"stop the Bridge first: {error}") from None
    return previous
