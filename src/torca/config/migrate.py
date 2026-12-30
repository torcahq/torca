"""Config file versions and the mechanical migrations between them (SPEC §6.4).

``torca.toml`` and ``host.toml`` carry a top-level ``version``; a file without one is version 1.
A change that breaks old files raises the kind's number in :data:`CURRENT` and registers the step
from the number before it in :data:`MIGRATIONS`.
"""

import difflib
import os
import re
import shutil
import tempfile
import tomllib
from collections.abc import Callable, Mapping
from itertools import count
from pathlib import Path
from typing import Any, Literal

import tomlkit
from tomlkit.exceptions import TOMLKitError

from torca.config.load import CONFIG_VAR, HOST_CONFIG_VAR, ConfigError
from torca.control import ViewModel
from torca.paths import config_dir

Kind = Literal["torca", "host"]
#: A step from version ``n`` to ``n+1``. It edits the document in place, so comments stay,
#: and leaves ``version`` alone.
Migration = Callable[[tomlkit.TOMLDocument], None]
Registry = Mapping[str, Mapping[int, Migration]]

#: The version of each kind of file that this torca reads.
CURRENT: dict[str, int] = {"torca": 1, "host": 1}
#: ``MIGRATIONS[kind][n]`` migrates from ``n`` to ``n+1``. No breaking change has been made yet.
MIGRATIONS: dict[str, dict[int, Migration]] = {"torca": {}, "host": {}}


class MigrateResult(ViewModel):
    """The versions of a file before and after migration, and the change as a unified diff."""

    old: int
    new: int
    diff: str


def config_file(kind: Kind, path: str | os.PathLike[str] | None = None) -> tuple[Path, bool]:
    """The file of ``kind`` that torca reads, and whether it was named (option or variable).

    The same choice as in :mod:`torca.config.load`: only the default file may be absent.
    """
    variable = CONFIG_VAR if kind == "torca" else HOST_CONFIG_VAR
    named = path or os.environ.get(variable)
    if named:
        return Path(named).expanduser(), True
    return config_dir() / f"{kind}.toml", False


def read_document(path: Path) -> tomlkit.TOMLDocument:
    """Parse ``path``, keeping comments and layout. Raises :class:`ConfigError`."""
    try:
        return tomlkit.parse(path.read_bytes().decode("utf-8"))
    except OSError as error:
        raise ConfigError(path, [("", f"cannot read: {error.strerror}")]) from None
    except UnicodeDecodeError:
        raise ConfigError(path, [("", "not a UTF-8 file")]) from None
    except TOMLKitError as error:
        raise ConfigError(path, [("", f"not valid TOML: {error}")]) from None


def _version(doc: Mapping[str, Any], kind: Kind, source: Path, current: Mapping[str, int]) -> int:
    """The version of ``doc``; raises :class:`ConfigError` if it is no number or too new."""
    version = doc.get("version", 1)
    # bool is a subclass of int; tomlkit integers are too.
    if isinstance(version, bool) or not isinstance(version, int):
        raise ConfigError(source, [("version", "expected an integer")])
    if version > current[kind]:
        message = (
            f"written by a newer torca (version {int(version)}, this torca reads "
            f"{current[kind]}); upgrade torca"
        )
        raise ConfigError(source, [("version", message)])
    return int(version)


def check_version(
    doc: Mapping[str, Any],
    kind: Kind,
    source: Path,
    *,
    current: Mapping[str, int] = CURRENT,
) -> None:
    """Raise :class:`ConfigError` unless ``doc`` has the current version of its kind.

    For an older file the message says to run ``torca config migrate``.
    """
    version = _version(doc, kind, source, current)
    if version < current[kind]:
        message = (
            f"old file format (version {version}, current is {current[kind]}); "
            "run `torca config migrate`"
        )
        raise ConfigError(source, [("version", message)])


def _backup(path: Path) -> Path:
    """Copy ``path`` to ``<path>.bak-<n>`` with the first free ``n``; never overwrites."""
    for number in count(1):
        backup = path.with_name(f"{path.name}.bak-{number}")
        try:
            with backup.open("xb") as file:
                # Restrict the copy before it has content; copystat then gives the real mode.
                backup.chmod(0o600)
                file.write(path.read_bytes())
        except FileExistsError:
            continue
        shutil.copystat(path, backup)
        return backup
    raise AssertionError("unreachable")


def _replace(path: Path, content: bytes) -> None:
    """Replace the content of ``path`` atomically, keeping its mode and any symlink to it."""
    target = path.resolve()
    handle, name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    temporary = Path(name)
    try:
        with os.fdopen(handle, "wb") as file:
            file.write(content)
        shutil.copymode(target, temporary)
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)


_HEADER = re.compile(r"^(\s*\[\[?\s*)projects(\s*[.\]])", re.MULTILINE)
_ROOT_KEY = re.compile(r"^(\s*)projects(\s*[.=])")


def projects_to_repos(text: str, path: Path) -> str:
    """``text`` with ``[projects.<name>]`` renamed ``[repos.<name>]`` (LEAN-REPOS-CONFIG).

    Only the names change: comments, order and spacing stay. A file that reads differently after
    the change (a name in both tables, or a form this does not know) raises :class:`ConfigError`
    and is left alone.
    """
    try:
        before = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(path, [("", f"not valid TOML: {error}")]) from None
    if "projects" not in before:
        return text
    lines, in_root = [], True
    for line in text.splitlines(keepends=True):
        if line.lstrip().startswith("["):
            in_root = False
            line = _HEADER.sub(r"\1repos\2", line)
        elif in_root:
            line = _ROOT_KEY.sub(r"\1repos\2", line)
        lines.append(line)
    after = "".join(lines)
    expected = dict(before)
    tables = expected.pop("projects")
    repos = expected.get("repos", {})
    clash = sorted(set(tables) & set(repos)) if isinstance(tables, dict) else []
    if clash:
        message = f"[projects.{clash[0]}] and [repos.{clash[0]}] are both there: keep one"
        raise ConfigError(path, [(f"projects.{clash[0]}", message)])
    if isinstance(tables, dict) and isinstance(repos, dict):
        expected["repos"] = {**repos, **tables}
    try:
        renamed = tomllib.loads(after)
    except tomllib.TOMLDecodeError:
        renamed = None
    if renamed != expected:
        message = "cannot rename [projects] to [repos] here: do it by hand"
        raise ConfigError(path, [("projects", message)])
    return after


def migrate(
    path: Path,
    kind: Kind,
    *,
    write: bool = False,
    migrations: Registry = MIGRATIONS,
    current: Mapping[str, int] = CURRENT,
) -> MigrateResult:
    """Migrate the file at ``path`` to the current version of ``kind``.

    Without ``write`` nothing on disk changes. With it, a file that needs migration is first
    copied to ``<file>.bak-<n>``. Raises :class:`ConfigError` for a file that cannot be read,
    was written by a newer torca or has no registered way to the current version.
    """
    doc = read_document(path)
    old = _version(doc, kind, path, current)
    new = current[kind]
    before = tomlkit.dumps(doc)
    for version in range(old, new):
        step = migrations.get(kind, {}).get(version)
        if step is None:
            message = f"no migration from version {version} to {version + 1}"
            raise ConfigError(path, [("version", message)])
        step(doc)
        doc["version"] = version + 1
    after = tomlkit.dumps(doc)
    if kind == "torca":
        after = projects_to_repos(after, path)
    if after == before:
        return MigrateResult(old=old, new=new, diff="")
    lines = difflib.unified_diff(
        before.splitlines(), after.splitlines(), str(path), str(path), lineterm=""
    )
    diff = "".join(f"{line}\n" for line in lines)
    if write:
        try:
            _backup(path)
            _replace(path, after.encode("utf-8"))
        except OSError as error:
            raise ConfigError(path, [("", f"cannot write: {error.strerror}")]) from None
    return MigrateResult(old=old, new=new, diff=diff)
