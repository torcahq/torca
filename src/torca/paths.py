"""Where torca keeps its files: XDG base directories with torca's own overrides."""

import contextlib
import os
import re
import secrets
import tempfile
from pathlib import Path

_APP = "torca"
_INSTALLATION_FILE = "installation"

DRAIN_FILE = "drain"
"""``<state_dir>/drain``: while it exists the host takes no new jobs (who and when inside)."""

HOLD_FILE = "hold"
"""``<state_dir>/hold``: the Watchkeeper's note to its worker child to take no new run, one reason
a line (a hard host check fails, this torca is too old for the Bridge, a restart for new runner
queues). It stays until the Watchkeeper stops the child (never while it may be starting a run) or
no reason is left."""

#: An installation id is part of every job key, so it must not contain the key's separator.
INSTALLATION_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,32}")


def _xdg_dir(variable: str, fallback: str) -> Path:
    value = os.environ.get(variable, "")
    # The XDG specification says to ignore relative values.
    base = Path(value) if os.path.isabs(value) else Path.home() / fallback
    return base / _APP


def config_dir() -> Path:
    """The config folder: ``TORCA_CONFIG_DIR``, else ``$XDG_CONFIG_HOME/torca``."""
    override = os.environ.get("TORCA_CONFIG_DIR")
    if override:
        return Path(override).expanduser()
    return _xdg_dir("XDG_CONFIG_HOME", ".config")


def data_dir(configured: str | None = None) -> Path:
    """The data folder: ``TORCA_DATA_DIR``, else ``configured``, else ``$XDG_DATA_HOME/torca``."""
    override = os.environ.get("TORCA_DATA_DIR") or configured
    if override:
        return Path(override).expanduser()
    return _xdg_dir("XDG_DATA_HOME", ".local/share")


def repos_dir(data_dir_override: str | None, configured: str | None) -> Path:
    """The torca repos folder: ``configured`` (no setting names it now), else ``<data dir>/repos``.

    ``data_dir_override`` is ``[bridge].data_dir`` (see :func:`data_dir`). Always absolute.
    """
    folder = Path(configured).expanduser() if configured else data_dir(data_dir_override) / "repos"
    return Path(os.path.abspath(folder))


def repos_entry(data_dir_override: str | None, configured: str | None, project: str) -> Path:
    """The torca repos entry (a bare repository) of ``project``: ``<repos dir>/<project>.git``."""
    return repos_dir(data_dir_override, configured) / f"{project}.git"


STATE_DIR_VAR = "TORCA_STATE_DIR"
"""Set by :func:`torca.prefect_io.configure` so that flow-run child processes of the Bridge use
the configured ``[bridge].state_dir`` (the pauses lock) without reading ``torca.toml``."""


def state_dir(configured: str | None = None) -> Path:
    """The state folder (logs, pid files, the pauses lock): ``configured``, else
    ``TORCA_STATE_DIR``, else ``$XDG_STATE_HOME/torca``."""
    override = configured or os.environ.get(STATE_DIR_VAR)
    if override:
        return Path(override).expanduser()
    return _xdg_dir("XDG_STATE_HOME", ".local/state")


def installation_id(data: Path | None = None) -> str:
    """Return this installation's id, generating and storing it on first use.

    ``data`` is the data folder (default: :func:`data_dir`). Concurrent first calls all get
    the same id. A damaged id file raises ``ValueError``: a new id would change every job key.
    """
    folder = data if data is not None else data_dir()
    path = folder / _INSTALLATION_FILE
    if not path.exists():
        folder.mkdir(parents=True, exist_ok=True)
        # Write a complete file first and then link it into place, which never overwrites.
        with tempfile.NamedTemporaryFile("w", dir=folder, encoding="utf-8") as tmp:
            tmp.write(secrets.token_hex(4) + "\n")
            tmp.flush()
            with contextlib.suppress(FileExistsError):
                os.link(tmp.name, path)
    value = path.read_text(encoding="utf-8").strip()
    if not INSTALLATION_ID_PATTERN.fullmatch(value):
        raise ValueError(f"{path} does not hold a valid installation id")
    return value
