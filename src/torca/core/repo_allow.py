"""The host allow-list for repositories (``host.toml`` ``allowed_repos``, SPEC §10.4 S6).

The check uses the URLs a job will actually clone or fetch, never the JobSpec's ``repo.slug``: the
slug is free text from the Bridge, while the URL decides where git connects and where the git token
is sent. Both the URLs and the allow-list entries are reduced to one canonical id before comparing:

* ``https://Host/owner/name.git``, ``ssh://git@host:22/owner/name``, ``git@host:owner/name`` →
  ``host/owner/name`` (host and path lower-cased, port, user, trailing ``/`` and ``.git`` dropped);
* ``file:///srv/repo.git`` or an absolute path → ``file:/srv/repo`` (resolved, case kept);
* an entry ``owner/name`` (one slash, no host) means ``github.com/owner/name``; an entry
  ``host/owner/name`` is taken as an id as it is.

A URL that cannot be reduced (an unknown form, a relative path) is never allowed.
"""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Iterable, Sequence
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_FORGE = "github.com"

_SCP = re.compile(r"^(?:[^@/\s]+@)?(?P<host>[A-Za-z0-9.-]+):(?P<path>(?!/)[^\s]+)$")
_NETWORK_SCHEMES = {"http", "https", "ssh", "git", "git+ssh", "ssh+git"}
_MIRROR_GIT_TIMEOUT_S = 10


def _clean_path(path: str) -> str:
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[: -len(".git")]
    return path.rstrip("/")


def _local(path: str) -> str:
    return "file:/" + _clean_path(str(Path(path).expanduser().resolve()))


def repo_id(url: str) -> str | None:
    """The canonical id of a clone URL, or ``None`` if it is not a form torca knows."""
    url = url.strip()
    if not url:
        return None
    if "://" in url:
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        if scheme == "file":
            return _local(parts.path) if parts.path.startswith("/") else None
        if scheme not in _NETWORK_SCHEMES or not parts.hostname:
            return None
        path = _clean_path(parts.path)
        return f"{parts.hostname.lower()}/{path.lower()}" if path else None
    if url.startswith(("/", "~")):
        return _local(url)
    m = _SCP.match(url)
    if m:
        path = _clean_path(m.group("path"))
        return f"{m.group('host').lower()}/{path.lower()}" if path else None
    return None


def entry_id(entry: str) -> str | None:
    """The canonical id of one ``allowed_repos`` entry: a URL, a path, ``host/owner/name`` or
    ``owner/name`` (= :data:`DEFAULT_FORGE`)."""
    entry = entry.strip()
    as_url = repo_id(entry)
    if as_url is not None and ("://" in entry or entry.startswith(("/", "~")) or ":" in entry):
        return as_url
    path = _clean_path(entry)
    if not path or ":" in path or " " in path:
        return None
    if path.count("/") == 1:
        return f"{DEFAULT_FORGE}/{path.lower()}"
    return path.lower()


def allowed_ids(entries: Iterable[str]) -> set[str]:
    return {i for i in (entry_id(e) for e in entries) if i is not None}


def url_allowed(url: str, allowed: Sequence[str]) -> bool:
    """True if ``allowed`` is empty (any repository) or ``url`` reduces to one of its ids."""
    if not allowed:
        return True
    rid = repo_id(url)
    return rid is not None and rid in allowed_ids(allowed)


def mirror_origin(mirror: Path) -> str | None:
    """``remote.origin.url`` of the git repository at ``mirror`` (bare or not), or ``None``.

    Reads the repository's own config file with ``git config --file``, so a directory that is not
    a repository never picks up the config of a repository above it."""
    dot_git = mirror / ".git"
    config = dot_git / "config" if dot_git.is_dir() else mirror / "config"
    if not config.is_file():
        return None
    try:
        out = subprocess.run(  # noqa: S603 - fixed argv, no shell
            ["git", "config", "--file", str(config), "--get", "remote.origin.url"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=_MIRROR_GIT_TIMEOUT_S,
            check=False,
            env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    value = out.stdout.strip()
    return value if out.returncode == 0 and value else None


def disallowed(
    repo_url: str,
    context_urls: Sequence[str],
    mirror_path: str | None,
    allowed: Sequence[str],
) -> str | None:
    """Why the job may not run here, or ``None`` when every URL it would use is allowed.

    Checks the main clone URL, every context repository URL and, when ``mirror_path`` is an
    existing directory, that the mirror's ``origin`` is the same repository as the clone URL (the
    mirror is fetched with the job's git token).
    """
    if not allowed:
        return None
    for url in (repo_url, *context_urls):
        if not url_allowed(url, allowed):
            return f"repository {url} is not in allowed_repos"
    if mirror_path:
        mirror = Path(mirror_path).expanduser()
        if mirror.is_dir():
            origin = mirror_origin(mirror)
            if origin is None or repo_id(origin) != repo_id(repo_url):
                return (
                    f"mirror {mirror_path} does not mirror {repo_url} "
                    "(its origin differs; allowed_repos)"
                )
    return None
