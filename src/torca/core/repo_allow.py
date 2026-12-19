"""The host allow-list for repositories (``host.toml`` ``allowed_repos``, SPEC §10.4 S6).

The check uses the URLs a job will actually clone or fetch, never the JobSpec's ``repo.slug``: the
slug is free text from the Bridge, while the URL decides where git connects and where the git token
is sent. Both the URLs and the allow-list entries are reduced to canonical ids before comparing,
and only exact matches count. An id keeps the transport and any non-default port, so an entry
never lets the token travel over another protocol or to another service on the same host:

* ``https://Host/owner/name.git`` → ``https:host/owner/name`` (port 443 dropped, others kept);
* ``ssh://git@host:22/owner/name``, ``git@host:owner/name`` → ``ssh:host/owner/name``;
* ``http://…`` → ``http:…`` and ``git://…`` → ``git:…``: cleartext, allowed only when an entry
  names that exact URL;
* ``file:///srv/repo.git`` or an absolute path → ``file:/srv/repo`` (resolved, case kept);
* an entry ``owner/name`` (one slash, no host) means GitHub over HTTPS or SSH; an entry
  ``host/owner/name`` means that host over HTTPS or SSH.

Host and path are lower-cased; user, trailing ``/`` and ``.git`` are dropped. A URL that cannot be
reduced (an unknown form, a relative path) is never allowed.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from pathlib import Path
from urllib.parse import urlsplit

from torca.host.workspace import mirror_config, mirror_git_dir

DEFAULT_FORGE = "github.com"

# scp-like ``[user@]host:path``: no ``:`` ``/`` or ``@`` in the user part, one ``@`` at most, and
# the path does not start with ``/`` (git reads ``host:/path`` the same way, but torca refuses it).
_SCP = re.compile(r"^(?:[^@/:\s\[\]]+@)?(?P<host>[A-Za-z0-9.-]+):(?P<path>(?!/)[^\s@]+)$")
_SCHEME_CLASS = {
    "https": "https",
    "http": "http",
    "git": "git",
    "ssh": "ssh",
    "git+ssh": "ssh",
    "ssh+git": "ssh",
}
_DEFAULT_PORT = {"https": 443, "http": 80, "git": 9418, "ssh": 22}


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
            return _local(parts.path) if parts.path.startswith("/") and not parts.netloc else None
        kind = _SCHEME_CLASS.get(scheme)
        if kind is None or not parts.hostname:
            return None
        try:
            port = parts.port
        except ValueError:
            return None
        host = parts.hostname.lower()
        if port is not None and port != _DEFAULT_PORT[kind]:
            host = f"{host}:{port}"
        path = _clean_path(parts.path)
        return f"{kind}:{host}/{path.lower()}" if path else None
    if url.startswith(("/", "~")):
        return _local(url)
    m = _SCP.match(url)
    if m:
        path = _clean_path(m.group("path"))
        return f"ssh:{m.group('host').lower()}/{path.lower()}" if path else None
    return None


def entry_ids(entry: str) -> set[str]:
    """The canonical ids one ``allowed_repos`` entry allows: a URL or path allows exactly itself;
    ``host/owner/name`` and ``owner/name`` (= :data:`DEFAULT_FORGE`) allow HTTPS and SSH."""
    entry = entry.strip()
    if "://" in entry or entry.startswith(("/", "~")) or ":" in entry:
        rid = repo_id(entry)
        return {rid} if rid is not None else set()
    path = _clean_path(entry).lower()
    if not path or " " in path or "@" in path or "/" not in path:
        return set()
    if path.count("/") == 1:
        path = f"{DEFAULT_FORGE}/{path}"
    return {f"https:{path}", f"ssh:{path}"}


def public_entries(entries: Iterable[str]) -> list[str]:
    """``allowed_repos`` entries as they may be shown outside the host (WORKER-CONFIG-SHOW).

    A URL or scp-like entry becomes its canonical id, which has no user, password, token, query or
    fragment; a local path becomes just ``file:`` (no personal path); ``owner/name`` and
    ``host/owner/name`` stay as written (they cannot hold ``@``). An entry that allows nothing is
    left out.
    """
    shown: list[str] = []
    for entry in entries:
        ids = entry_ids(entry)
        if not ids:
            continue
        entry = entry.strip()
        if "://" in entry or entry.startswith(("/", "~")) or ":" in entry:
            (rid,) = ids
            text = "file:" if rid.startswith("file:") else rid
        else:
            # A query or fragment can carry a token and is never part of the name.
            text = _clean_path(entry.split("?")[0].split("#")[0]).lower()
        if text not in shown:
            shown.append(text)
    return shown


def allowed_ids(entries: Iterable[str]) -> set[str]:
    return {i for e in entries for i in entry_ids(e)}


def url_allowed(url: str, allowed: Sequence[str]) -> bool:
    """True if ``allowed`` is empty (any repository) or ``url`` reduces to one of its ids."""
    if not allowed:
        return True
    rid = repo_id(url)
    return rid is not None and rid in allowed_ids(allowed)


def same_repo(a: str, b: str) -> bool:
    """True if two URLs name the same repository (transport and port may differ)."""
    ida, idb = repo_id(a), repo_id(b)
    if ida is None or idb is None:
        return False
    if ida.startswith("file:") or idb.startswith("file:"):
        return ida == idb
    return ida.split(":", 1)[1] == idb.split(":", 1)[1]


def mirror_origin(mirror: Path) -> str | None:
    """``remote.origin.url`` of the mirror at ``mirror``, or ``None`` when it is not a plain git
    repository (see :func:`torca.host.workspace.mirror_git_dir`) or has no single origin URL."""
    git_dir = mirror_git_dir(mirror)
    if git_dir is None:
        return None
    keys = mirror_config(git_dir)
    urls = (keys or {}).get("remote.origin.url", [])
    return urls[0] if len(urls) == 1 and urls[0] else None


def disallowed(
    repo_url: str,
    context_urls: Sequence[str],
    mirror_path: str | None,
    allowed: Sequence[str],
) -> str | None:
    """Why the job may not run here, or ``None`` when every URL it would use is allowed.

    Checks the main clone URL, every context repository URL and, when ``mirror_path`` is an
    existing directory, that the mirror's ``origin`` is the same repository as the clone URL.
    (The mirror refresh itself fetches the checked clone URL, never the mirror's own remote:
    :meth:`torca.host.workspace.Workspace.clone`.)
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
            if origin is None or not same_repo(origin, repo_url):
                return (
                    f"mirror {mirror_path} does not mirror {repo_url} "
                    "(its origin differs; allowed_repos)"
                )
    return None
