"""Repositories in the Bridge store (LEAN-REPOS-DB): tables ``repos`` and ``repo_events``.

A repository is a row: its name, address (no credentials), route, base branch, publisher, the
other settings of a profile as JSON, who made it, when and how (``file``, ``ticket``, ``cli``).
No entry in ``torca.toml`` is needed: a ticket that names an address registers it
(:func:`register_in`, in the transaction of the ticket).

**One read path.** :func:`profile_of` / :func:`profile` give the :class:`ProjectConfig` of a row;
:func:`apply` lays the profiles of the store over the configuration, so that ``config.projects``
is what the store holds. :func:`torca.config.load.load_config` calls :func:`overlay` (read-only),
so every reader of ``config.projects`` sees the store with no change of its own. Nothing is kept
in the process between passes.

**The file is imported once** (:func:`ensure_imported`): each ``[repos.*]`` / ``[projects.*]``
entry becomes a row under its present name, then ``repo_import`` holds a row and the store is the
truth. The file is never written; :func:`file_warnings` lists what of it is left.

Every change writes one ``repo_events`` row with who, when, old and new value; a change to the
value already there writes nothing.
"""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal
from urllib.parse import urlsplit

from pydantic import JsonValue, ValidationError

from torca import paths
from torca.config.schema import ProjectConfig, TorcaConfig
from torca.model import ItemState
from torca.repo_address import Address, AddressError, parse
from torca.store import DB_NAME, Store

__all__ = [
    "OPERATOR_ONLY",
    "Entry",
    "RepoError",
    "add",
    "apply",
    "current",
    "ensure_imported",
    "file_warnings",
    "hosts_served",
    "overlay",
    "profile",
    "profile_of",
    "register_in",
    "remove",
    "rows",
    "set_values",
]

How = Literal["file", "ticket", "cli"]
#: Settings that run a command or name a path on a machine: only the operator sets them
#: (``torca repo set``, the import), never a ticket, a story file or a web request.
OPERATOR_ONLY: frozenset[str] = frozenset(
    {"verify", "after_job", "mirror_path", "cleanup", "repo_settings"}
)
#: Where a publisher plug-in's settings may name its server.
_URLS = ("api_url", "base_url", "url")
_COLUMNS = ("repo", "publisher", "route", "base_branch")
_OPEN = (
    ItemState.HELD,
    ItemState.READY,
    ItemState.CLAIMED,
    ItemState.RUNNING,
    ItemState.IN_REVIEW,
    ItemState.BLOCKED,
    ItemState.RETRY,
)


class RepoError(ValueError):
    """A change torca refuses. The message is shown to the user and never holds a credential."""


@dataclass(frozen=True, slots=True)
class Entry:
    """One row of ``repos``."""

    name: str
    address: str
    address_key: str
    route: str | None
    base_branch: str | None
    publisher: str
    settings: dict[str, JsonValue]
    how: str
    created_by: str
    created_at: str
    default_branch: str | None
    access_checked_at: str | None


def _stamp(at: datetime) -> str:
    return at.astimezone(UTC).isoformat()


def _entry(row: sqlite3.Row) -> Entry:
    return Entry(
        name=row["name"],
        address=row["address"],
        address_key=row["address_key"],
        route=row["route"],
        base_branch=row["base_branch"],
        publisher=row["publisher"],
        settings=json.loads(row["settings_json"]),
        how=row["how"],
        created_by=row["created_by"],
        created_at=row["created_at"],
        default_branch=row["default_branch"],
        access_checked_at=row["access_checked_at"],
    )


def rows(db: sqlite3.Connection) -> list[Entry]:
    """Every repository of the store, by name."""
    return [_entry(r) for r in db.execute("SELECT * FROM repos ORDER BY name")]


def _row(db: sqlite3.Connection, name: str) -> Entry | None:
    found = db.execute("SELECT * FROM repos WHERE name = ?", (name,)).fetchone()
    return None if found is None else _entry(found)


def imported(db: sqlite3.Connection) -> bool:
    return db.execute("SELECT 1 FROM repo_import").fetchone() is not None


def profile_of(entry: Entry) -> ProjectConfig:
    """The profile of a row: the settings it holds, over what ``[defaults]`` gives for the rest
    (a job key left unset is read from ``[defaults]`` where the job is resolved)."""
    data: dict[str, JsonValue] = {
        **entry.settings,
        "repo": entry.address,
        "publisher": entry.publisher,
    }
    if entry.route:
        data["route"] = entry.route
    base = entry.base_branch or entry.default_branch
    if base:
        data["base_branch"] = base
    return ProjectConfig.model_validate(data)


def profile(db: sqlite3.Connection, name: str) -> ProjectConfig | None:
    """The one function that returns the profile of a repository from the store."""
    entry = _row(db, name)
    return None if entry is None else profile_of(entry)


def current(store: Store, config: TorcaConfig, name: str) -> ProjectConfig | None:
    """The profile of ``name`` as the store holds it now, for a process that keeps its ``config``
    (the gateway): a repository registered or changed after it started counts at once. Before the
    import it is the profile of ``config``."""
    with store.read() as db:
        return profile(db, name) if imported(db) else config.projects.get(name)


def apply(config: TorcaConfig, db: sqlite3.Connection) -> None:
    """Make ``config.projects`` what the store holds, once the file was imported."""
    if not imported(db):
        return
    config.projects = {e.name: profile_of(e) for e in rows(db)}


def overlay(config: TorcaConfig) -> None:
    """:func:`apply` with a read-only look at the store of ``config``; no store, an older one or
    one that cannot be read leaves the file's profiles in place."""
    path = paths.data_dir(config.bridge.data_dir) / DB_NAME
    if not path.is_file():
        return
    try:
        db = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None)
    except sqlite3.Error:
        return
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout = 5000")
        apply(config, db)
    except sqlite3.Error:
        return
    finally:
        db.close()


# ----------------------------------------------------------------------------------- changes


def _event(
    db: sqlite3.Connection, name: str, actor: str, what: str, old: object, new: object, at: datetime
) -> None:
    db.execute(
        "INSERT INTO repo_events (name, ts, actor, what, old_json, new_json) VALUES (?,?,?,?,?,?)",
        (
            name,
            _stamp(at),
            actor,
            what,
            json.dumps(old, sort_keys=True),
            json.dumps(new, sort_keys=True),
        ),
    )


def _split(profile_: ProjectConfig) -> tuple[dict[str, JsonValue], dict[str, JsonValue]]:
    """``(columns, settings)`` of a profile: what it set, apart from the four columns."""
    dumped = profile_.model_dump(mode="json", exclude_unset=True)
    columns = {key: dumped.pop(key) for key in _COLUMNS if key in dumped}
    return columns, dumped


def _insert(
    db: sqlite3.Connection,
    name: str,
    address: Address | str,
    key: str,
    columns: Mapping[str, JsonValue],
    settings: Mapping[str, JsonValue],
    how: How,
    actor: str,
    at: datetime,
) -> Entry:
    url = address.url if isinstance(address, Address) else address
    db.execute(
        "INSERT INTO repos (name, address, address_key, route, base_branch, publisher,"
        " settings_json, how, created_by, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            name,
            url,
            key,
            columns.get("route"),
            columns.get("base_branch"),
            columns["publisher"],
            json.dumps(dict(settings), sort_keys=True),
            how,
            actor,
            _stamp(at),
        ),
    )
    entry = _row(db, name)
    assert entry is not None  # noqa: S101 - just inserted
    _event(db, name, actor, "created", None, {"address": url, "how": how, **columns}, at)
    return entry


def _key_of(address: str) -> str:
    try:
        return parse(address).key
    except AddressError:
        return address.strip().lower()


def ensure_imported(store: Store, config: TorcaConfig, actor: str = "bridge") -> bool:
    """Copy the profiles of the file to the store, once; then lay the store over ``config``.
    Returns True when this call imported. A second call, and a call after the file changed,
    writes nothing. Run by everything that opens the store for the Bridge."""
    with store.read() as db:
        done = imported(db)
    created = False
    if not done and not store.read_only:
        file_profiles = file_projects(config)
        with store.transaction() as db:
            if not imported(db):
                at = store.clock()
                used = db.execute(
                    "SELECT EXISTS (SELECT 1 FROM tickets)"
                    " OR EXISTS (SELECT 1 FROM events WHERE type LIKE 'job.%')"
                ).fetchone()[0]
                for name, prof in sorted(file_profiles.items()):
                    columns, settings = _split(prof)
                    if used:  # an older version worked here, where unset meant main: keep it
                        columns.setdefault("base_branch", "main")
                    _insert(
                        db,
                        name,
                        prof.repo,
                        _key_of(prof.repo),
                        columns,
                        settings,
                        "file",
                        actor,
                        at,
                    )
                db.execute("INSERT INTO repo_import (id, done_at) VALUES (1, ?)", (_stamp(at),))
                created = True
    with store.read() as db:
        apply(config, db)
    return created


def file_projects(config: TorcaConfig) -> dict[str, ProjectConfig]:
    """The profiles the files gave (before the store was laid over them)."""
    return dict(config.file_projects)


def file_warnings(config: TorcaConfig) -> list[str]:
    """What is left of the file once it was imported: one message that its entries can be
    deleted, with each setting whose value differs from the store. Empty when it has none."""
    file = file_projects(config)
    if not file:
        return []
    lines = []
    for name, prof in sorted(file.items()):
        mine = prof.model_dump(mode="json", exclude_unset=True)
        theirs = config.projects.get(name)
        if theirs is None:
            lines.append(
                f"{name}: not in the store, so it is not used; `torca repo add` adds a repository"
            )
            continue
        stored = theirs.model_dump(mode="json", exclude_unset=True)
        differ = sorted(k for k in {*mine, *stored} if mine.get(k) != stored.get(k))
        if differ:
            lines.append(f"{name}: the store has another value of {', '.join(differ)}")
    head = (
        "repositories are in the store now: the [repos.*] / [projects.*] entries of the "
        "configuration file are not read any more and can be deleted"
    )
    return [head, *lines]


# ------------------------------------------------------------------------- hosts and publishers


def _host(url: str | None) -> str | None:
    if not url:
        return None
    host = (urlsplit(url if "://" in url else f"https://{url}").hostname or "").lower()
    return host.removeprefix("api.") or None


def hosts_served(config: TorcaConfig, entries: Iterable[Entry] = ()) -> dict[str, set[str]]:
    """``{publisher: hosts}``: the hosts each configured publisher serves, from its type and
    ``api_url`` and from the repositories it already has."""
    served: dict[str, set[str]] = {}
    for name, pub in config.publishers.items():
        hosts: set[str] = set()
        if pub.type == "github" and pub.api_url is None:
            hosts.add("github.com")
        elif host := _host(pub.api_url):
            hosts.add(host)
        plugin = pub.plugin_config
        for attribute in _URLS:
            if host := _host(getattr(plugin, attribute, None)):
                hosts.add(host)
        served[name] = hosts
    for entry in entries:
        if (
            entry.publisher in served
            and entry.address_key
            and not entry.address_key.startswith("/")
        ):
            served[entry.publisher].add(entry.address_key.split("/", 1)[0])
    return served


def _choose_publisher(
    config: TorcaConfig,
    address: Address,
    entries: list[Entry],
    wanted: str | None,
    option: str = "--publisher <name>",
) -> tuple[str, str]:
    """``(publisher, host)`` for a new address, or :class:`RepoError` that names the option."""
    served = hosts_served(config, entries)
    if wanted is not None:
        if wanted not in served:
            raise RepoError(f'there is no publisher "{wanted}" in the configuration')
        candidates = [wanted]
    else:
        candidates = [
            name
            for name, hosts in sorted(served.items())
            if not address.host or address.host in hosts
        ]
    if not address.host:  # owner/name: only one publisher may be able to serve it
        candidates = [wanted] if wanted else sorted(served)
    default = config.defaults.publisher
    if len(candidates) > 1 and default in candidates:
        candidates = [default]
    if not candidates:
        if address.host:
            raise RepoError(
                f"no configured publisher serves the host {address.host}: only a host of a "
                "[publishers.*] table is taken (add the repository with `torca repo add` after "
                "you configured a publisher for it)"
            )
        raise RepoError("no publisher is configured; configure one, then give the repository")
    if len(candidates) > 1:
        raise RepoError(
            f"more than one publisher can serve this repository ({', '.join(candidates)}): "
            f"give {option} (or set [defaults] publisher)"
        )
    publisher = candidates[0]
    host = address.host or next(iter(sorted(served[publisher])), "")
    if not host:
        raise RepoError(
            f"give the full address (https://host/owner/name): the host of {publisher} is not known"
        )
    if host not in served[publisher]:
        raise RepoError(f'the publisher "{publisher}" does not serve the host {host}')
    return publisher, host


def _web_base(config: TorcaConfig, publisher: str, host: str) -> str:
    """``scheme://host[:port]`` of the publisher's server for ``host``: a server of your own may
    listen on another port, or on plain http."""
    settings = config.publishers[publisher]
    plugin = settings.plugin_config
    for url in (settings.api_url, *(getattr(plugin, a, None) for a in _URLS)):
        if isinstance(url, str) and "://" in url and _host(url) == host:
            parts = urlsplit(url)
            return f"{parts.scheme}://{parts.netloc.rpartition('@')[2].removeprefix('api.')}"
    return f"https://{host}"


def _full(config: TorcaConfig, address: Address, publisher: str, host: str) -> Address:
    """``address`` with everything the publisher adds: the host of a bare ``owner/name``, and
    plain http when the publisher's own server is http."""
    base = _web_base(config, publisher, host)
    if not address.host:
        key = f"{host}{address.key}"
        url = f"{base}/{address.owner}/{address.name}"
        return Address(url, key, host, address.owner, address.name)
    if base.startswith("http://") and address.url.startswith("https://"):
        return replace(address, url="http://" + address.url.removeprefix("https://"))
    return address


def _name_for(db: sqlite3.Connection, address: Address, planned: Collection[str] = ()) -> str:
    taken = {r["name"] for r in db.execute("SELECT name FROM repos")}.union(planned)
    base = re.sub(r"[^A-Za-z0-9_.-]", "-", address.name) or "repo"
    for name in (base, f"{re.sub(r'[^A-Za-z0-9_.-]', '-', address.owner)}-{base}"):
        if name not in taken:
            return name
    number = 2
    while f"{base}-{number}" in taken:
        number += 1
    return f"{base}-{number}"


def find_by_address(db: sqlite3.Connection, address: Address) -> list[Entry]:
    """The repositories whose address is ``address`` (a bare ``owner/name`` matches any host)."""
    if address.host:
        found = db.execute(
            "SELECT * FROM repos WHERE address_key = ? ORDER BY name", (address.key,)
        )
    else:
        found = db.execute(
            "SELECT * FROM repos WHERE address_key LIKE ? ESCAPE '\\' ORDER BY name",
            (
                "%/"
                + address.key.lstrip("/")
                .replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_"),
            ),
        )
    return [_entry(r) for r in found]


def _plan(
    db: sqlite3.Connection,
    config: TorcaConfig,
    text: str,
    publisher: str | None,
    planned: Collection[str] = (),
    option: str = "--publisher <name>",
) -> tuple[str, Entry | None, Address, str]:
    """``(name, existing, address, publisher)`` for ``text``: the record it is, or the one it
    would be (not one of the ``planned`` names). Raises :class:`RepoError`."""
    try:
        address = parse(text)
    except AddressError as error:
        raise RepoError(str(error)) from None
    found = find_by_address(db, address)
    hosts = {e.address_key.split("/", 1)[0] for e in found}
    if len(hosts) > 1:
        raise RepoError(
            "the address fits repositories on more than one host: give the full address"
        )
    if found:
        return found[0].name, found[0], address, found[0].publisher
    chosen, host = _choose_publisher(config, address, rows(db), publisher, option)
    full = _full(config, address, chosen, host)
    return _name_for(db, full, planned), None, full, chosen


def planned(
    db: sqlite3.Connection,
    config: TorcaConfig,
    text: str,
    *,
    taken: Collection[str] = (),
    publisher: str | None = None,
    option: str = "--publisher <name>",
) -> tuple[str, str, ProjectConfig, bool]:
    """``(name, key, profile, known)`` of what ``text`` is, or would be with a name that is not
    in ``taken`` and the ``publisher`` (``option`` names it in an error); writes nothing.
    ``key`` is the same for every spelling of one address."""
    name, existing, address, chosen = _plan(db, config, text, publisher, taken, option)
    if existing is not None:
        return name, existing.address_key, profile_of(existing), True
    new = ProjectConfig.model_validate({"repo": address.url, "publisher": chosen})
    return name, address.key, new, False


def register_in(
    db: sqlite3.Connection,
    config: TorcaConfig,
    text: str,
    *,
    actor: str,
    at: datetime,
    publisher: str | None = None,
) -> tuple[str, bool]:
    """The repository of ``text`` (an address), made in ``db`` when there is none. Returns
    ``(name, created)``. Only the settings a ticket may choose are set: never a command or a path.
    Raises :class:`RepoError`."""
    name, existing, address, chosen = _plan(db, config, text, publisher)
    if existing is not None:
        return name, False
    _insert(db, name, address, address.key, {"publisher": chosen}, {}, "ticket", actor, at)
    return name, True


def add(
    store: Store,
    config: TorcaConfig,
    address: str,
    *,
    name: str | None,
    actor: str,
    values: Mapping[str, JsonValue] | None = None,
) -> tuple[Entry, bool]:
    """``torca repo add``: make a repository (the operator may set any setting). An existing
    address returns its record with ``created`` False. Raises :class:`RepoError`."""
    try:
        parsed = parse(address)
    except AddressError as error:
        raise RepoError(str(error)) from None
    given = dict(values or {})
    given.pop("repo", None)  # the address is the argument
    with store.transaction() as db:
        found = find_by_address(db, parsed) if parsed.host else []
        if found:
            return found[0], False
        wanted = given.pop("publisher", None)
        publisher = wanted if isinstance(wanted, str) else None
        chosen, host = _choose_publisher(config, parsed, rows(db), publisher)
        full = _full(config, parsed, chosen, host)
        if not parsed.host and (found := find_by_address(db, full)):
            return found[0], False
        chosen_name = name or _name_for(db, full)
        if _row(db, chosen_name) is not None:
            raise RepoError(f'a repository named "{chosen_name}" exists already')
        columns: dict[str, JsonValue] = {"publisher": chosen}
        for key in ("route", "base_branch"):
            if (value := given.pop(key, None)) is not None:
                columns[key] = value
        _check(config, {**columns, **given}, full.url)
        entry = _insert(
            db, chosen_name, full, full.key, columns, given, "cli", actor, store.clock()
        )
        return entry, True


def _check(config: TorcaConfig, values: Mapping[str, JsonValue], address: str) -> ProjectConfig:
    try:
        prof = ProjectConfig.model_validate({**values, "repo": address})
    except ValidationError as error:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}"
            for e in error.errors(include_url=False, include_input=False)
        )
        raise RepoError(f"invalid setting: {problems}") from None
    if prof.publisher not in config.publishers and prof.publisher != "fake":
        raise RepoError(f'there is no publisher "{prof.publisher}" in the configuration')
    if prof.route is not None and prof.route not in config.routes:
        raise RepoError(f'there is no route "{prof.route}" in the configuration')
    return prof


def set_values(
    store: Store,
    config: TorcaConfig,
    name: str,
    changes: Mapping[str, JsonValue],
    *,
    unset: Iterable[str] = (),
    actor: str,
    operator: bool = True,
) -> dict[str, dict[str, JsonValue]]:
    """``torca repo set``: change settings of ``name``. Returns ``{key: {old, new}}`` of what
    changed (empty when nothing did, and then nothing is written). ``operator`` False (a web
    request) refuses the settings in :data:`OPERATOR_ONLY`. Raises :class:`RepoError`."""
    unset = list(unset)
    if needed := sorted({"repo", "publisher"}.intersection(unset)):
        raise RepoError(f"{' and '.join(needed)} cannot be unset: give another value instead")
    if not operator:
        named = sorted(OPERATOR_ONLY.intersection([*changes, *unset]))
        if named:
            raise RepoError(
                f"{', '.join(named)} can be set only with `torca repo set` on the Bridge machine"
            )
    with store.transaction() as db:
        entry = _row(db, name)
        if entry is None:
            raise RepoError(f'no repository "{name}"')
        current = {
            "publisher": entry.publisher,
            "route": entry.route,
            "base_branch": entry.base_branch,
            "repo": entry.address,
            **entry.settings,
        }
        new = {k: v for k, v in current.items() if k not in unset}
        new.update(changes)
        address = str(new["repo"])
        if address != entry.address:
            try:
                parsed = parse(address)
            except AddressError as error:
                raise RepoError(str(error)) from None
            new["repo"] = parsed.url
        for key in ("route", "base_branch"):
            if new.get(key) is None:
                new.pop(key, None)
        _check(config, {k: v for k, v in new.items() if k != "repo"}, str(new["repo"]))
        diff = {
            k: {"old": current.get(k), "new": new.get(k)}
            for k in sorted({*current, *new})
            if current.get(k) != new.get(k)
        }
        if not diff:
            return {}
        settings = {k: v for k, v in new.items() if k not in _COLUMNS}
        parsed_key = _key_of(str(new["repo"]))
        db.execute(
            "UPDATE repos SET address=?, address_key=?, route=?, base_branch=?, publisher=?,"
            " settings_json=?, updated_by=?, updated_at=?, access_checked_at=CASE WHEN"
            " address != ? OR publisher != ? THEN NULL ELSE access_checked_at END WHERE name=?",
            (
                new["repo"],
                parsed_key,
                new.get("route"),
                new.get("base_branch"),
                new["publisher"],
                json.dumps(settings, sort_keys=True),
                actor,
                _stamp(store.clock()),
                new["repo"],
                new["publisher"],
                name,
            ),
        )
        for key, value in diff.items():
            _event(db, name, actor, f"set {key}", value["old"], value["new"], store.clock())
        return diff


def remove(store: Store, name: str, *, actor: str) -> None:
    """``torca repo remove``; refused while the repository has an open ticket."""
    with store.transaction() as db:
        entry = _row(db, name)
        if entry is None:
            raise RepoError(f'no repository "{name}"')
        marks = ",".join("?" for _ in _OPEN)
        open_count = db.execute(
            f"SELECT COUNT(*) FROM tickets WHERE project = ? AND state IN ({marks})",  # noqa: S608
            (name, *[s.value for s in _OPEN]),
        ).fetchone()[0]
        if open_count:
            raise RepoError(
                f'"{name}" has {open_count} open ticket(s): finish, cancel or fold them first'
            )
        db.execute("DELETE FROM repos WHERE name = ?", (name,))
        _event(db, name, actor, "removed", {"address": entry.address}, None, store.clock())


def mark_reached(store: Store, name: str, *, default_branch: str | None = None) -> None:
    """The publisher reached the repository (and the remote's default branch, if read)."""
    with store.transaction() as db:
        db.execute(
            "UPDATE repos SET access_checked_at = ?, default_branch = COALESCE(?, default_branch)"
            " WHERE name = ?",
            (_stamp(store.clock()), default_branch, name),
        )
