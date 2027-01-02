"""Landing results without conflicts: which tickets change the same files (``docs/landing.md``).

Pure helpers, no I/O. An entry is a ``touches`` entry or a changed file, relative to the
repository root: a file (``src/app/x.py``), a folder (ends in ``/``) or a glob (has ``*``, ``?`` or
``[``; ``*`` and ``?`` stay inside one path segment, ``**`` crosses segments).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from functools import lru_cache

__all__ = [
    "BranchHolder",
    "InflightItem",
    "Rival",
    "branch_name",
    "first_branch_holder",
    "first_overlap",
    "glob_matches",
    "paths_overlap",
]

_WILDCARDS = "*?["


@dataclass(frozen=True, slots=True)
class InflightItem:
    """A ticket whose result is not merged yet (``claimed``, ``running``, ``in_review``, ``retry``).

    ``repo`` is the repository's ``owner/name`` (the job spec's ``repo.slug``); ``paths`` is the
    ticket's ``touches`` together with the files its latest run changed. ``base`` is the base
    branch of its job: two tickets hold each other only on the same base (``None``: not known,
    counts as the same).
    """

    ticket_id: str
    repo: str
    paths: tuple[str, ...]
    base: str | None = None


@lru_cache(maxsize=16384)
def _is_glob(entry: str) -> bool:
    return any(ch in entry for ch in _WILDCARDS)


def _literal_prefix(glob: str) -> str:
    """The part of ``glob`` before its first wildcard."""
    cut = min((i for i in (glob.find(ch) for ch in _WILDCARDS) if i >= 0), default=len(glob))
    return glob[:cut]


@lru_cache(maxsize=1024)
def _regex(glob: str) -> re.Pattern[str]:
    out, i = [], 0
    while i < len(glob):
        ch = glob[i]
        if glob.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
            continue
        if glob.startswith("**", i):
            out.append(".*")
            i += 2
            continue
        if ch == "*":
            out.append("[^/]*")
        elif ch == "?":
            out.append("[^/]")
        elif ch == "[" and (end := glob.find("]", i + 2)) > 0:
            body = glob[i + 1 : end]
            if body.startswith("!"):
                body = "^" + body[1:]
            out.append("[" + body.replace("\\", "\\\\") + "]")
            i = end + 1
            continue
        else:
            out.append(re.escape(ch))
        i += 1
    return re.compile("".join(out))


def _matches(glob: str, path: str) -> bool:
    """Whether ``glob`` matches ``path``, or ``path`` without its trailing ``/`` (a folder)."""
    rx = _regex(glob)
    return bool(rx.fullmatch(path) or (path.endswith("/") and rx.fullmatch(path.rstrip("/"))))


def glob_matches(glob: str, path: str) -> bool:
    """Whether the repository path ``path`` lies inside ``glob``: equal to it, under it when it
    is a folder (ends in ``/``), or matched by it (``*`` and ``?`` inside one segment, ``**``
    across segments)."""
    return _covered(_norm(path), _norm(glob))


def _norm(entry: str) -> str:
    return entry.removeprefix("./")


def _overlap(x: str, y: str) -> bool:
    if x == y:
        return True
    if (x.endswith("/") and y.startswith(x)) or (y.endswith("/") and x.startswith(y)):
        return True
    gx, gy = _is_glob(x), _is_glob(y)
    if not gx and not gy:
        return False
    if gx and gy:
        return _matches(x, _literal_prefix(y)) or _matches(y, _literal_prefix(x))
    if gx:
        return _matches(x, y)
    if gy:
        return _matches(y, x)
    return False


def _covered(entry: str, pattern: str) -> bool:
    """Whether ``entry`` lies inside ``pattern`` (equal, under its folder, or matched by it)."""
    if entry == pattern or (pattern.endswith("/") and entry.startswith(pattern)):
        return True
    return _is_glob(pattern) and _matches(pattern, entry)


def paths_overlap(a: Sequence[str], b: Sequence[str], shared: Sequence[str] = ()) -> list[str]:
    """The entries of ``a`` that overlap an entry of ``b``, sorted and without duplicates.

    Entries of either side that lie inside a ``shared`` entry (equal to it, under a shared folder,
    or matched by a shared glob) are dropped first: they never overlap. Two entries overlap when

    - they are equal;
    - one is a folder (ends in ``/``) and the other starts with it;
    - one is a glob and the other is not, and the glob matches the other (a folder is also tried
      without its trailing ``/``);
    - both are globs, and either matches the other's literal prefix (the part before its first
      wildcard), so ``src/**`` overlaps ``src/app/*.py`` but ``src/*.py`` does not overlap
      ``src/*.md``.
    """
    shared_n = tuple(_norm(s) for s in shared)
    return _hits(_kept(tuple(a), shared_n), _kept(tuple(b), shared_n))


@lru_cache(maxsize=16384)
def _kept(entries: tuple[str, ...], shared: tuple[str, ...]) -> tuple[str, ...]:
    """The normalised ``entries`` that lie in no ``shared`` entry (already normalised)."""
    normed = (_norm(e) for e in entries)
    return tuple(e for e in normed if e and not any(_covered(e, s) for s in shared))


def _hits(mine: tuple[str, ...], others: tuple[str, ...]) -> list[str]:
    return sorted({x for x in mine if any(_overlap(x, y) for y in others)})


@dataclass(frozen=True, slots=True)
class Rival:
    """Another ticket that a new one may have to wait for: ``repo`` is the repository's
    ``owner/name``, ``base`` its base branch (``None``: not known, counts as the same)."""

    ticket_id: str
    repo: str
    paths: tuple[str, ...]
    base: str | None = None


def first_overlap(
    touches: Sequence[str],
    shared: Sequence[str],
    repo: str,
    base: str,
    rivals: Iterable[Rival],
    own: str | None = None,
) -> tuple[str, str] | None:
    """The first rival (ticket id, path) that a ticket with ``touches`` on ``repo`` and ``base``
    overlaps, in the order of ``rivals``; ``None`` when there is none.

    This is the one rule of the intake pass (``torca.plan``) and of the check before adding a
    ticket. Two tickets hold each other only in the same repository and on the same base branch
    (a rival whose base is not known counts as the same); a ticket without ``touches`` holds
    nothing; ``own`` is skipped; ``shared`` entries never overlap (:func:`paths_overlap`).
    """
    shared_n = tuple(_norm(s) for s in shared)
    mine = _kept(tuple(touches), shared_n)
    if not mine:
        return None
    for rival in rivals:
        if rival.ticket_id == own or rival.repo != repo:
            continue
        if rival.base is not None and rival.base != base:
            continue
        hit = _hits(mine, _kept(tuple(rival.paths), shared_n))
        if hit:
            return rival.ticket_id, hit[0]
    return None


@dataclass(frozen=True, slots=True)
class BranchHolder:
    """A ticket that is working on ``branch`` of ``repo`` (``claimed``, ``running`` or ``retry``):
    it pushes onto it (its ``push_to``), or its own run's branch is it. ``repo`` is
    ``owner/name``."""

    ticket_id: str
    repo: str
    branch: str


def branch_name(name: str) -> str:
    """A branch name as git compares it: ``refs/heads/x`` and ``x`` are one branch."""
    name = name.strip()
    return name.removeprefix("refs/heads/")


def first_branch_holder(
    repo: str, branch: str, holders: Iterable[BranchHolder], own: str | None = None
) -> str | None:
    """The id of the first holder of ``branch`` in ``repo``, in the order of ``holders``;
    ``own`` is skipped. One rule for the intake pass and the check before adding a ticket."""
    want = branch_name(branch)
    for h in holders:
        if h.ticket_id != own and h.repo == repo and branch_name(h.branch) == want:
            return h.ticket_id
    return None
