"""The ``repo_settings = "instructions_only"`` text: all ``CLAUDE.md`` files of a checkout.

With ``setting_sources=[]`` the agent loads nothing from the repository, so torca appends the
repository's instructions to the system prompt itself (M0 spike, check 8, option E): every
``CLAUDE.md`` outside ``.git``, root first, each under a heading that says which folder it applies
to, with ``@path`` import lines replaced by the imported file (relative to the importing file, at
most :data:`MAX_IMPORT_DEPTH` levels, never outside the repository). Loading the ``project`` setting
source instead would also run the repository's ``apiKeyHelper`` and hooks.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

__all__ = ["MAX_FILE_BYTES", "MAX_IMPORT_DEPTH", "build_instructions"]

MAX_IMPORT_DEPTH = 5
MAX_FILE_BYTES = 256 * 1024
"""Larger instruction files are cut at this size."""

_IMPORT = re.compile(r"(?m)^@(\S+)\s*$")
_SKIP_DIRS = frozenset({".git", "node_modules"})


def _read(path: Path) -> str:
    with path.open("rb") as f:
        data = f.read(MAX_FILE_BYTES)
    return data.decode("utf-8", errors="replace")


def _expand(path: Path, root: Path, depth: int = 0) -> str:
    text = _read(path)
    if depth >= MAX_IMPORT_DEPTH:
        return text

    def sub(m: re.Match[str]) -> str:
        target = (path.parent / m.group(1)).resolve()
        if not target.is_relative_to(root) or not target.is_file():
            return m.group(0)
        return _expand(target, root, depth + 1)

    return _IMPORT.sub(sub, text)


def _find(root: Path) -> list[Path]:
    found: list[Path] = []
    for folder, dirs, files in os.walk(root):
        # Sorted and pruned in place, so that the walk is deterministic and skips `.git`.
        dirs[:] = sorted(d for d in dirs if d not in _SKIP_DIRS)
        if "CLAUDE.md" in files:
            path = Path(folder) / "CLAUDE.md"
            if path.is_file() and path.resolve().is_relative_to(root):
                found.append(path)
    return sorted(found, key=lambda p: (len(p.relative_to(root).parts), p.as_posix()))


def build_instructions(repo: Path) -> str:
    """The text to append to the system prompt; ``""`` when the repository has no ``CLAUDE.md``."""
    root = repo.resolve()
    files = _find(root)
    if not files:
        return ""
    parts = ["# Repository instructions (from CLAUDE.md files)\n"]
    for f in files:
        rel = f.parent.relative_to(root)
        where = "the whole repository" if rel == Path() else f"files under `{rel.as_posix()}/`"
        parts.append(f"## Applies to {where}\n\n{_expand(f, root).strip()}\n")
    return "\n".join(parts)
