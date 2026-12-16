"""Build the ``instructions_only`` appended system prompt from a repository's CLAUDE.md files.

This is the spike's version of what ``claude_agent`` would do for ``repo_settings =
"instructions_only"`` with ``setting_sources = []``: read every ``CLAUDE.md`` in the checkout (root
first, then nested ones, skipping ``.git``), expand ``@path`` imports relative to the importing
file (at most 5 levels, never outside the repository), and label each nested file with the folder
it applies to.

    python spike/sdk/instructions.py REPO > appended.txt
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

IMPORT = re.compile(r"(?m)^@(\S+)\s*$")


def expand(path: Path, root: Path, depth: int = 0) -> str:
    text = path.read_text(errors="replace")
    if depth >= 5:
        return text

    def sub(m: re.Match[str]) -> str:
        target = (path.parent / m.group(1)).resolve()
        if not target.is_relative_to(root) or not target.is_file():
            return m.group(0)
        return expand(target, root, depth + 1)

    return IMPORT.sub(sub, text)


def build(repo: Path) -> str:
    root = repo.resolve()
    files = sorted(
        (p for p in root.rglob("CLAUDE.md") if ".git" not in p.relative_to(root).parts),
        key=lambda p: (len(p.relative_to(root).parts), str(p)),
    )
    parts = ["# Repository instructions (from CLAUDE.md files)\n"]
    for f in files:
        rel = f.parent.relative_to(root)
        where = "the whole repository" if str(rel) == "." else f"files under `{rel}/`"
        parts.append(f"## Applies to {where}\n\n{expand(f, root).strip()}\n")
    return "\n".join(parts)


if __name__ == "__main__":
    sys.stdout.write(build(Path(sys.argv[1])))
