"""The repository of the folder ``torca`` is run in (LEAN-REPOS-DB): the ``origin`` remote of its
git checkout, without credentials. Read on the caller's machine, so the remote CLI sends it on."""

from __future__ import annotations

import subprocess
from pathlib import Path

from torca.repo_address import strip_credentials

__all__ = ["NO_ORIGIN", "origin_address"]

NO_ORIGIN = (
    "no repository given and this folder has no git remote `origin` to take it from: "
    "give --repo (a known name, or an address such as https://example.org/owner/name)"
)


def origin_address(folder: Path | None = None) -> str | None:
    """The address of ``origin`` of the checkout at ``folder`` (default: here), a user name and
    password removed; ``None`` outside a checkout or without an ``origin``."""
    try:
        done = subprocess.run(  # noqa: S603 - fixed arguments
            ["git", "-C", str(folder or Path.cwd()), "remote", "get-url", "origin"],  # noqa: S607
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
            env={"GIT_TERMINAL_PROMPT": "0", "PATH": __import__("os").environ.get("PATH", "")},
        )
    except (OSError, subprocess.SubprocessError):
        return None
    address = done.stdout.strip() if done.returncode == 0 else ""
    return strip_credentials(address) or None
