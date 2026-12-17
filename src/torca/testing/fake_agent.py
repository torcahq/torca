"""The child process of the fake runner: ``python -m torca.testing.fake_agent <script> [k=v ...]``.

Used for the scripts that need a real process (``hang``, ``crash``, ``emit_secret``), so that
timeout, kill and redaction go through the real :class:`~torca.host.process.ProcessHost`. It works
in the current directory (the workspace) and reads the job key from ``TORCA_FAKE_JOB_KEY`` and the
token to print from ``TORCA_FAKE_TOKEN``.

:func:`commit_file` is shared with the in-process ``success`` script.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

from torca.testing.faults import hit

__all__ = ["DEFAULT_TOKEN", "commit_file", "main"]

DEFAULT_TOKEN = "ghp_" + "FAKE" + "0" * 32
"""What ``emit_secret`` prints when no token is given; has the shape of a GitHub token."""

_IDENT = ("-c", "user.name=torca-fake", "-c", "user.email=torca-fake")
"""Used only where the repository has no identity of its own (torca sets one in a job's clone)."""


def _run(git: str, workspace: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.run(  # noqa: S603 - absolute git path, fixed arguments
        [git, "-c", "commit.gpgsign=false", *args],
        cwd=workspace,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _git(workspace: Path, *args: str) -> str:
    git = shutil.which("git")
    if git is None:
        raise RuntimeError("git is not installed")
    configured = _run(git, workspace, "config", "--get", "user.email").stdout.strip()
    done = _run(git, workspace, *(() if configured else _IDENT), *args)
    if done.returncode != 0:
        raise RuntimeError(f"git {args[0]} failed: {done.stderr.strip() or done.stdout.strip()}")
    return done.stdout.strip()


def commit_file(workspace: Path, job_key: str, *, author: str | None = None) -> str:
    """Write a file named after ``job_key`` into ``workspace``, commit it, return its path.

    The commit uses the repository's identity; ``author`` (``Name <email>``) overrides the author
    only, as an agent that copies an identity from the history would."""
    name = "fake-" + re.sub(r"[^A-Za-z0-9._-]+", "-", job_key).strip("-") + ".txt"
    (workspace / name).write_text(f"written by the torca fake runner for {job_key}\n")
    _git(workspace, "add", "--", name)
    extra = (f"--author={author}",) if author else ()
    _git(workspace, "commit", "-q", *extra, "-m", f"fake: work for {job_key}")
    return name


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("usage: fake_agent <hang|crash|emit_secret> [key=value ...]", file=sys.stderr)
        return 2
    script, params = args[0], dict(a.split("=", 1) for a in args[1:] if "=" in a)
    job_key = os.environ.get("TORCA_FAKE_JOB_KEY", "job")
    hit("fake_agent.start")
    if script == "hang":
        print("fake agent: working", flush=True)
        time.sleep(float(params.get("seconds", "3600")))
        return 0
    if script == "crash":
        print("fake agent: about to crash", file=sys.stderr, flush=True)
        return int(params.get("exit", "137"))
    if script == "emit_secret":
        token = os.environ.get("TORCA_FAKE_TOKEN", DEFAULT_TOKEN)
        print(f"fake agent: token is {token}", flush=True)
        print(f"fake agent: and on stderr {token}", file=sys.stderr, flush=True)
        commit_file(Path.cwd(), job_key)
        return 0
    print(f"fake agent: unknown script {script!r}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
