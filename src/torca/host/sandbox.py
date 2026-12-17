"""Wrapper command lines that sandbox a job: ``bwrap`` and ``systemd-run`` (SPEC §10.3).

These are pure functions: they build the argv that goes in front of a job's own argv and nothing
else. Applying them to jobs, the host configuration and ``min_sandbox`` come later (M2-E6-S1b).

- ``bwrap``: the whole file system read-only, a private ``/dev``, ``/proc`` and ``/tmp``, and only
  the workspace, the job's tmp and the writable :class:`Bind` entries writable. The network is
  shared (agents need their API); the PID namespace is not.
- ``systemd``: a transient user scope with ``MemoryMax``, ``CPUQuota`` and ``TasksMax``.
- ``bwrap+systemd``: ``systemd-run … -- bwrap … -- argv``, so the limits cover bwrap too.

See ``docs/sandbox.md``.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, get_args

__all__ = [
    "Bind",
    "SandboxError",
    "SandboxMode",
    "SandboxPlan",
    "bwrap_argv",
    "bwrap_works",
    "systemd_argv",
    "systemd_user_works",
    "wrap",
]

SandboxMode = Literal["none", "bwrap", "systemd", "bwrap+systemd"]

PROBE_TIMEOUT_S = 10.0

# A fresh, private tmpfs inside the sandbox; never the host's /tmp.
_SANDBOX_TMP = "/tmp"  # noqa: S108
_BASE = ["--ro-bind", "/", "/", "--dev", "/dev", "--proc", "/proc", "--tmpfs", _SANDBOX_TMP]
# No --unshare-net: the network stays shared.
_ISOLATION = ["--unshare-pid", "--die-with-parent", "--new-session"]

_MEMORY = re.compile(r"^(?:\d+[KMGT]?|\d+(?:\.\d+)?%|infinity)$")
_CPU_QUOTA = re.compile(r"^\d+(?:\.\d+)?%$")
_UNIT_NAME = re.compile(r"^[A-Za-z0-9:_.@-]+$")


class SandboxError(ValueError):
    """A sandbox plan or mode that cannot be applied safely."""


@dataclass(frozen=True)
class Bind:
    """A host path made visible inside the sandbox at the same path."""

    path: Path
    writable: bool = False


def _absolute_existing(path: Path, what: str) -> None:
    if not path.is_absolute():
        raise SandboxError(f"{what} must be an absolute path: {path}")
    if not path.exists():
        raise SandboxError(f"{what} does not exist: {path}")


def _is_within(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def _is_inside_mount(path: Path, root: Path) -> bool:
    """:func:`_is_within` for the paths as written and with symlinks and ``..`` resolved."""
    return _is_within(path, root) or _is_within(path.resolve(), root.resolve())


def _refuse_broad_writable(path: Path, what: str) -> None:
    """A writable ``/``, ``$HOME`` or parent of ``$HOME`` would undo the sandbox."""
    resolved, home = path.resolve(), Path.home().resolve()
    if resolved == Path("/") or _is_within(home, resolved):
        raise SandboxError(f"{what} {path} is writable and holds / or the home directory")


@dataclass(frozen=True)
class SandboxPlan:
    """What one job's sandbox looks like. Checked on construction; see :class:`SandboxError`.

    ``workspace`` and ``job_tmp`` are always writable. ``binds`` are extra paths (the job's
    ``home/``, a runner's login directory, …). No writable path, these two included, may be ``/``,
    ``$HOME`` or a parent of ``$HOME``. ``None`` limits are left out of the systemd argv.
    """

    workspace: Path
    job_tmp: Path
    binds: list[Bind] = field(default_factory=list)
    memory_max: str | None = None
    cpu_quota: str | None = None
    tasks_max: int | None = None

    def __post_init__(self) -> None:
        _absolute_existing(self.workspace, "workspace")
        _absolute_existing(self.job_tmp, "job tmp")
        _refuse_broad_writable(self.workspace, "workspace")
        _refuse_broad_writable(self.job_tmp, "job tmp")
        for bind in self.binds:
            _absolute_existing(bind.path, "bind")
            if bind.writable:
                _refuse_broad_writable(bind.path, "bind")
            # A bind at or under the workspace would shadow (part of) it with another mount.
            for root, what in ((self.workspace, "workspace"), (self.job_tmp, "job tmp")):
                if _is_inside_mount(bind.path, root):
                    raise SandboxError(f"bind {bind.path} is inside the {what} {root}")
        if self.memory_max is not None and not _MEMORY.match(self.memory_max):
            raise SandboxError(f"memory_max is not a systemd size: {self.memory_max!r}")
        if self.cpu_quota is not None and not _CPU_QUOTA.match(self.cpu_quota):
            raise SandboxError(f"cpu_quota is not a percentage such as '200%': {self.cpu_quota!r}")
        if self.tasks_max is not None and (
            isinstance(self.tasks_max, bool)
            or not isinstance(self.tasks_max, int)
            or self.tasks_max < 1
        ):
            raise SandboxError(f"tasks_max must be a positive integer: {self.tasks_max!r}")


def bwrap_argv(plan: SandboxPlan) -> list[str]:
    """The ``bwrap … --`` prefix for ``plan``.

    Mounts apply in order, later ones on top: the extra binds come before the workspace and the job
    tmp, so a bind of a parent directory (``$HOME``, say) can never hide the workspace.
    """
    argv = ["bwrap", *_BASE]
    for bind in plan.binds:
        path = str(bind.path)
        argv += ["--bind" if bind.writable else "--ro-bind", path, path]
    for path in (str(plan.workspace), str(plan.job_tmp)):
        argv += ["--bind", path, path]
    argv += [*_ISOLATION, "--"]
    return argv


def systemd_argv(plan: SandboxPlan, unit_name: str) -> list[str]:
    """The ``systemd-run --user --scope … --`` prefix for ``plan``; ``None`` limits are left out."""
    if not _UNIT_NAME.match(unit_name):
        raise SandboxError(f"not a valid systemd unit name: {unit_name!r}")
    argv = ["systemd-run", "--user", "--scope", "--quiet", "--collect"]
    if plan.memory_max is not None:
        argv += ["-p", f"MemoryMax={plan.memory_max}"]
    if plan.cpu_quota is not None:
        argv += ["-p", f"CPUQuota={plan.cpu_quota}"]
    if plan.tasks_max is not None:
        argv += ["-p", f"TasksMax={plan.tasks_max}"]
    argv += [f"--unit={unit_name}", "--"]
    return argv


def wrap(
    mode: SandboxMode, plan: SandboxPlan, argv: Sequence[str], *, unit_name: str = "torca-job"
) -> list[str]:
    """``argv`` wrapped for ``mode``: systemd outside, bwrap inside when both."""
    if mode not in get_args(SandboxMode):
        raise SandboxError(f"unknown sandbox mode: {mode!r}")
    if not argv:
        raise SandboxError("nothing to run: argv is empty")
    out = list(argv)
    if mode in ("bwrap", "bwrap+systemd"):
        out = bwrap_argv(plan) + out
    if mode in ("systemd", "bwrap+systemd"):
        out = systemd_argv(plan, unit_name) + out
    return out


def _probe(argv: list[str]) -> tuple[bool, str]:
    if shutil.which(argv[0]) is None:
        return False, f"{argv[0]} is not installed"
    try:
        done = subprocess.run(  # noqa: S603 - fixed argv, no shell
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=PROBE_TIMEOUT_S,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"{argv[0]} did not finish within {PROBE_TIMEOUT_S:g}s"
    except OSError as exc:
        return False, f"{argv[0]} could not start: {exc}"
    if done.returncode != 0:
        lines = [line for line in (done.stderr or "").splitlines() if line.strip()]
        detail = lines[-1].strip() if lines else f"exit status {done.returncode}"
        return False, f"{argv[0]} failed: {detail}"
    return True, ""


def bwrap_works() -> tuple[bool, str]:
    """Whether ``bwrap`` can build the sandbox here, with a reason when not.

    Runs ``true`` once under the same namespace options :func:`bwrap_argv` uses, so a host where
    only the plain ``--ro-bind / /`` works (no ``/proc`` mount in a container, say) is caught too.
    Typical failure: unprivileged user namespaces are disabled.
    """
    return _probe(["bwrap", *_BASE, *_ISOLATION, "--", "true"])


def systemd_user_works() -> tuple[bool, str]:
    """Whether ``systemd-run --user --scope`` works here, with a reason when not.

    Typical failures: no user session bus (``XDG_RUNTIME_DIR`` unset, no lingering), or systemd
    not running as init (WSL without ``systemd=true``).
    """
    return _probe(["systemd-run", "--user", "--scope", "--quiet", "--collect", "--", "true"])
