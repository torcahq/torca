"""A job's workspace on a host: layout, git, push rules, after-job hook, clean-up stage 1.

Layout, the credential-free clone and deny-globs, the push rules, the clone and push errors the job
flow may retry, fencing, ``start_ref`` and ``push_to``, ``after_job`` and the local mirror.

Layout of one job directory::

    <scratch>/jobs/<job_key_slug>/
      meta.json       # JobSpec (no secrets), phase, pgid, base commit, timestamps, outcome
      git-askpass.sh  # GIT_ASKPASS helper; holds no secret, reads the token from its own env
      repo/           # fresh clone; the agent's cwd
      home/, tmp/     # per-job HOME and TMPDIR
      logs/           # git.log, after_job.log (agent and verify logs belong to their stories)
      out/            # diff.patch (result.json and summary.md belong to the job flow)

Every git command runs through :class:`~torca.host.process.ProcessHost` with an allow-list
environment (:func:`~torca.host.process.scrub_env`): ``HOME`` is the job's ``home/``, so no user or
system git configuration, credential helper or SSH agent is used. A token reaches git only as the
variable ``TORCA_GIT_TOKEN`` in the environment of that one git process, read by the askpass
helper; it is never written to disk, never put in a URL and never on a command line.

Uncommitted agent changes are not lost: :meth:`Workspace.commit_leftovers` commits them as one
commit ``torca: uncommitted agent changes`` before the result is checked and pushed.

Commit identity: the clone's local git config sets ``user.name``/``user.email`` to the job's
``spec.git`` identity, torca's own git commands get it as ``GIT_AUTHOR_*``/``GIT_COMMITTER_*``
(:func:`identity_env`, also given to the agent), and :meth:`Workspace.push` refuses a result with a
commit by any e-mail outside ``spec.git.allowed_emails`` (:class:`IdentityRefused`).
"""

from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import json
import logging
import os
import re
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    StrictInt,
    StrictStr,
    ValidationError,
    ValidatorFunctionWrapHandler,
    WrapValidator,
)

from torca.config.secrets import SecretValue
from torca.contracts.jobspec import (
    DEFAULT_GIT_EMAIL,
    DEFAULT_GIT_NAME,
    CleanupPolicy,
    ContextRepo,
    GitSpec,
    JobSpec,
)
from torca.host.process import ProcessHost, ProcessResult, scrub_env
from torca.model import JobPhase, Outcome
from torca.redact import get_redactor

__all__ = [
    "AFTER_JOB_TIMEOUT_S",
    "DEFAULT_DENY_GLOBS",
    "LEFTOVERS_MESSAGE",
    "LEGACY_PROTECTED_BRANCHES",
    "MIRROR_FETCH_TIMEOUT_S",
    "CredentialLeak",
    "DeniedFile",
    "Fenced",
    "GitError",
    "IdentityRefused",
    "JobMetaError",
    "JobMetaFile",
    "PushRefused",
    "TransientGitError",
    "Workspace",
    "WorkspaceError",
    "claude_project_slug",
    "email_allowed",
    "identity_env",
    "job_dir_name",
    "read_job_meta",
]

log = logging.getLogger(__name__)

# ------------------------------------------------------------------------------------ meta.json


class JobMetaError(ValueError):
    """A ``meta.json`` that is not a JSON object.

    A ``ValueError``, so that every reader that skipped a broken file before still skips it. The
    message names the file, never its content."""


def _or_none(value: object, check: ValidatorFunctionWrapHandler) -> object:
    """A value that does not fit reads as ``None``. One odd field must never hide a job: its agent
    may be running, and a job nobody counts gets its worker stopped or its memory given away."""
    try:
        return check(value)
    except ValidationError:
        return None


def _or_blank(value: object, check: ValidatorFunctionWrapHandler) -> object:
    return "" if (known := _or_none(value, check)) is None else known


_LENIENT = WrapValidator(_or_none)


class _MetaModel(BaseModel):
    # Older versions wrote fewer fields, newer ones may write more: unknown fields are ignored.
    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


class JobMetaRepo(_MetaModel):
    """What is read of ``spec.repo``."""

    url: Annotated[StrictStr | None, _LENIENT] = None
    base_branch: Annotated[StrictStr | None, _LENIENT] = None


class JobMetaCleanup(_MetaModel):
    """What is read of ``spec.cleanup``."""

    keep_failed_h: Annotated[float | None, _LENIENT] = None


class JobMetaSpec(_MetaModel):
    """What is read of the JobSpec kept in ``meta.json`` (the full spec is the worker's own)."""

    project: Annotated[StrictStr | None, _LENIENT] = None
    repo: Annotated[JobMetaRepo | None, _LENIENT] = None
    cleanup: Annotated[JobMetaCleanup | None, _LENIENT] = None


class JobMetaFile(_MetaModel):
    """One job's ``<scratch>/jobs/<job>/meta.json``, as written by :class:`Workspace` and the
    Watchkeeper. Read it with :func:`read_job_meta`.

    Every field is lenient: one that does not fit reads as empty, and the others still count. A
    phase this version does not know (or none) is an unfinished job; an outcome it does not know
    ends the job like any other."""

    phase: Annotated[
        JobPhase | StrictStr, Field(union_mode="left_to_right"), WrapValidator(_or_blank)
    ] = ""
    job_key: Annotated[StrictStr | None, _LENIENT] = None
    pgid: Annotated[StrictInt | None, _LENIENT] = None
    """The agent's process group (V16); a bool does not fit."""
    outcome: Annotated[Outcome | StrictStr | None, Field(union_mode="left_to_right"), _LENIENT] = (
        None
    )
    base_commit: Annotated[StrictStr | None, _LENIENT] = None
    created_at: Annotated[StrictStr | None, _LENIENT] = None
    updated_at: Annotated[StrictStr | None, _LENIENT] = None
    slot: Annotated[StrictInt | None, _LENIENT] = None
    spec: Annotated[JobMetaSpec | None, _LENIENT] = None

    _data: dict[str, Any] = PrivateAttr(default_factory=dict)

    @property
    def data(self) -> dict[str, Any]:
        """A copy of the whole file as read (unknown fields included), for a read-modify-write."""
        return dict(self._data)

    @property
    def active(self) -> bool:
        """Not finished: the phase is not terminal and no outcome is recorded yet."""
        return self.phase not in (JobPhase.REPORTED, JobPhase.LOST) and not self.outcome

    @property
    def project(self) -> str | None:
        """``spec.project``, if recorded."""
        return self.spec.project if self.spec is not None else None

    @property
    def repo_url(self) -> str | None:
        """``spec.repo.url``, if recorded."""
        repo = self.spec.repo if self.spec is not None else None
        return repo.url if repo is not None else None

    @property
    def base_branch(self) -> str | None:
        """``spec.repo.base_branch``, if recorded and not empty."""
        repo = self.spec.repo if self.spec is not None else None
        return repo.base_branch if repo is not None and repo.base_branch else None

    @property
    def keep_failed_h(self) -> float | None:
        """``spec.cleanup.keep_failed_h``, if recorded."""
        cleanup = self.spec.cleanup if self.spec is not None else None
        return cleanup.keep_failed_h if cleanup is not None else None


def _read_object(path: Path) -> dict[str, Any]:
    text = path.read_text(encoding="utf-8")
    try:
        data = json.loads(text)
    except ValueError:
        raise JobMetaError(f"{path} is not JSON") from None
    if not isinstance(data, dict):
        raise JobMetaError(f"{path} is not a JSON object")
    return data


def read_job_meta(path: Path) -> JobMetaFile:
    """Read one ``meta.json``; every reader of single fields goes through here.

    Raises ``OSError`` when it cannot be read and :class:`JobMetaError` (a ``ValueError``) when it
    is not a JSON object. A field that does not fit is empty, see :class:`JobMetaFile`."""
    data = _read_object(path)
    meta = JobMetaFile.model_validate(data)
    meta._data = data
    return meta


AFTER_JOB_TIMEOUT_S = 60.0
"""Timeout of each ``after_job`` command."""

MIRROR_FETCH_TIMEOUT_S = 60.0
"""Timeout of the best-effort fetch that refreshes the local mirror before a clone."""

CLONE_TIMEOUT_S = 900.0
PUSH_TIMEOUT_S = 300.0
FETCH_TIMEOUT_S = 300.0
LOCAL_GIT_TIMEOUT_S = 300.0

LEGACY_PROTECTED_BRANCHES = frozenset({"main", "stage", "dev"})
"""The branches a job spec from an older Bridge (no ``protected_branches``) never pushes to."""

UNREADABLE_DEFAULT_PROTECTED = frozenset({"main", "master"})
"""Refused as ``push_to`` when the remote's default branch cannot be read."""

DEFAULT_DENY_GLOBS = (".env*", "*.pem", "id_*", "*.key", "credentials*.json")
"""Files a result may not add unless the project allows it."""

LEFTOVERS_MESSAGE = "torca: uncommitted agent changes"
"""Message of the commit that :meth:`Workspace.commit_leftovers` makes."""

GIT_IDENTITY = (DEFAULT_GIT_NAME, DEFAULT_GIT_EMAIL)
"""The default commit identity, used when the project configures no ``[git]`` identity."""

IDENTITY_REFUSED = "identity_refused"
"""Start of the detail of a push refused for a foreign commit identity."""

_ASKPASS_NAME = "git-askpass.sh"
_TOKEN_VAR = "TORCA_GIT_TOKEN"  # noqa: S105 - the variable name, not a token
_USERNAME_VAR = "TORCA_GIT_USERNAME"
_DEFAULT_USERNAME = "x-access-token"
_ASKPASS_SCRIPT = f"""#!/bin/sh
# torca GIT_ASKPASS helper. It holds no secret: the token is in the environment of the git process
# that runs it, and only there.
case "$1" in
  Username*|username*) printf '%s\\n' "${{{_USERNAME_VAR}:-{_DEFAULT_USERNAME}}}" ;;
  *) printf '%s\\n' "${{{_TOKEN_VAR}}}" ;;
esac
"""

# Settings passed with -c on every git command: no credential helper may store the token, no hook
# from the repository or the agent runs, and nothing asks on a terminal.
_GIT_CONFIG = (
    "credential.helper=",
    "core.hooksPath=/dev/null",
)

# The only config keys a mirror may carry for torca to refresh it with the job's git token. Any
# other key (``url.*.insteadOf``, ``include.*``, ``http.*``, ``core.sshCommand``, ``core.fsmonitor``
# ...) could send the fetch, or the token, somewhere else, so such a mirror is not refreshed.
_MIRROR_SAFE_KEYS = re.compile(
    r"core\.(repositoryformatversion|filemode|bare|logallrefupdates|ignorecase|precomposeunicode"
    r"|symlinks)"
    r"|extensions\.objectformat"
    r"|remote\.origin\.(url|fetch|mirror|tagopt|prune)"
    r"|branch\.[^.]+\.(remote|merge)"
    r"|fetch\.prune",
    re.IGNORECASE,
)
_MIRROR_CONFIG_TIMEOUT_S = 10


def mirror_git_dir(mirror: Path) -> Path | None:
    """The git directory of the mirror at ``mirror``, resolved without git's own discovery:
    ``mirror/.git`` when it is a directory, else ``mirror`` itself when it holds a bare repository
    (``HEAD``, ``objects/``, ``config``). ``None`` for a ``.git`` file (a link elsewhere), a
    symlinked ``.git`` or config, a linked worktree (``commondir``/``gitdir``: git would read
    another directory's config) or anything else."""
    dot_git = mirror / ".git"
    if dot_git.is_symlink() or (dot_git.exists() and not dot_git.is_dir()):
        return None
    git_dir = dot_git if dot_git.is_dir() else mirror
    if any((git_dir / name).exists() for name in ("commondir", "gitdir", "config.worktree")):
        return None
    config = git_dir / "config"
    shaped = (git_dir / "HEAD").is_file() and (git_dir / "objects").is_dir()
    return git_dir if shaped and config.is_file() and not config.is_symlink() else None


def mirror_config(git_dir: Path) -> dict[str, list[str]] | None:
    """Every repository-level key git loads for ``git_dir`` with its values, or ``None`` if git
    cannot read them or any value comes from a file other than ``<git_dir>/config`` (an include,
    a common directory). Read as git reads it (``--git-dir … config --local --show-origin``), so
    the checked config is the one the fetch uses."""
    own = (git_dir / "config").resolve()
    try:
        out = subprocess.run(  # noqa: S603 - fixed argv, no shell
            ["git", f"--git-dir={git_dir.resolve()}", "config", "--local", "--includes",  # noqa: S607
             "--show-origin", "--null", "--list"],
            capture_output=True,
            timeout=_MIRROR_CONFIG_TIMEOUT_S,
            check=False,
            env={**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0"},
        )  # fmt: skip
    except (OSError, subprocess.TimeoutExpired):
        return None
    if out.returncode != 0:
        return None
    fields = out.stdout.decode("utf-8", "replace").split("\0")
    keys: dict[str, list[str]] = {}
    for origin, entry in zip(fields[0::2], fields[1::2], strict=False):
        if not entry:
            continue
        kind, _, where = origin.partition(":")
        if kind != "file" or Path(where).resolve() != own:
            return None
        key, _, value = entry.partition("\n")
        keys.setdefault(key.lower(), []).append(value)
    return keys


def mirror_config_problem(git_dir: Path) -> str | None:
    """Why the mirror's config is not safe to fetch with the token, or ``None``."""
    keys = mirror_config(git_dir)
    if keys is None:
        return "its config cannot be read"
    bad = sorted(k for k in keys if not _MIRROR_SAFE_KEYS.fullmatch(k))
    return f"its config sets {', '.join(bad)}" if bad else None


_TRANSIENT_PATTERNS = re.compile(
    r"could not resolve host|could not resolve proxy|connection refused|connection reset"
    r"|connection timed out|operation timed out|timed out|failed to connect|network is unreachable"
    r"|no route to host|early eof|the remote end hung up|rpc failed|unexpected disconnect"
    r"|temporary failure|tls|ssl|gnutls|http/2 stream|\b50[0234]\b|could not read from remote",
    re.IGNORECASE,
)
_REJECTED_PATTERNS = re.compile(
    r"\[rejected\]|\[remote rejected\]|non-fast-forward|fetch first|protected branch"
    r"|stale info|pre-receive hook declined|updates were rejected",
    re.IGNORECASE,
)
_URL_USERINFO = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*)://([^/\s@]+)@")
_HEADER_KEY = re.compile(r"^\s*extraheader\s*=", re.IGNORECASE | re.MULTILINE)
_HELPER_KEY = re.compile(r"^\s*helper\s*=\s*\S", re.IGNORECASE | re.MULTILINE)
_SLUG_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_CLAUDE_SLUG_UNSAFE = re.compile(r"[^A-Za-z0-9]")


# ------------------------------------------------------------------------------------------ errors


class WorkspaceError(Exception):
    """Base of every error raised by :class:`Workspace`."""

    remote_status: str = ""
    """The failed refs of a ``git push --porcelain``, with the remote's reason for each."""


class GitError(WorkspaceError):
    """A git command failed for a reason that retrying will not fix."""


class BaseMissing(GitError):
    """The base branch of the job does not exist on the remote; retrying will
    not make it appear. ``branch`` names it."""

    def __init__(self, branch: str) -> None:
        super().__init__(f"base branch {branch!r} does not exist on the remote")
        self.branch = branch


class TransientGitError(GitError):
    """A git command failed because of the network (or timed out); the job flow may retry it (SPEC
    §8.7: three tries, exponential back-off)."""


class CredentialLeak(WorkspaceError):
    """A credential was found in a ``.git/config`` of the workspace; the job ends as
    ``infra_failure``."""


class PushRefused(WorkspaceError):
    """The push breaks a push rule or the remote rejected it."""


class DeniedFile(PushRefused):
    """The result adds a file that matches a deny-glob. ``paths`` lists them."""

    def __init__(self, paths: Sequence[str]) -> None:
        self.paths = list(paths)
        super().__init__(f"the result adds files matching the deny-globs: {', '.join(self.paths)}")


class IdentityRefused(PushRefused):
    """A commit to be published has an author or committer e-mail outside the job's
    ``allowed_emails``; nothing was pushed. The message gives only the number of such commits,
    never the addresses (they may be private)."""

    def __init__(self, count: int) -> None:
        self.count = count
        super().__init__(f"{IDENTITY_REFUSED}: {count} commit(s)")


class Fenced(WorkspaceError):
    """The fencing check right before the push failed; nothing was pushed."""


# ----------------------------------------------------------------------------------------- helpers


def job_dir_name(job_key: str) -> str:
    """The folder name of a job (``<job_key_slug>``): the key without ``torca:``, unsafe characters
    dashed, and a short hash of the full key so that two keys never share a folder."""
    safe = _SLUG_UNSAFE.sub("-", job_key.removeprefix("torca:")).strip("-.")[:96]
    digest = hashlib.sha256(job_key.encode("utf-8")).hexdigest()[:8]
    return f"{safe}-{digest}" if safe else digest


def claude_project_slug(cwd: Path) -> str:
    """Claude Code's folder name under ``~/.claude/projects/`` for a working directory: the absolute
    path with every character other than ``[A-Za-z0-9]`` replaced by ``-``."""
    return _CLAUDE_SLUG_UNSAFE.sub("-", str(cwd))


def identity_env(git: GitSpec) -> dict[str, str]:
    """``GIT_AUTHOR_*`` and ``GIT_COMMITTER_*`` for the identity ``git``."""
    return {
        "GIT_AUTHOR_NAME": git.name,
        "GIT_AUTHOR_EMAIL": git.email,
        "GIT_COMMITTER_NAME": git.name,
        "GIT_COMMITTER_EMAIL": git.email,
    }


def email_allowed(email: str, git: GitSpec) -> bool:
    """True if ``email`` is the identity's own e-mail or matches one of ``git.allowed_emails``
    (``fnmatch`` globs, case-insensitive). An empty e-mail never matches."""
    address = email.strip().lower()
    if not address:
        return False
    patterns = [git.email, *git.allowed_emails]
    return any(fnmatch.fnmatchcase(address, p.strip().lower()) for p in patterns)


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _secret(token: str | SecretValue | None) -> str | None:
    if token is None:
        return None
    value = token.get_secret_value() if isinstance(token, SecretValue) else token
    return value or None


def _branch_name(ref: str) -> str:
    return ref.removeprefix("refs/heads/")


def _valid_branch(name: str) -> bool:
    """A conservative version of ``git check-ref-format --branch``."""
    if not name or name.startswith(("-", "/")) or name.endswith(("/", ".", ".lock")):
        return False
    if any(c in name for c in " ~^:?*[\\\x7f") or any(ord(c) < 32 for c in name):
        return False
    if ".." in name or "@{" in name or "//" in name or name == "@":
        return False
    return not any(part.startswith(".") for part in name.split("/"))


def _matches(path: str, globs: Iterable[str]) -> bool:
    name = PurePosixPath(path).name
    for pattern in globs:
        target = path if "/" in pattern else name
        if fnmatch.fnmatchcase(target, pattern.lstrip("/") if "/" in pattern else pattern):
            return True
    return False


def _url_credential(text: str) -> bool:
    """True if ``text`` holds a URL with a password, or an HTTP(S) URL with any user information
    (a token used as the user name). ``ssh://git@host/...`` is fine."""
    for m in _URL_USERINFO.finditer(text):
        if ":" in m.group(2) or m.group(1).lower() in ("http", "https"):
            return True
    return False


def _under(path: str, dest: str) -> bool:
    dest = dest.strip("/")
    return path == dest or path.startswith(dest + "/")


def _rmtree(path: Path) -> None:
    """Delete ``path`` (file, symlink or tree) without following symlinks; read-only entries are
    made writable first. A missing path is fine."""

    def onexc(func: Callable[..., Any], p: str, exc: BaseException) -> None:
        if isinstance(exc, FileNotFoundError):
            return
        if isinstance(exc, PermissionError):
            parent = os.path.dirname(p)
            with contextlib.suppress(OSError):
                os.chmod(parent, stat.S_IRWXU)
            with contextlib.suppress(OSError):
                os.chmod(p, stat.S_IRWXU, follow_symlinks=False)
            func(p)
            return
        raise exc

    if path.is_symlink() or path.is_file():
        path.unlink(missing_ok=True)
    elif path.exists():
        shutil.rmtree(path, onexc=onexc)


# --------------------------------------------------------------------------------------- workspace


class Workspace:
    """One job's directory and the git operations on its clone.

    Build it with :meth:`create`. ``base_env`` is the environment the allow-list for git processes
    is taken from (default: this process's environment); ``process_host`` runs every git command.
    """

    def __init__(
        self,
        root: Path,
        spec: JobSpec,
        *,
        process_host: ProcessHost | None = None,
        base_env: Mapping[str, str] | None = None,
    ) -> None:
        self.root = Path(root)
        self.spec = spec
        self.process_host = process_host or ProcessHost()
        self._base_env = dict(os.environ if base_env is None else base_env)
        self.base_commit: str | None = None
        """The commit the job started from, set by :meth:`clone`."""
        self._context_dests: list[str] = [c.dest for c in spec.context_repos]

    # ------------------------------------------------------------------------------------- layout

    @property
    def repo(self) -> Path:
        """The clone, and the agent's working directory."""
        return self.root / "repo"

    @property
    def home(self) -> Path:
        """The job's ``HOME``."""
        return self.root / "home"

    @property
    def tmp(self) -> Path:
        """The job's ``TMPDIR``."""
        return self.root / "tmp"

    @property
    def out(self) -> Path:
        """Results that outlive the clone (``diff.patch``)."""
        return self.root / "out"

    @property
    def logs(self) -> Path:
        """Log files of the job's processes."""
        return self.root / "logs"

    @property
    def meta_path(self) -> Path:
        """``meta.json``."""
        return self.root / "meta.json"

    @property
    def askpass(self) -> Path:
        """The ``GIT_ASKPASS`` helper, outside ``repo/``."""
        return self.root / _ASKPASS_NAME

    @property
    def diff_patch(self) -> Path:
        """``out/diff.patch``."""
        return self.out / "diff.patch"

    @classmethod
    def create(
        cls,
        scratch: Path,
        spec: JobSpec,
        *,
        process_host: ProcessHost | None = None,
        base_env: Mapping[str, str] | None = None,
    ) -> Workspace:
        """Create ``<scratch>/jobs/<job_key_slug>/`` with the layout above and write
        ``meta.json`` (phase ``preparing``).

        Folders are created with mode 0700. An existing job directory is an error: every run gets a
        fresh workspace.
        """
        root = Path(scratch) / "jobs" / job_dir_name(spec.job_key)
        root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            root.mkdir(mode=0o700)
        except FileExistsError:
            raise WorkspaceError(f"workspace {root} already exists") from None
        for name in ("repo", "home", "tmp", "logs", "out"):
            (root / name).mkdir(mode=0o700)
        fd = os.open(root / _ASKPASS_NAME, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o700)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(_ASKPASS_SCRIPT)
        ws = cls(root, spec, process_host=process_host, base_env=base_env)
        now = _now()
        ws._write_meta(
            {
                "job_key": spec.job_key,
                "phase": JobPhase.PREPARING.value,
                "pgid": None,
                "base_commit": None,
                "outcome": None,
                "created_at": now,
                "updated_at": now,
                "spec": json.loads(spec.to_json()),
            }
        )
        return ws

    # --------------------------------------------------------------------------------------- meta

    def read_meta(self) -> dict[str, Any]:
        """The current content of ``meta.json``, as written: only that it is a JSON object is
        checked, so an odd field never fails the job's own next write."""
        return _read_object(self.meta_path)

    def update_meta(self, **fields: Any) -> None:  # noqa: ANN401 - JSON values of any kind
        """Set top-level fields of ``meta.json`` (atomically) and refresh ``updated_at``."""
        data = self.read_meta()
        data.update(fields)
        data["updated_at"] = _now()
        self._write_meta(data)

    def set_phase(self, phase: JobPhase) -> None:
        """Record the job's phase in ``meta.json``."""
        self.update_meta(phase=phase.value)

    def record_pgid(self, pgid: int | None) -> None:
        """Record the running agent's process group; usable as ``ProcessHost.run(on_start=...)``."""
        self.update_meta(pgid=pgid)

    def _write_meta(self, data: Mapping[str, Any]) -> None:
        fd, tmp = tempfile.mkstemp(prefix=".meta-", suffix=".json", dir=self.root)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, sort_keys=True)
                f.write("\n")
            os.replace(tmp, self.meta_path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise

    # ---------------------------------------------------------------------------------------- git

    def _git_env(self, token: str | SecretValue | None) -> dict[str, str]:
        runner_env: dict[str, str | SecretValue] = {
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_NOSYSTEM": "1",
            **identity_env(self.spec.git),
        }
        value = _secret(token)
        if value is not None:
            get_redactor().register(value)
            runner_env["GIT_ASKPASS"] = str(self.askpass)
            runner_env[_TOKEN_VAR] = value
        return scrub_env(
            self._base_env,
            runner_env=runner_env,
            # The repos publisher's gateway header comes as GIT_CONFIG_* (never on a command line).
            pass_env=(
                "GIT_SSH_COMMAND",
                "GIT_CONFIG_COUNT",
                "GIT_CONFIG_KEY_0",
                "GIT_CONFIG_VALUE_0",
            ),
            job_dir=self.root,
            keep_home=False,
        )

    def _git(
        self,
        *args: str,
        cwd: Path | None = None,
        token: str | SecretValue | None = None,
        timeout_s: float = LOCAL_GIT_TIMEOUT_S,
        check: bool = True,
        network: bool = False,
    ) -> ProcessResult:
        """Run ``git <args>`` through ProcessHost; log to ``logs/git.log``.

        With ``check``, a non-zero exit raises :class:`TransientGitError` (timeout, or a network
        error when ``network``), :class:`PushRefused` (a rejected push) or :class:`GitError`.
        """
        argv = ["git"]
        for setting in _GIT_CONFIG:
            argv += ["-c", setting]
        argv += list(args)
        cwd = cwd or self.repo
        try:
            result = self.process_host.run(
                argv,
                timeout_s=timeout_s,
                log_path=self.logs / "git.log",
                env=self._git_env(token),
                cwd=cwd,
            )
        except OSError as e:
            raise GitError(f"could not run git: {e}") from e
        if not check or result.exit_code == 0:
            return result
        what = f"git {args[0]}" if args else "git"
        detail = result.stderr_tail.strip()[-2000:]
        if result.timed_out:
            raise TransientGitError(f"{what} timed out after {timeout_s:g} s")
        error: GitError | PushRefused
        if network and _REJECTED_PATTERNS.search(detail):
            error = PushRefused(f"{what} was rejected by the remote: {detail}")
        elif network and _TRANSIENT_PATTERNS.search(detail):
            error = TransientGitError(f"{what} failed (network): {detail}")
        else:
            error = GitError(f"{what} failed (exit {result.exit_code}): {detail}")
        # `push --porcelain` gives the remote's reason per ref on stdout, not on stderr.
        refs = [line for line in result.stdout_tail.splitlines() if line.startswith("!")]
        error.remote_status = "\n".join(refs)[-2000:]
        raise error

    def _rev(self, rev: str, *, cwd: Path | None = None) -> str | None:
        result = self._git(
            "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}", cwd=cwd, check=False
        )
        sha = result.stdout_tail.strip()
        return sha if result.exit_code == 0 and sha else None

    def _paths(self, *args: str) -> list[str]:
        """NUL-separated path output of ``git diff``, written to a file rather than read from the
        (truncated, redacted) output tail."""
        fd, name = tempfile.mkstemp(prefix=".paths-", dir=self.root)
        os.close(fd)
        try:
            self._git("diff", "-z", "--no-renames", "--no-ext-diff", f"--output={name}", *args)
            raw = Path(name).read_bytes()
        finally:
            with contextlib.suppress(OSError):
                os.unlink(name)
        return [p.decode("utf-8", "surrogateescape") for p in raw.split(b"\0") if p]

    # -------------------------------------------------------------------------------------- clone

    def clone(
        self,
        url: str,
        token: str | SecretValue | None,
        base_branch: str,
        start_ref: str | None = None,
        mirror: Path | str | None = None,
    ) -> str:
        """Clone ``url`` into ``repo/`` and create the job's working branch ``spec.branch``.

        When ``mirror`` is an existing directory, it is refreshed first (``git fetch``, best effort,
        :data:`MIRROR_FETCH_TIMEOUT_S`) and the clone borrows its objects with
        ``--reference-if-able <mirror> --dissociate``, so the clone keeps working after the mirror
        is gone. Otherwise a plain clone.

        The working branch starts at ``start_ref`` when set (a branch of the remote, a tag or a
        commit), else at the tip of ``base_branch``. Returns that start commit, which is
        also kept as :attr:`base_commit` and in ``meta.json``.

        Raises :class:`CredentialLeak` if a ``.git/config`` holds a credential afterwards,
        :class:`TransientGitError` on network errors, :class:`GitError` otherwise (for example a
        missing ``start_ref``).
        """
        if any(self.repo.iterdir()):
            raise WorkspaceError(f"{self.repo} is not empty")
        if _url_credential(url):
            raise CredentialLeak("the clone URL carries a credential")
        clone_args = ["clone", "--no-checkout", "--origin", "origin"]
        if mirror is not None and Path(mirror).is_dir():
            self._refresh_mirror(Path(mirror), url, token)
            clone_args += ["--reference-if-able", str(Path(mirror).resolve()), "--dissociate"]
        elif mirror is not None:
            log.info("mirror %s does not exist; plain clone", mirror)
        clone_args += ["--", url, str(self.repo)]
        self._git(*clone_args, cwd=self.root, token=token, timeout_s=CLONE_TIMEOUT_S, network=True)
        self.check_no_credentials(token)

        self._git("config", "--local", "user.name", self.spec.git.name)
        self._git("config", "--local", "user.email", self.spec.git.email)
        start = self._start_commit(base_branch, start_ref)
        self._git("checkout", "--quiet", "-B", self.spec.branch, start)
        self.base_commit = start
        self.update_meta(base_commit=start)
        return start

    def _refresh_mirror(self, mirror: Path, url: str, token: str | SecretValue | None) -> None:
        """Best-effort fetch of ``url`` (the job's checked clone URL) into ``mirror``.

        Never a bare ``git fetch``: that would use the mirror's own remote and could send the
        token wherever the mirror's config points. The git directory is named explicitly
        (``--git-dir``, no discovery), and a mirror whose config holds any key outside
        :data:`_MIRROR_SAFE_KEYS` is not refreshed; the clone still borrows its objects (no
        network) and fetches the rest from ``url``."""
        git_dir = mirror_git_dir(mirror)
        if git_dir is None:
            log.warning("mirror %s is not a plain git repository; not refreshed", mirror)
            return
        problem = mirror_config_problem(git_dir)
        if problem:
            log.warning("mirror %s not refreshed: %s", mirror, problem)
            return
        refspec = (
            "+refs/heads/*:refs/remotes/origin/*" if git_dir.name == ".git" else
            "+refs/heads/*:refs/heads/*"
        )  # fmt: skip
        try:
            result = self._git(
                f"--git-dir={git_dir.resolve()}", "fetch", "--quiet", "--no-prune", "--", url,
                refspec,
                cwd=mirror, token=token, timeout_s=MIRROR_FETCH_TIMEOUT_S, check=False,
            )  # fmt: skip
        except GitError as e:
            log.warning("could not refresh mirror %s: %s", mirror, e)
            return
        if result.exit_code != 0:
            log.warning(
                "could not refresh mirror %s (exit %s, timed out %s); cloning with it anyway",
                mirror,
                result.exit_code,
                result.timed_out,
            )

    def _start_commit(self, base_branch: str, start_ref: str | None) -> str:
        if start_ref:
            name = _branch_name(start_ref)
            for candidate in (f"refs/remotes/origin/{name}", f"refs/tags/{name}", start_ref):
                sha = self._rev(candidate)
                if sha:
                    return sha
            raise GitError(f"start_ref {start_ref!r} not found in the clone")
        sha = self._rev(f"refs/remotes/origin/{_branch_name(base_branch)}")
        if sha is None:
            raise BaseMissing(base_branch)
        return sha

    def check_no_credentials(self, token: str | SecretValue | None = None) -> None:
        """Raise :class:`CredentialLeak` if any ``.git/config`` in ``repo/`` (the clone's and the
        context repositories') holds a credential: a URL with user information, an
        ``http.extraheader``, a credential helper, or the token itself."""
        value = _secret(token)
        configs = [self.repo / ".git" / "config"]
        configs += [self.repo / dest / ".git" / "config" for dest in self._context_dests]
        for config in configs:
            try:
                text = config.read_text(encoding="utf-8", errors="replace")
            except FileNotFoundError:
                continue
            where = config.relative_to(self.root)
            if value and value in text:
                raise CredentialLeak(f"{where} contains the git token")
            if _url_credential(text):
                raise CredentialLeak(f"{where} has a URL with user information")
            if _HEADER_KEY.search(text):
                raise CredentialLeak(f"{where} sets an http extraheader")
            if _HELPER_KEY.search(text):
                raise CredentialLeak(f"{where} sets a credential helper")

    def clone_context_repos(
        self,
        entries: Iterable[ContextRepo],
        token: str | SecretValue | None = None,
        *,
        token_for: Callable[[str], str | SecretValue | None] | None = None,
    ) -> None:
        """Clone each context repository by its git URL into ``repo/<dest>``, add ``/<dest>/``
        to ``.git/info/exclude``, and check it for credentials. A later :meth:`push` whose commit
        range touches ``dest`` is refused.

        Each clone gets ``token``, or with ``token_for`` the token it returns for the entry's URL
        (asked right before that clone)."""
        used: list[str | SecretValue | None] = [token]
        for entry in entries:
            dest = entry.dest.strip("/")
            target = self.repo / dest
            if not target.resolve().is_relative_to(self.repo.resolve()):
                raise WorkspaceError(f"context repo dest {dest!r} is outside the clone")
            if target.exists() and any(target.iterdir()):
                raise WorkspaceError(f"context repo dest {dest!r} already exists in the clone")
            if dest not in self._context_dests:
                self._context_dests.append(dest)
            self._exclude(dest)
            target.parent.mkdir(parents=True, exist_ok=True)
            entry_token = token_for(entry.url) if token_for is not None else token
            used.append(entry_token)
            self._git(
                "clone", "--quiet", "--", entry.url, str(target),
                cwd=self.root, token=entry_token, timeout_s=CLONE_TIMEOUT_S, network=True,
            )  # fmt: skip
        for value in used:
            self.check_no_credentials(value)

    def _exclude(self, dest: str) -> None:
        exclude = self.repo / ".git" / "info" / "exclude"
        exclude.parent.mkdir(parents=True, exist_ok=True)
        line = f"/{dest}/\n"
        current = exclude.read_text(encoding="utf-8") if exclude.exists() else ""
        if line not in current.splitlines(keepends=True):
            sep = "" if not current or current.endswith("\n") else "\n"
            exclude.write_text(current + sep + line, encoding="utf-8")

    # ------------------------------------------------------------------------------------- result

    def head(self) -> str:
        """The commit ``HEAD`` points at."""
        sha = self._rev("HEAD")
        if sha is None:
            raise GitError("HEAD does not point at a commit")
        return sha

    def head_changed(self, base: str | None = None) -> bool:
        """True if ``HEAD`` is not ``base`` (default: :attr:`base_commit`)."""
        base = base or self._require_base()
        return self.head() != (self._rev(base) or base)

    def commit_leftovers(self) -> bool:
        """Commit every uncommitted change in ``repo/`` (tracked and untracked, honouring
        ``.gitignore`` and the context-repo excludes) as one commit
        ``torca: uncommitted agent changes``. Returns True if a commit was made.

        Repository hooks do not run. The commit's author and committer are the job's identity
        (``spec.git``).
        """
        status = self._git("status", "--porcelain", "--untracked-files=all")
        if not status.stdout_tail.strip():
            return False
        self._git("add", "--all")
        staged = self._git("diff", "--cached", "--quiet", check=False)
        if staged.exit_code == 0:
            return False
        self._git("commit", "--quiet", "--no-verify", "--no-gpg-sign", "-m", LEFTOVERS_MESSAGE)
        return True

    def changed_paths(self, base: str | None = None) -> list[str]:
        """Paths that differ between ``base`` (default :attr:`base_commit`) and ``HEAD``."""
        return self._paths("--name-only", base or self._require_base(), "HEAD")

    def check_deny_globs(self, base: str | None, globs: Sequence[str]) -> None:
        """Raise :class:`DeniedFile` if a commit between ``base`` (default :attr:`base_commit`) and
        ``HEAD`` adds a file that matches one of ``globs``.

        A glob without ``/`` is matched against the file name (``.env*`` matches
        ``config/.env.local``); a glob with ``/`` against the whole path. Matching is
        case-sensitive.
        """
        if not globs:
            return
        added = self._paths("--name-only", "--diff-filter=A", base or self._require_base(), "HEAD")
        denied = [p for p in added if _matches(p, globs)]
        if denied:
            raise DeniedFile(denied)

    def check_identity(self, base: str | None = None) -> None:
        """Raise :class:`IdentityRefused` if a commit to be published has an author or committer
        e-mail that :func:`email_allowed` refuses.

        The commits checked are those of ``HEAD`` that are neither reachable from ``base`` (default
        :attr:`base_commit`) nor from any remote-tracking ref, so commits already on the remote
        (a merged base branch, an existing ``push_to``) are not counted. ``.mailmap`` is ignored.
        """
        fd, name = tempfile.mkstemp(prefix=".idents-", dir=self.root)
        os.close(fd)
        try:
            self._git(
                "log", "--no-mailmap", "-z", "--format=%ae%x00%ce", f"--output={name}", "HEAD",
                "--not", base or self._require_base(), "--remotes",
            )  # fmt: skip
            raw = Path(name).read_bytes()
        finally:
            with contextlib.suppress(OSError):
                os.unlink(name)
        fields = raw.decode("utf-8", "replace").split("\0")
        git = self.spec.git
        refused = sum(
            1
            for author, committer in zip(fields[0::2], fields[1::2], strict=False)
            if not (email_allowed(author, git) and email_allowed(committer, git))
        )
        if refused:
            raise IdentityRefused(refused)

    def check_context_untouched(self, base: str | None = None) -> None:
        """Raise :class:`PushRefused` if the commit range touches a context repository's
        ``dest``."""
        if not self._context_dests:
            return
        touched = [
            p
            for p in self.changed_paths(base)
            if any(_under(p, dest) for dest in self._context_dests)
        ]
        if touched:
            raise PushRefused(
                "the result touches context repository paths, which are never pushed: "
                + ", ".join(touched)
            )

    def write_diff_patch(self, base: str | None = None) -> Path:
        """Write ``git diff --binary <base> HEAD`` to ``out/diff.patch`` and return its path."""
        base = base or self._require_base()
        self.out.mkdir(mode=0o700, exist_ok=True)
        self._git("diff", "--binary", "--no-ext-diff", f"--output={self.diff_patch}", base, "HEAD")
        return self.diff_patch

    def _require_base(self) -> str:
        if self.base_commit is None:
            base = read_job_meta(self.meta_path).base_commit if self.meta_path.exists() else None
            if not base:
                raise WorkspaceError("no base commit: clone() has not run")
            self.base_commit = str(base)
        return self.base_commit

    # --------------------------------------------------------------------------------------- push

    def remote_default_branch(self) -> str | None:
        """The branch the remote's ``HEAD`` pointed at when the clone was made (``origin/HEAD``),
        or ``None`` when the clone does not know it."""
        try:
            done = self._git(
                "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD", check=False
            )
        except GitError:
            return None
        if done.exit_code != 0:
            return None
        out = done.stdout_tail.strip().splitlines()
        name = out[-1].strip() if out else ""
        return name.removeprefix("origin/") or None

    def protected_patterns(self) -> list[str]:
        """The names and globs a job never pushes to besides the base and the remote's default
        branch: the job spec's ``protected_branches``, or for a spec that has none (an older
        Bridge) the former fixed names."""
        spec = self.spec.publish if self.spec is not None else None
        if spec is None or spec.protected_branches is None:
            return sorted(LEGACY_PROTECTED_BRANCHES)
        return [_branch_name(p) for p in spec.protected_branches]

    def check_push_ref(
        self, ref: str, *, branch_prefix: str, push_to: str | None, base_branch: str
    ) -> bool:
        """Check ``ref`` against the push rules and return True if it is ``push_to`` (which may
        only be fast-forwarded).

        Allowed: a branch under ``<branch_prefix>/``, or exactly ``push_to``. Always refused:
        ``base_branch``, the remote's default branch, and the names and globs of the job's
        ``protected_branches``, even when ``push_to`` names one. When the remote's default branch
        cannot be read, ``push_to`` may not be ``main`` or ``master``. Raises
        :class:`PushRefused`.
        """
        name = _branch_name(ref)
        prefix = branch_prefix.strip("/")
        if not _valid_branch(name):
            raise PushRefused(f"{ref!r} is not a valid branch name")
        default = self.remote_default_branch()
        if name == _branch_name(base_branch) or name == default:
            raise PushRefused(f"pushing to {name!r} is never allowed")
        if any(fnmatch.fnmatchcase(name, p) for p in self.protected_patterns()):
            raise PushRefused(f"pushing to {name!r} is never allowed (protected_branches)")
        is_push_to = push_to is not None and name == _branch_name(push_to)
        if is_push_to and default is None and name in UNREADABLE_DEFAULT_PROTECTED:
            raise PushRefused(
                f"pushing to {name!r} is not allowed: the repository's default branch is unknown"
            )
        if is_push_to:
            return True
        if prefix and name.startswith(prefix + "/"):
            return False
        raise PushRefused(f"{name!r} is neither under {prefix + '/'!r} nor the ticket's push_to")

    def push(
        self,
        ref: str,
        token: str | SecretValue | None,
        *,
        fence: Callable[[], bool],
        branch_prefix: str,
        push_to: str | None,
        base_branch: str,
        deny_globs: Sequence[str] = DEFAULT_DENY_GLOBS,
    ) -> str:
        """Push ``HEAD`` to branch ``ref`` of ``origin`` and return the pushed commit.

        In order: the ref rules of :meth:`check_push_ref`; no credential in ``.git/config``; no
        context-repository path in the commit range; no added file matching ``deny_globs`` (pass
        ``()`` for a project that allows them); every commit to be published carries an allowed
        e-mail (:meth:`check_identity`); for ``push_to``, the remote branch must exist and be
        an ancestor of ``HEAD`` (fast-forward only). Then ``fence()`` is called right before the
        push; False raises :class:`Fenced` and nothing is pushed. The push is never a force push.

        Raises :class:`PushRefused` (rules, or the remote rejected it), :class:`DeniedFile`,
        :class:`IdentityRefused`, :class:`Fenced`, :class:`CredentialLeak`,
        :class:`TransientGitError` (network) or :class:`GitError`.
        """
        is_push_to = self.check_push_ref(
            ref, branch_prefix=branch_prefix, push_to=push_to, base_branch=base_branch
        )
        name = _branch_name(ref)
        self.check_no_credentials(token)
        base = self._require_base()
        self.check_context_untouched(base)
        self.check_deny_globs(base, deny_globs)
        self.check_identity(base)
        head = self.head()
        if is_push_to:
            self._check_fast_forward(name, head, token)
        if not fence():
            raise Fenced(f"fencing check failed; {name!r} was not pushed")
        self._git(
            "push", "--porcelain", "--no-verify", "origin", f"{head}:refs/heads/{name}",
            token=token, timeout_s=PUSH_TIMEOUT_S, network=True,
        )  # fmt: skip
        return head

    def _check_fast_forward(self, name: str, head: str, token: str | SecretValue | None) -> None:
        tracking = f"refs/torca/push-to/{name}"
        result = self._git(
            "fetch", "--quiet", "--no-tags", "origin", f"+refs/heads/{name}:{tracking}",
            token=token, timeout_s=FETCH_TIMEOUT_S, network=True, check=False,
        )  # fmt: skip
        if result.exit_code != 0:
            if result.timed_out or _TRANSIENT_PATTERNS.search(result.stderr_tail):
                raise TransientGitError(f"could not fetch {name!r}: {result.stderr_tail.strip()}")
            raise PushRefused(f"push_to branch {name!r} does not exist on the remote")
        remote = self._rev(tracking)
        if remote is None:
            raise PushRefused(f"push_to branch {name!r} does not exist on the remote")
        ancestor = self._git("merge-base", "--is-ancestor", remote, head, check=False)
        if ancestor.exit_code != 0:
            raise PushRefused(f"pushing to {name!r} would not be a fast-forward")

    # ---------------------------------------------------------------------------------- after job

    def run_after_job(
        self,
        commands: Sequence[str],
        env: Mapping[str, str],
        process_host: ProcessHost | None = None,
        *,
        slot: int | None = None,
    ) -> list[ProcessResult | None]:
        """Run the project's ``after_job`` commands, one after another, each with
        ``/bin/sh -c`` through ProcessHost with a :data:`AFTER_JOB_TIMEOUT_S` timeout.

        Call it in the job flow's ``finally`` path: containers the agent started outlive its process
        group. Each command gets ``env`` (build it with :func:`~torca.host.process.scrub_env`) plus
        ``TORCA_JOB_ID`` (the job key) and ``TORCA_JOB_SLOT`` (``slot``, when given). Output goes to
        ``logs/after_job.log``. Failures and timeouts are logged and never raised; the result list
        has one entry per command (None when it could not be started).
        """
        host = process_host or self.process_host
        cmd_env = dict(env)
        cmd_env["TORCA_JOB_ID"] = self.spec.job_key
        if slot is not None:
            cmd_env["TORCA_JOB_SLOT"] = str(slot)
        cwd = self.repo if self.repo.is_dir() else self.root
        results: list[ProcessResult | None] = []
        for command in commands:
            try:
                result = host.run(
                    ["/bin/sh", "-c", command],
                    timeout_s=AFTER_JOB_TIMEOUT_S,
                    log_path=self.logs / "after_job.log",
                    env=cmd_env,
                    cwd=cwd,
                )
            except Exception as e:
                log.warning("after_job command could not run: %s", get_redactor().redact(str(e)))
                results.append(None)
                continue
            if result.timed_out:
                log.warning(
                    "after_job command timed out after %g s and was killed (see %s)",
                    AFTER_JOB_TIMEOUT_S,
                    self.logs / "after_job.log",
                )
            elif result.exit_code != 0:
                log.warning(
                    "after_job command failed (exit %s, signal %s; see %s)",
                    result.exit_code,
                    result.signal,
                    self.logs / "after_job.log",
                )
            results.append(result)
        return results

    # ----------------------------------------------------------------------------------- clean-up

    def cleanup_stage1(
        self,
        outcome: Outcome,
        policy: CleanupPolicy,
        *,
        keep_home: bool = False,
        user_home: Path | None = None,
    ) -> None:
        """Clean-up stage 1, for the job flow's ``finally`` path.

        Writes ``out/diff.patch`` if it is missing and a base commit is known; deletes every folder
        named in ``policy.rebuildable`` anywhere under ``repo/`` (symlinks are removed, never
        followed); deletes ``home/`` and ``tmp/``; deletes ``repo/`` if ``outcome`` is in
        ``policy.delete_repo_on``. When the agent ran with the real home (``keep_home``), its
        transcript folder ``<user_home>/.claude/projects/<cwd-slug>/`` for ``repo/`` is deleted too.
        ``out/`` and ``logs/`` are kept. Records the outcome in ``meta.json``. Each step is best
        effort: errors are logged and the remaining steps still run.
        """
        if self.repo.is_dir() and not self.diff_patch.exists():
            try:
                if self.base_commit or read_job_meta(self.meta_path).base_commit:
                    self.write_diff_patch()
            except (WorkspaceError, OSError, ValueError) as e:
                log.warning("could not write %s: %s", self.diff_patch, e)

        names = set(policy.rebuildable)
        if names and self.repo.is_dir():
            self._remove_rebuildable(names)
        for folder in (self.home, self.tmp):
            self._remove(folder)
        if outcome in policy.delete_repo_on:
            self._remove(self.repo)
        if keep_home:
            home = (
                user_home
                if user_home is not None
                else Path(self._base_env.get("HOME") or Path.home())
            )
            projects = home / ".claude" / "projects"
            self._remove(projects / claude_project_slug(self.repo.resolve()))
            self._remove(projects / claude_project_slug(self.repo.absolute()))
        try:
            self.update_meta(outcome=Outcome(outcome).value, cleaned_stage1_at=_now())
        except (OSError, ValueError) as e:
            log.warning("could not update %s: %s", self.meta_path, e)

    def _remove_rebuildable(self, names: set[str]) -> None:
        for dirpath, dirnames, _ in os.walk(self.repo, topdown=True, followlinks=False):
            keep: list[str] = []
            for d in dirnames:
                if d in names:
                    self._remove(Path(dirpath) / d)
                elif d != ".git":
                    keep.append(d)
            dirnames[:] = keep

    def _remove(self, path: Path) -> None:
        try:
            _rmtree(path)
        except OSError as e:
            log.warning("could not delete %s: %s", path, e)
