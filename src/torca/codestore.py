"""torca repos: the code store on the Bridge (``docs/removed-repos.md``).

No configuration can name a torca repos project any more (a ``repos`` publisher is refused), so
nothing new is written here. The library stays because the merger, the reconciler, ``torca review``
and ``torca backup`` still read old entries (LEAN-REPOS-STORE-OUT, GAP).

The store is a folder of bare git repositories, one *entry* per repository (``<root>/<name>.git``).
Workers push their result branches into an entry instead of to the forge, so they need no forge
token; the Bridge later promotes a result branch to the forge with :meth:`CodeStore.push_branch`.

What keeps the store safe:

* every entry has a ``pre-receive`` hook that accepts only new or fast-forward updates of
  ``refs/heads/<branch_prefix>/…`` and refuses every delete, plus ``receive.denyDeletes`` and
  ``receive.denyNonFastForwards``;
* the base branch is refreshed with one exact refspec (:meth:`CodeStore.refresh_base`), never with
  ``--mirror``, ``--prune`` or a wildcard, because result branches exist only here;
* a forge token reaches git only through an askpass helper, as ``TORCA_GIT_TOKEN`` in the
  environment of the one git process that needs it.

This module reads no configuration: the caller passes the root folder, entry names, URLs and tokens.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import logging
import os
import re
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from torca.config.secrets import SecretValue
from torca.host.process import ProcessHost, ProcessResult
from torca.plugins import Landed, MergeCheck
from torca.redact import get_redactor

__all__ = [
    "ASKPASS_NAME",
    "LOCAL_TIMEOUT_S",
    "MARKER_NAME",
    "MERGE_TREE_GIT",
    "NETWORK_TIMEOUT_S",
    "CodeStore",
    "CodeStoreError",
    "EntryInfo",
    "clone_url",
]

_log = logging.getLogger(__name__)

LOCAL_TIMEOUT_S = 60.0
"""Timeout of a git command that stays on this machine."""

NETWORK_TIMEOUT_S = 600.0
"""Timeout of a fetch or push."""

MARKER_NAME = "torca-entry.json"
"""File in each entry that records the installation, the name and the branch prefix."""

MERGE_TREE_GIT = (2, 38)
"""The oldest git whose ``merge-tree --write-tree`` :meth:`CodeStore.merge_check` uses."""

ASKPASS_NAME = ".torca-askpass.sh"
"""``GIT_ASKPASS`` helper in the store root. It holds no secret."""

_LOG_NAME = ".torca-git.log"
_FETCH_LOCK = ".{name}.fetch.lock"
"""Lock file in the store root that serialises the fetches into one entry: the Bridge's landing
step and a ``torca review --merged`` may refresh the same base branch at the same moment, and
git refuses the second ref update (``cannot lock ref``)."""
_TOKEN_VAR = "TORCA_GIT_TOKEN"  # noqa: S105 - the variable name, not a token

_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
# A branch prefix is one or more name-like path components; it is quoted into the hook script, so
# it may hold nothing the shell would interpret.
_PREFIX = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*(?:/[A-Za-z0-9][A-Za-z0-9._-]*)*$")
# Branch names: what git accepts (checked again by ``git check-ref-format``), minus a leading dash
# so that a name is never read as an option.
_BRANCH_BAD = re.compile(r"(^[-/.])|\.\.|//|@\{|[\x00-\x20\x7f~^:?*\[\\]|(\.lock|/|\.)$")

# Variables of the Bridge user's environment that would point git at another repository, inject
# configuration or answer credential prompts. Everything else (HOME, SSH agent, GIT_SSH_COMMAND) is
# the user's own git set-up and is kept.
_DROPPED_ENV = frozenset(
    {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
        "GIT_CONFIG",
        "GIT_CONFIG_PARAMETERS",
        "GIT_CONFIG_COUNT",
        "GIT_ASKPASS",
        "SSH_ASKPASS",
        _TOKEN_VAR,
    }
)

_ASKPASS_SCRIPT = f"""#!/bin/sh
# torca GIT_ASKPASS helper for torca repos. It holds no secret: the token is in the environment of
# the git process that runs it, and only there.
case "$1" in
  Username*|username*) printf '%s\\n' x-access-token ;;
  *) printf '%s\\n' "${_TOKEN_VAR}" ;;
esac
"""

_HOOK_TEMPLATE = """#!/bin/sh
# torca repos pre-receive hook, written by torca (rewritten on every ensure_entry; do not edit).
# Accepts only updates of refs/heads/{prefix}/... and refuses every delete. Fast-forward only is
# enforced by receive.denyNonFastForwards.
prefix='refs/heads/{prefix}/'
status=0
while read -r old new ref; do
  case "$new" in
    *[!0]*) ;;
    *) echo "torca: refusing to delete $ref: result branches are never deleted" >&2
       status=1; continue ;;
  esac
  case "$ref" in
    "$prefix"?*) ;;
    *) echo "torca: refusing $ref: only branches under $prefix may be pushed" >&2
       status=1 ;;
  esac
done
exit $status
"""


LANDED_MAX_PATHS = 200
"""A result that changed more files than this is not compared file by file."""


class CodeStoreError(Exception):
    """A code store operation failed. The message is redacted."""


@dataclass(frozen=True)
class EntryInfo:
    """One entry of the store, as :meth:`CodeStore.list_entries` reports it.

    ``origin`` is None when the entry has no ``remote.origin.url``; ``marker`` is the content of
    ``torca-entry.json`` (empty when the file is missing or unreadable).
    """

    name: str
    path: Path
    origin: str | None
    marker: Mapping[str, Any]


def clone_url(path: Path, ssh_host: str | None) -> str:
    """The URL a worker uses to reach the entry at ``path``.

    ``ssh://<ssh_host><absolute path>`` when ``ssh_host`` is set (it may carry ``user@`` and
    ``:port``), else ``file://<absolute path>``.
    """
    absolute = Path(os.path.abspath(path)).as_posix()
    if ssh_host:
        return f"ssh://{ssh_host}{absolute}"
    return f"file://{absolute}"


def _error(message: str) -> CodeStoreError:
    return CodeStoreError(get_redactor().redact(message))


def _check_branch(branch: str, what: str = "branch") -> None:
    if not branch or _BRANCH_BAD.search(branch):
        raise _error(f"invalid {what} name {branch!r}")


def _secret(token: SecretValue | None) -> str | None:
    if token is None:
        return None
    value = token.get_secret_value()
    return value or None


def _has_credential(url: str) -> bool:
    with contextlib.suppress(ValueError):
        return urlsplit(url).password is not None
    return True


class CodeStore:
    """The bare repositories under ``root`` (one per entry), for installation ``installation``.

    Every git command is ``git --git-dir=<entry> …`` with ``GIT_TERMINAL_PROMPT=0`` and a timeout,
    run through ``process_host``; its output goes, redacted, to ``<root>/.torca-git.log``.
    """

    def __init__(
        self, root: Path, *, installation: str, process_host: ProcessHost | None = None
    ) -> None:
        self.root = Path(os.path.abspath(root))
        self.installation = installation
        self.process_host = process_host or ProcessHost()
        self._git_version: tuple[int, ...] | None = None

    # -------------------------------------------------------------------------------- read helpers

    def entry_path(self, name: str) -> Path:
        """``<root>/<name>.git``. Raises :class:`CodeStoreError` for an invalid name."""
        if not _NAME.fullmatch(name) or ".." in name:
            raise _error(f"invalid entry name {name!r}")
        return self.root / f"{name}.git"

    def exists(self, name: str) -> bool:
        """True if the entry is a bare repository."""
        path = self.entry_path(name)
        return (path / "HEAD").is_file() and (path / "objects").is_dir()

    def list_entries(self) -> list[EntryInfo]:
        """Every entry under the root, sorted by name."""
        if not self.root.is_dir():
            return []
        entries: list[EntryInfo] = []
        for path in sorted(self.root.glob("*.git")):
            name = path.name[: -len(".git")]
            if not _NAME.fullmatch(name) or ".." in name or not self.exists(name):
                continue
            entries.append(
                EntryInfo(
                    name=name, path=path, origin=self._origin(name), marker=self._marker(path)
                )
            )
        return entries

    def result_branches(self, name: str, prefix: str) -> dict[str, str]:
        """Branches under ``<prefix>/`` in the entry, mapped to their commits."""
        self._check_prefix(prefix)
        out = self._stdout(
            name, "for-each-ref", "--format=%(objectname) %(refname)", f"refs/heads/{prefix}/"
        )
        branches: dict[str, str] = {}
        for line in out.splitlines():
            sha, _, ref = line.partition(" ")
            if ref.startswith("refs/heads/"):
                branches[ref[len("refs/heads/") :]] = sha
        return branches

    def has_branch(self, name: str, ref: str) -> bool:
        """True if the entry has the branch ``ref`` (a branch name or a ``refs/heads/`` ref)."""
        return self._commit(name, self._full_ref(ref)) is not None

    def behind(self, name: str, branch: str, base: str) -> int:
        """Number of commits on ``base`` that are not on ``branch``."""
        out = self._stdout(
            name, "rev-list", "--count", f"{self._full_ref(branch)}..{self._full_ref(base)}", "--"
        )
        try:
            return int(out.strip())
        except ValueError:
            raise _error(f"unexpected rev-list output: {out.strip()[:200]!r}") from None

    def is_merged(self, name: str, branch: str, base: str) -> bool:
        """True if ``branch`` is an ancestor of ``base``, or if every commit of it has an equivalent
        change on ``base`` (``git cherry`` prints no ``+`` line; this catches squash and rebase
        merges of single commits)."""
        branch_ref, base_ref = self._full_ref(branch), self._full_ref(base)
        for ref in (branch_ref, base_ref):
            if self._commit(name, ref) is None:
                raise _error(f"{ref} does not exist in entry {name!r}")
        result = self._git(name, "merge-base", "--is-ancestor", branch_ref, base_ref, check=False)
        if result.exit_code == 0:
            return True
        if result.exit_code != 1:
            raise self._failed("git merge-base", result)
        out = self._stdout(name, "cherry", base_ref, branch_ref)
        return not any(line.startswith("+") for line in out.splitlines())

    def commit(self, name: str, ref: str) -> str | None:
        """The commit of branch ``ref`` in the entry, or ``None`` when there is no such branch."""
        self._require(name)
        return self._commit(name, self._full_ref(ref))

    def git_version(self, name: str) -> tuple[int, ...]:
        """The version of the git that runs the entry's commands (asked once per instance)."""
        if self._git_version is None:
            out = self._stdout(name, "version")
            found = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", out)
            if found is None:
                raise _error(f"unexpected git version output: {out.strip()[:200]!r}")
            self._git_version = tuple(int(part) for part in found.groups() if part is not None)
        return self._git_version

    def merge_check(self, name: str, branch: str, base: str) -> MergeCheck:
        """Would ``branch`` merge cleanly into ``base``? Writes no ref and no work tree.

        ``git merge-tree --write-tree`` (exit 1 = conflict, the conflicted paths follow the tree
        id). Git older than :data:`MERGE_TREE_GIT` gives ``unknown``. A conflict with more paths
        than the captured output holds is reported without paths.
        """
        version = self.git_version(name)
        if version < MERGE_TREE_GIT:
            have = ".".join(map(str, version))
            need = ".".join(map(str, MERGE_TREE_GIT))
            return MergeCheck.unknown(f"git {have} is older than {need}: no merge check")
        branch_ref, base_ref = self._full_ref(branch), self._full_ref(base)
        for ref in (branch_ref, base_ref):
            if self._commit(name, ref) is None:
                raise _error(f"{ref} does not exist in entry {name!r}")
        result = self._git(
            name,
            "merge-tree",
            "--write-tree",
            "--name-only",
            "--no-messages",
            "-z",
            base_ref,
            branch_ref,
            check=False,
        )
        if result.exit_code == 0:
            return MergeCheck.clean()
        if result.exit_code != 1:
            raise self._failed("git merge-tree", result)
        if len(result.stdout_tail) >= self.process_host.tail_chars:
            return MergeCheck.conflict()
        _tree, *paths = result.stdout_tail.split("\0")
        return MergeCheck.conflict(sorted({path for path in paths if path}))

    def landed(self, name: str, branch: str, base: str) -> Landed:
        """Is the work of ``branch`` already in ``base``? Read only; proof or ``not_landed``.

        Proof is either that the head of ``branch`` is an ancestor of ``base`` (a merge, a
        fast-forward), or that every file ``branch`` changed since it left ``base`` is identical in
        ``base`` (a squash, a cherry-pick, a batch pull request). A file ``base`` changed again
        since is not identical, so such a result is ``not_landed``.
        """
        branch_ref, base_ref = self._full_ref(branch), self._full_ref(base)
        head = self._commit(name, branch_ref)
        tip = self._commit(name, base_ref)
        if head is None or tip is None:
            return Landed.unknown("the result branch or the base is not in the entry")
        if self._git(name, "merge-base", "--is-ancestor", head, tip, check=False).exit_code == 0:
            return Landed.yes(head, "the head of the result is in the base")
        fork = self._git(name, "merge-base", tip, head, check=False)
        if fork.exit_code != 0 or not fork.stdout_tail.strip():
            return Landed.unknown("the result and the base share no history")
        changed = self._git(
            name, "diff", "--name-only", "--no-renames", "-z", fork.stdout_tail.strip(), head
        )
        if len(changed.stdout_tail) >= self.process_host.tail_chars:
            return Landed.unknown("too many changed files to compare")
        paths = [p for p in changed.stdout_tail.split("\0") if p]
        if not paths:
            return Landed.unknown("the result changes no file")
        if len(paths) > LANDED_MAX_PATHS:
            return Landed.unknown(f"more than {LANDED_MAX_PATHS} changed files")
        specs = [f":(literal){path}" for path in paths]
        same = self._git(name, "diff", "--quiet", head, tip, "--", *specs, check=False)
        if same.exit_code == 1:
            return Landed.no("a changed file differs in the base")
        if same.exit_code != 0:
            raise self._failed("git diff", same)
        last = self._git(name, "log", "-1", "--format=%H", tip, "--", *specs, check=False)
        ref = last.stdout_tail.strip() if last.exit_code == 0 else ""
        return Landed.yes(ref or tip, f"all {len(paths)} changed file(s) are identical in the base")

    def diff_stat(self, name: str, branch: str, base: str) -> str:
        """``git diff --stat`` of what ``branch`` changed since it left ``base``
        (``base...branch``)."""
        return self._stdout(
            name,
            "diff",
            "--stat",
            "--no-color",
            "--no-ext-diff",
            f"{self._full_ref(base)}...{self._full_ref(branch)}",
            "--",
        )

    # ------------------------------------------------------------------------------------ entries

    def ensure_entry(self, name: str, origin: str, *, branch_prefix: str = "torca") -> Path:
        """Create or update the entry ``name`` for the repository at ``origin``. Idempotent.

        Creates the bare repository if missing, sets ``remote.origin.url`` (logging a change),
        sets the receive settings, rewrites the ``pre-receive`` hook and ``torca-entry.json``.
        """
        path = self.entry_path(name)
        self._check_prefix(branch_prefix)
        if _has_credential(origin):
            raise _error(f"the origin URL of entry {name!r} carries a credential")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not self.exists(name):
            self._git(name, "init", "--bare", "--quiet")
            _log.info("torca repos: created entry %s at %s", name, path)

        current = self._origin(name)
        if current is None:
            self._git(name, "config", "remote.origin.url", origin)
        elif current != origin:
            self._git(name, "config", "remote.origin.url", origin)
            _log.info(
                "torca repos: origin of entry %s changed from %s to %s",
                name,
                get_redactor().redact(current),
                get_redactor().redact(origin),
            )
        hooks = path / "hooks"
        for key, value in (
            ("receive.denyDeletes", "true"),
            ("receive.denyNonFastForwards", "true"),
            ("core.logAllRefUpdates", "true"),
            # A global core.hooksPath of the Bridge user would otherwise bypass the hook.
            ("core.hooksPath", str(hooks)),
        ):
            self._git(name, "config", key, value)

        hooks.mkdir(exist_ok=True)
        hook = hooks / "pre-receive"
        self._write_atomic(hook, _HOOK_TEMPLATE.format(prefix=branch_prefix), 0o755)
        marker = {"installation": self.installation, "name": name, "branch_prefix": branch_prefix}
        self._write_atomic(path / MARKER_NAME, json.dumps(marker, indent=2) + "\n", 0o644)
        return path

    def refresh_base(self, name: str, base_branch: str, token: SecretValue | None = None) -> str:
        """Fetch ``base_branch`` from origin into the entry and return its new commit.

        Fetches exactly ``+refs/heads/<base>:refs/heads/<base>`` with ``--no-prune --no-tags``:
        no other ref of the entry is touched or removed. The entry's ``HEAD`` points at the base
        branch afterwards, so that a clone checks it out.
        """
        _check_branch(base_branch, "base branch")
        self._require(name)
        prefix = self._marker(self.entry_path(name)).get("branch_prefix")
        if isinstance(prefix, str) and (
            base_branch == prefix or base_branch.startswith(f"{prefix}/")
        ):
            raise _error(f"base branch {base_branch!r} is inside the result prefix {prefix!r}")
        ref = f"refs/heads/{base_branch}"
        with self._fetch_lock(name):
            self._git(
                name,
                "fetch",
                "--no-prune",
                "--no-tags",
                "--no-recurse-submodules",
                "--quiet",
                "origin",
                f"+{ref}:{ref}",
                token=token,
                network=True,
            )
            self._git(name, "symbolic-ref", "HEAD", ref)
            sha = self._commit(name, ref)
        if sha is None:
            raise _error(f"{ref} is missing in entry {name!r} after the fetch")
        return sha

    def push_branch(
        self,
        name: str,
        url: str,
        branch: str,
        token: SecretValue | None,
        *,
        branch_prefix: str = "torca",
    ) -> str:
        """Push exactly ``refs/heads/<branch>:refs/heads/<branch>`` from the entry to ``url``.

        No force, no other ref, no tags. Refuses a branch outside ``<branch_prefix>/`` or missing in
        the entry, and a URL that carries a credential. Returns the pushed commit.
        """
        self._check_prefix(branch_prefix)
        _check_branch(branch)
        if not branch.startswith(f"{branch_prefix}/"):
            raise _error(f"branch {branch!r} is outside the result prefix {branch_prefix!r}/")
        if _has_credential(url):
            raise _error("the push URL carries a credential; pass the token instead")
        self._require(name)
        ref = f"refs/heads/{branch}"
        sha = self._commit(name, ref)
        if sha is None:
            raise _error(f"{ref} does not exist in entry {name!r}")
        self._git(
            name,
            "push",
            "--porcelain",
            "--no-follow-tags",
            "--no-verify",
            url,
            f"{ref}:{ref}",
            token=token,
            network=True,
        )
        return sha

    # ------------------------------------------------------------------------------------ internal

    def _require(self, name: str) -> None:
        if not self.exists(name):
            raise _error(f"no entry {name!r} in the code store")

    @staticmethod
    def _check_prefix(prefix: str) -> None:
        if not _PREFIX.fullmatch(prefix) or ".." in prefix or prefix.endswith(".lock"):
            raise _error(f"invalid branch prefix {prefix!r}")

    @staticmethod
    def _full_ref(ref: str) -> str:
        if ref.startswith("refs/heads/"):
            _check_branch(ref[len("refs/heads/") :])
            return ref
        _check_branch(ref)
        return f"refs/heads/{ref}"

    def _origin(self, name: str) -> str | None:
        result = self._git(name, "config", "--get", "remote.origin.url", check=False)
        if result.exit_code == 0:
            return result.stdout_tail.strip() or None
        if result.exit_code == 1:  # the key is not set
            return None
        raise self._failed("git config", result)

    @staticmethod
    def _marker(path: Path) -> Mapping[str, Any]:
        try:
            data = json.loads((path / MARKER_NAME).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def _commit(self, name: str, ref: str) -> str | None:
        result = self._git(
            name, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}", check=False
        )
        sha = result.stdout_tail.strip()
        return sha if result.exit_code == 0 and sha else None

    def _stdout(self, name: str, *args: str) -> str:
        self._require(name)
        result = self._git(name, *args)
        if len(result.stdout_tail) >= self.process_host.tail_chars:
            raise _error(f"output of git {args[0]} is too long for entry {name!r}")
        return result.stdout_tail

    @contextlib.contextmanager
    def _fetch_lock(self, name: str) -> Iterator[None]:
        """Hold the entry's fetch lock (an ``flock``: a crashed process frees it). A second
        caller waits for the first fetch, at most its network timeout."""
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with open(self.root / _FETCH_LOCK.format(name=name), "a+b") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _write_atomic(self, path: Path, content: str, mode: int) -> None:
        fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(content)
            os.chmod(tmp, mode)
            os.replace(tmp, path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise

    def _askpass(self) -> Path:
        path = self.root / ASKPASS_NAME
        try:
            current = path.read_text(encoding="utf-8")
        except OSError:
            current = None
        if current != _ASKPASS_SCRIPT or (path.stat().st_mode & 0o777) != 0o700:
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
            self._write_atomic(path, _ASKPASS_SCRIPT, 0o700)
        return path

    def _env(self, token: str | None) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if k not in _DROPPED_ENV}
        env["GIT_TERMINAL_PROMPT"] = "0"
        if token is not None:
            env["GIT_ASKPASS"] = str(self._askpass())
            env[_TOKEN_VAR] = token
        return env

    def _failed(self, what: str, result: ProcessResult) -> CodeStoreError:
        detail = result.stderr_tail.strip()[-2000:]
        return _error(f"{what} failed (exit {result.exit_code}): {detail}")

    def _git(
        self,
        name: str,
        *args: str,
        token: SecretValue | None = None,
        network: bool = False,
        check: bool = True,
    ) -> ProcessResult:
        """Run ``git --git-dir=<entry> <args>``; raise :class:`CodeStoreError` on failure when
        ``check``."""
        entry = self.entry_path(name)
        value = _secret(token)
        argv = ["git", f"--git-dir={entry}"]
        if value is not None:
            get_redactor().register(value)
            # No stored credential may be used, and none may be stored.
            argv += ["-c", "credential.helper="]
        argv += list(args)
        timeout_s = NETWORK_TIMEOUT_S if network else LOCAL_TIMEOUT_S
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            result = self.process_host.run(
                argv,
                timeout_s=timeout_s,
                log_path=self.root / _LOG_NAME,
                env=self._env(value),
                cwd=self.root,
            )
        except OSError as e:
            raise _error(f"could not run git: {e}") from e
        if result.timed_out:
            raise _error(f"git {args[0]} timed out after {timeout_s:g} s")
        if check and result.exit_code != 0:
            raise self._failed(f"git {args[0]}", result)
        return result
