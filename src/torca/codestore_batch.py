"""torca repos: build a batch integration branch in an entry (``docs/removed-repos.md``).

A batch is several result branches merged, in a given order, on top of the base branch, so that they
reach the forge as one pull request. :func:`build_batch` does the git part on the Bridge, in the
bare entry:

* the merges run in a temporary worktree (``git worktree add --detach``) under
  ``<entry>/torca-tmp/``, which is removed again whatever happens;
* the base branch and the result branches are only read; the one ref that is written is
  ``refs/heads/<prefix>/batch/<name>``, with a compare-and-swap ``git update-ref``, and only when
  every merge succeeded and the merged tree differs from the one the ref already points at;
* the merge commits are made as ``torca <torca@localhost>``; the Bridge user's global git
  configuration is not read (``GIT_CONFIG_GLOBAL=/dev/null``).

The batch train (``docs/gate.md``) also reads the commit identities of a result
(:func:`commit_emails`) and lands a tested candidate with :func:`push_base`: a fast-forward push of
the base branch to the forge, never forced.

This module reads no torca configuration: the caller passes the entry, the base branch, the batch
name and the ``(ticket id, result branch)`` pairs.
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from torca.codestore import LOCAL_TIMEOUT_S, CodeStore, CodeStoreError, _has_credential
from torca.config.secrets import SecretValue
from torca.host.process import ProcessResult
from torca.redact import get_redactor

__all__ = [
    "BATCH_NAME",
    "TMP_DIR_NAME",
    "BatchResult",
    "batch_branch",
    "build_batch",
    "commit_emails",
    "push_base",
]

BATCH_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
"""What a batch name may look like."""

TMP_DIR_NAME = "torca-tmp"
"""Folder inside an entry that holds the temporary worktrees of batch builds."""

_IDENTITY = ("torca", "torca@localhost")


@dataclass(frozen=True)
class BatchResult:
    """What :func:`build_batch` did.

    On success ``ok`` is True, ``branch`` is the batch branch and ``commit`` the commit it points
    at; ``changed`` is False when the rebuilt tree equals the one already there (the ref was left
    alone). On a conflict ``ok`` is False, ``conflict_ticket`` is the ticket whose branch did not
    merge and ``files`` the conflicting paths; no ref was written.
    """

    ok: bool
    branch: str | None = None
    commit: str | None = None
    changed: bool = False
    conflict_ticket: int | None = None
    files: list[str] = field(default_factory=list)


def _error(message: str) -> CodeStoreError:
    return CodeStoreError(get_redactor().redact(message))


def batch_branch(prefix: str, name: str) -> str:
    """``<prefix>/batch/<name>``. Raises :class:`CodeStoreError` for an invalid name."""
    if not BATCH_NAME.fullmatch(name) or name.endswith(".lock") or ".." in name:
        raise _error(f"invalid batch name {name!r}")
    return f"{prefix}/batch/{name}"


class _Git:
    """Git commands for one entry, through the :class:`CodeStore` process host and environment,
    with the batch identity and without the Bridge user's global configuration."""

    def __init__(self, entry: Path) -> None:
        self.entry = Path(entry).absolute()
        if not self.entry.name.endswith(".git"):
            raise _error(f"{self.entry} is not a torca repos entry (no .git suffix)")
        self.name = self.entry.name[: -len(".git")]
        self.store = CodeStore(self.entry.parent, installation="")
        if self.store.entry_path(self.name) != self.entry or not self.store.exists(self.name):
            raise _error(f"{self.entry} is not a torca repos entry")

    def run(self, *args: str, cwd: Path | None = None, check: bool = True) -> ProcessResult:
        """``git --git-dir=<entry> <args>``, or ``git <args>`` in the worktree ``cwd``."""
        argv = ["git"]
        if cwd is None:
            argv.append(f"--git-dir={self.entry}")
        name, email = _IDENTITY
        argv += ["-c", f"user.name={name}", "-c", f"user.email={email}"]
        argv += ["-c", "commit.gpgsign=false", *args]
        env = self.store._env(None)
        env["GIT_CONFIG_GLOBAL"] = "/dev/null"
        # These would win over user.name and user.email.
        for who in ("AUTHOR", "COMMITTER"):
            env[f"GIT_{who}_NAME"] = name
            env[f"GIT_{who}_EMAIL"] = email
        try:
            result = self.store.process_host.run(
                argv,
                timeout_s=LOCAL_TIMEOUT_S,
                log_path=self.store.root / ".torca-git.log",
                env=env,
                cwd=cwd or self.store.root,
            )
        except OSError as e:
            raise _error(f"could not run git: {e}") from e
        if result.timed_out:
            raise _error(f"git {args[0]} timed out after {LOCAL_TIMEOUT_S:g} s")
        if check and result.exit_code != 0:
            raise self.failed(f"git {args[0]}", result)
        return result

    @staticmethod
    def failed(what: str, result: ProcessResult) -> CodeStoreError:
        detail = result.stderr_tail.strip()[-2000:]
        return _error(f"{what} failed (exit {result.exit_code}): {detail}")

    def commit(self, ref: str) -> str | None:
        result = self.run("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}", check=False)
        sha = result.stdout_tail.strip()
        return sha if result.exit_code == 0 and sha else None

    def tree(self, rev: str) -> str:
        return self.run("rev-parse", "--verify", f"{rev}^{{tree}}").stdout_tail.strip()

    def prefix(self) -> str:
        prefix = self.store._marker(self.entry).get("branch_prefix")
        if not isinstance(prefix, str):
            raise _error(f"entry {self.name!r} records no branch prefix in its marker")
        self.store._check_prefix(prefix)
        return prefix


def build_batch(
    entry: Path, base: str, name: str, branches: Sequence[tuple[int, str]]
) -> BatchResult:
    """Merge ``branches`` (``(ticket id, result branch)``, in order) onto ``base`` in ``entry`` and
    point ``refs/heads/<prefix>/batch/<name>`` at the result.

    Each branch is merged with ``git merge --no-ff -m "torca: ticket <id>"``. On the first conflict
    the merge is aborted and a :class:`BatchResult` with ``ok=False`` names the ticket and the
    conflicting files; no ref is written. Raises :class:`CodeStoreError` for an invalid name, a
    branch outside the entry's result prefix, a missing branch, a merge that fails without a
    conflict, or a batch ref that moved while it was being built.
    """
    git = _Git(entry)
    prefix = git.prefix()
    target = batch_branch(prefix, name)
    base_ref = CodeStore._full_ref(base)
    if base_ref.startswith(f"refs/heads/{prefix}/"):
        raise _error(f"base branch {base!r} is inside the result prefix {prefix!r}")
    if not branches:
        raise _error("a batch needs at least one result branch")

    merges: list[tuple[int, str]] = []
    seen: set[str] = set()
    for ticket, branch in branches:
        ref = CodeStore._full_ref(branch)
        short = ref[len("refs/heads/") :]
        if not short.startswith(f"{prefix}/") or short.startswith(f"{prefix}/batch/"):
            raise _error(f"branch {branch!r} is not a result branch under {prefix!r}/")
        if ref in seen:
            raise _error(f"branch {branch!r} is listed twice")
        seen.add(ref)
        sha = git.commit(ref)
        if sha is None:
            raise _error(f"{ref} does not exist in entry {git.name!r}")
        merges.append((ticket, sha))
    base_sha = git.commit(base_ref)
    if base_sha is None:
        raise _error(f"{base_ref} does not exist in entry {git.name!r}")
    target_ref = f"refs/heads/{target}"
    old = git.commit(target_ref)

    tmp_root = git.entry / TMP_DIR_NAME
    tmp_root.mkdir(mode=0o700, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="batch-", dir=tmp_root))
    try:
        git.run("worktree", "add", "--quiet", "--detach", str(work), base_sha)
        for ticket, sha in merges:
            result = git.run(
                "merge", "--no-ff", "--no-edit", "-m", f"torca: ticket {ticket}", sha,
                cwd=work, check=False,
            )  # fmt: skip
            if result.exit_code == 0:
                continue
            files = git.run("diff", "--name-only", "--diff-filter=U", cwd=work).stdout_tail
            conflicted = [line for line in files.splitlines() if line]
            git.run("merge", "--abort", cwd=work, check=False)
            if not conflicted:
                raise git.failed(f"git merge of ticket {ticket}", result)
            return BatchResult(ok=False, conflict_ticket=ticket, files=conflicted)
        new = git.run("rev-parse", "--verify", "HEAD", cwd=work).stdout_tail.strip()
    finally:
        git.run("worktree", "remove", "--force", str(work), check=False)
        shutil.rmtree(work, ignore_errors=True)
        git.run("worktree", "prune", check=False)

    if old is not None and git.tree(old) == git.tree(new):
        return BatchResult(ok=True, branch=target, commit=old, changed=False)
    # Compare-and-swap: an empty old value means "the ref must not exist yet".
    git.run("update-ref", "-m", f"torca: batch {name}", target_ref, new, old or "")
    return BatchResult(ok=True, branch=target, commit=new, changed=True)


def commit_emails(entry: Path, head: str, base: str) -> list[tuple[str, str, str]]:
    """``(sha, author e-mail, committer e-mail)`` of each commit of ``head`` that ``base`` does not
    have (``.mailmap`` ignored), as the batch train's identity guard reads them."""
    git = _Git(entry)
    for rev in (head, base):
        if git.commit(rev) is None:
            raise _error(f"{rev!r} is not a commit in entry {git.name!r}")
    tmp_root = git.entry / TMP_DIR_NAME
    tmp_root.mkdir(mode=0o700, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix="idents-", dir=tmp_root)
    os.close(fd)
    try:
        git.run(
            "log", "--no-mailmap", "-z", "--format=%H%x00%ae%x00%ce", f"--output={name}",
            head, "--not", base,
        )  # fmt: skip
        fields = Path(name).read_bytes().decode("utf-8", "replace").split("\0")
    finally:
        Path(name).unlink(missing_ok=True)
    fields = [f.strip() for f in fields]
    return [
        (sha, author, committer)
        for sha, author, committer in zip(fields[0::3], fields[1::3], fields[2::3], strict=False)
        if sha
    ]


_NOT_FAST_FORWARD = ("non-fast-forward", "fetch first", "[rejected]", "stale info")


def push_base(
    entry: Path, url: str, base: str, commit: str, token: SecretValue | None = None
) -> bool:
    """Fast-forward the branch ``base`` at ``url`` to ``commit`` of ``entry`` (never force), then
    point the entry's own ``base`` at it.

    Returns False when the forge refused the push because it is not a fast-forward (the base
    moved). Raises :class:`CodeStoreError` for any other failure, a URL that carries a credential,
    a base inside the entry's result prefix, or a commit the entry does not have.
    """
    git = _Git(entry)
    prefix = git.prefix()
    base_ref = CodeStore._full_ref(base)
    if base_ref.startswith(f"refs/heads/{prefix}/"):
        raise _error(f"base branch {base!r} is inside the result prefix {prefix!r}")
    if _has_credential(url):
        raise _error("the push URL carries a credential; pass the token instead")
    sha = git.commit(commit)
    if sha is None:
        raise _error(f"{commit!r} is not a commit in entry {git.name!r}")
    result = git.store._git(
        git.name, "push", "--porcelain", "--no-follow-tags", "--no-verify", url,
        f"{sha}:{base_ref}", token=token, network=True, check=False,
    )  # fmt: skip
    if result.exit_code != 0:
        text = f"{result.stdout_tail}\n{result.stderr_tail}"
        if any(mark in text for mark in _NOT_FAST_FORWARD):
            return False
        raise git.failed("git push of the base", result)
    old = git.commit(base_ref)
    git.run("update-ref", "-m", "torca: batch landed", base_ref, sha, old or "", check=False)
    return True
