"""The ``merge`` runner (``docs/landing.md``): merge the moved base branch into a result branch.

No agent, no quota. The job is an ordinary one on the result branch (``repo.start_ref`` and
``publish.push_to`` both name it), so the worker's clone, verify and publisher do the rest. The
runner:

1. reads the base branch from ``options.base``, else from the job's ``repo.base_branch`` (the
   JobSpec kept in the workspace's ``meta.json``);
2. ``git fetch origin <base>`` through the clone's remote (best effort: the fresh clone already has
   ``origin/<base>``, and the runner's git has no token), then
   ``git merge --no-edit origin/<base>`` with ``merge.conflictStyle=diff3``;
3. resolves the conflicts it may: a file that matches an ``options.keep_both`` entry (the project's
   ``[projects.<p>.landing] keep_both``) and whose every conflict block is purely additive (the
   diff3 base section is empty) gets the base side first, then ours. In ``*.py``, ``*.toml`` and
   ``*.json`` a non-blank line of ours that the base side already added is dropped; in every other
   file nothing is dropped;
4. commits the merge. Any other conflict aborts the merge: outcome ``task_failed`` with the detail
   ``merge_conflict: <paths>``.

A clean merge or a resolved one is ``success``; the job's verify then runs as for any result. With
``options.empty_commit`` a merge that changed nothing makes an empty commit instead, so the job
still verifies and publishes: the batch train tests a candidate this way (``docs/gate.md``). The
result is always a merge commit (or a fast-forward) on top of the old head: nothing is rewritten,
so the publisher's fast-forward push to ``push_to`` never needs force.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Mapping, Sequence
from pathlib import PurePosixPath
from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from torca.contracts.base import DETAIL_MAX_BYTES, truncate_utf8
from torca.contracts.cause import CONFLICT_PREFIX, Cause
from torca.host.process import ProcessResult, scrub_env
from torca.landing import paths_overlap
from torca.plugins import (
    CredentialPlan,
    Outcome,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    Usage,
)

__all__ = [
    "CONFLICT_PREFIX",
    "DEDUP_SUFFIXES",
    "MergeOptions",
    "MergeRunner",
    "resolve_additive",
]

# CONFLICT_PREFIX: the start of the detail of a merge this runner could not resolve, kept for
# older Bridges. The landing step reads RunnerResult.cause and cause_paths instead.

DEDUP_SUFFIXES = frozenset({".py", ".toml", ".json"})
"""Files whose resolved blocks lose exact duplicate lines; never prose."""

GIT_LOG = "merge.log"
_GIT_CONFIG = ("credential.helper=", "core.hooksPath=/dev/null", "merge.conflictStyle=diff3")
_MIN_STEP_S = 1.0


class MergeOptions(BaseModel):
    """The runner's options (the job's ``runner.options``); other keys are ignored."""

    model_config = ConfigDict(extra="ignore")

    base: str | None = Field(default=None, min_length=1)
    """The branch to merge in; default the job's ``repo.base_branch``."""
    keep_both: list[str] = Field(default_factory=list)
    """Globs of files whose additive conflicts keep both sides (``LandingConfig.keep_both``)."""
    empty_commit: bool = False
    """When the merge changed nothing, make an empty commit so that the job's verify runs and the
    job publishes: the batch train's test job (``docs/gate.md``)."""


class _Failed(Exception):
    def __init__(
        self,
        outcome: Outcome,
        detail: str,
        error_kind: str,
        cause: Cause | None = None,
        cause_paths: list[str] | None = None,
    ) -> None:
        super().__init__(detail)
        self.outcome, self.detail, self.error_kind = outcome, detail, error_kind
        self.cause, self.cause_paths = cause, list(cause_paths or [])


# ---------------------------------------------------------------------------------- resolution


def _marker(line: str, mark: str) -> bool:
    body = line.rstrip("\r\n")
    return body == mark or body.startswith(mark + " ")


def resolve_additive(text: str, *, dedup: bool) -> str | None:
    """``text`` with every diff3 conflict block replaced by its base side, then ours.

    ``None`` when a block is not purely additive (its base section holds a line) or the markers
    are not diff3's. With ``dedup``, a non-blank line of ours that equals a line of the base side
    of the same block is dropped.
    """
    out: list[str] = []
    ours: list[str] = []
    theirs: list[str] = []
    state = "text"
    blocks = 0
    for line in text.splitlines(keepends=True):
        if state == "text":
            if _marker(line, "<<<<<<<"):
                state, ours, theirs = "ours", [], []
            else:
                out.append(line)
        elif state == "ours":
            if _marker(line, "|||||||"):
                state = "base"
            elif _marker(line, "=======") or _marker(line, "<<<<<<<"):
                return None  # not diff3 style, or nested markers
            else:
                ours.append(line)
        elif state == "base":
            if _marker(line, "======="):
                state = "theirs"
            else:
                return None  # the base had a line here: both sides changed it
        elif _marker(line, ">>>>>>>"):
            seen = {t.rstrip("\r\n") for t in theirs} if dedup else set()
            kept = [o for o in ours if not o.strip() or o.rstrip("\r\n") not in seen]
            block = theirs + kept
            if block and out and not out[-1].endswith("\n"):
                return None  # cannot happen with git's markers; refuse rather than join lines
            if block and not block[-1].endswith(("\n", "\r")):
                block[-1] += "\n"
            out.extend(block)
            state = "text"
            blocks += 1
        elif _marker(line, "<<<<<<<") or _marker(line, "|||||||"):
            return None
        else:
            theirs.append(line)
    if state != "text" or blocks == 0:
        return None
    return "".join(out)


# --------------------------------------------------------------------------------------- runner


class MergeRunner:
    """Merges the job's base branch into the result branch it was started on; no agent."""

    PLUGIN_NAME: ClassVar[str] = "merge"
    provider: ClassVar[str] = "merge"

    def __init__(
        self,
        name: str = "merge",
        *,
        environ: Mapping[str, str] | None = None,
        pass_env: Sequence[str] = (),
    ) -> None:
        self.name = name
        self._environ = os.environ if environ is None else environ
        self._pass_env = tuple(pass_env)

    def probe(self) -> RunnerProbe:
        """Always available and authenticated: it needs only git, which every worker has."""
        return RunnerProbe(available=True, authenticated=True, detail="git merge, no agent")

    def credentials(self) -> CredentialPlan:
        """Nothing: no agent login."""
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        """Merge, resolve what is additive in ``keep_both`` files, commit; see the module doc."""
        try:
            opts = MergeOptions.model_validate(req.options)
        except ValidationError as exc:
            return _result(Outcome.TASK_FAILED, f"invalid merge options: {exc}", "invalid_options")
        base = opts.base or _spec_base(req)
        if not base:
            return _result(Outcome.TASK_FAILED, "no base branch to merge", "invalid_options")
        git = _Git(req, ctx, self._env(req))
        try:
            if not opts.empty_commit:
                return self._merge(git, base, opts.keep_both)
            before = git.run("rev-parse", "HEAD").stdout_tail.strip()
            result = self._merge(git, base, opts.keep_both)
            after = git.run("rev-parse", "HEAD").stdout_tail.strip()
            if result.outcome is Outcome.SUCCESS and before == after:
                git.run(
                    "commit", "--quiet", "--allow-empty", "--no-verify", "--no-gpg-sign",
                    "-m", "torca: batch test",
                )  # fmt: skip
                return _result(Outcome.SUCCESS, "nothing to merge; testing the candidate", None)
            return result
        except _Failed as exc:
            return _result(exc.outcome, exc.detail, exc.error_kind, exc.cause, exc.cause_paths)

    def _merge(self, git: _Git, base: str, keep_both: list[str]) -> RunnerResult:
        fetched = git.run("fetch", "--quiet", "--no-tags", "origin", base, check=False)
        ref = f"refs/remotes/origin/{base}"
        if git.run("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}", check=False).exit_code:
            raise _Failed(Outcome.TASK_FAILED, f"base branch {base!r} not found", "no_base")
        note = "" if fetched.exit_code == 0 else " (fetch failed; used the clone's copy)"
        merged = git.run("merge", "--no-edit", "--no-verify", "--no-gpg-sign", ref, check=False)
        if merged.exit_code == 0:
            return _result(Outcome.SUCCESS, f"merged origin/{base} cleanly{note}", None)

        conflicted = git.paths("diff", "--name-only", "-z", "--diff-filter=U")
        if not conflicted:  # the merge failed for another reason (dirty tree, unrelated history)
            git.run("merge", "--abort", check=False)
            tail = (merged.stderr_tail or merged.stdout_tail).strip()[-500:]
            raise _Failed(Outcome.TASK_FAILED, f"git merge failed: {tail}", "merge_failed")
        unresolved = [p for p in conflicted if not self._resolve(git, p, keep_both)]
        if unresolved:
            git.run("merge", "--abort", check=False)
            detail = truncate_utf8(CONFLICT_PREFIX + ", ".join(unresolved), DETAIL_MAX_BYTES)
            raise _Failed(
                Outcome.TASK_FAILED, detail, "merge_conflict", Cause.MERGE_CONFLICT, unresolved
            )
        git.run("add", "--", *conflicted)
        git.run("commit", "--quiet", "--no-edit", "--no-verify", "--no-gpg-sign")
        return _result(
            Outcome.SUCCESS,
            f"merged origin/{base}; kept both sides in {', '.join(conflicted)}{note}",
            None,
        )

    def _resolve(self, git: _Git, path: str, keep_both: list[str]) -> bool:
        """Resolve ``path`` in place if it is a keep_both file with additive blocks only."""
        if not keep_both or not paths_overlap([path], keep_both):
            return False
        if path.endswith("/"):
            return False
        stages = {
            line.split("\t", 1)[0].split()[-1]
            for line in git.run("ls-files", "-u", "--", path).stdout_tail.splitlines()
            if "\t" in line
        }
        if stages != {"1", "2", "3"} and stages != {"2", "3"}:
            return False  # deleted on one side, or not a content conflict
        file = git.workspace / path
        if file.is_symlink() or not file.is_file():
            return False
        try:
            text = file.read_bytes().decode("utf-8")
        except (OSError, UnicodeDecodeError):
            return False
        resolved = resolve_additive(text, dedup=PurePosixPath(path).suffix in DEDUP_SUFFIXES)
        if resolved is None:
            return False
        file.write_bytes(resolved.encode("utf-8"))
        return True

    def _env(self, req: RunnerRequest) -> dict[str, str]:
        return scrub_env(
            self._environ,
            runner_env={"GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_NOSYSTEM": "1"},
            pass_env=(*self._pass_env, "GIT_SSH_COMMAND"),
            job_dir=req.log_dir.parent,
            keep_home=False,
        )


# --------------------------------------------------------------------------------------- helpers


class _Git:
    """git in the job's clone through ``ctx.process``, within the job's time limit."""

    def __init__(self, req: RunnerRequest, ctx: RunContext, env: dict[str, str]) -> None:
        self.workspace = req.workspace
        self._ctx = ctx
        self._env = env
        self._log = req.log_dir / GIT_LOG
        self._out = req.log_dir
        self._deadline = time.monotonic() + req.limits.timeout_s

    def run(self, *args: str, check: bool = True) -> ProcessResult:
        if self._ctx.cancel_requested():
            raise _Failed(Outcome.CANCELLED, "the job was cancelled", "cancelled")
        left = self._deadline - time.monotonic()
        if left < _MIN_STEP_S:
            raise _Failed(Outcome.TIMEOUT, "the merge ran out of time", "timeout")
        argv = ["git"]
        for setting in _GIT_CONFIG:
            argv += ["-c", setting]
        argv += list(args)
        try:
            proc = self._ctx.process.run(
                argv, timeout_s=left, log_path=self._log, env=self._env, cwd=self.workspace
            )
        except OSError as exc:
            raise _Failed(
                Outcome.INFRA_FAILURE, f"could not run git: {exc}", "spawn_failed"
            ) from exc
        if proc.timed_out:
            raise _Failed(Outcome.TIMEOUT, f"git {args[0]} ran out of time", "timeout")
        if check and proc.exit_code != 0:
            tail = proc.stderr_tail.strip()[-500:]
            raise _Failed(
                Outcome.INFRA_FAILURE, f"git {args[0]} failed (exit {proc.exit_code}): {tail}",
                "git_failed",
            )  # fmt: skip
        return proc

    def paths(self, *args: str) -> list[str]:
        """NUL-separated paths of a ``git diff``, read from a file, not the output tail."""
        out = self._out / "merge-paths.bin"
        self.run(*args, f"--output={out}")
        try:
            raw = out.read_bytes()
        finally:
            out.unlink(missing_ok=True)
        return [p.decode("utf-8", "surrogateescape") for p in raw.split(b"\0") if p]


def _spec_base(req: RunnerRequest) -> str | None:
    """``repo.base_branch`` of the JobSpec the worker keeps in the workspace's ``meta.json``."""
    try:
        meta: Any = json.loads((req.workspace.parent / "meta.json").read_text(encoding="utf-8"))
        base = meta["spec"]["repo"]["base_branch"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return base if isinstance(base, str) and base else None


def _result(
    outcome: Outcome,
    detail: str,
    error_kind: str | None,
    cause: Cause | None = None,
    cause_paths: list[str] | None = None,
) -> RunnerResult:
    return RunnerResult(
        outcome=outcome,
        detail=detail,
        cause=cause,
        cause_paths=list(cause_paths or []),
        usage=Usage(cost_usd=0.0, cost_is_estimate=False, tokens_in=0, tokens_out=0, turns=0),
        windows=[],
        error_kind=error_kind,
    )
