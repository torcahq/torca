"""A runner that produces every job outcome on demand (SPEC §12.1).

The script is chosen by a line ``torca-fake: <script>`` in the prompt, or by an entry
``fake:<script>`` in ``options["labels"]``; the default is ``success``. Scripts:

``success``                 writes a file and commits it (``success(decide=<text>)`` adds a
                            ``DECIDE:`` line to the summary; ``success(author=<Name <email>>)``
                            commits with that author instead of the clone's identity)
``no_changes``              does nothing
``task_failed``             the agent ran out of turns (``error_kind="error_max_turns"``)
``quota(resets_in=<s>)``    a usage window is used up (``QuotaSignal(kind="usage_window")``)
``auth_expired``            the login is gone (``error_kind="authentication_failed"``)
``hang(<seconds>)``         runs ``fake_agent`` that sleeps, so the timeout has to stop it
``crash(exit=<code>)``      runs ``fake_agent`` that exits with ``code`` (default 137);
                            ``crash(exit=<code>, runs=<n>)`` crashes only in runs ``r1`` to ``r<n>``
                            of a ticket and succeeds in later ones
``emit_secret``             runs ``fake_agent`` that prints a token (``options["token"]``) to both
                            streams, commits, and succeeds

The first five run in this process; the others go through the real ``ProcessHost``. Error kinds and
details mirror the recorded ``claude_agent`` fixtures (``docs/agent-sdk-notes.md``), so tests can
swap one runner for the other.
"""

from __future__ import annotations

import os
import re
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from torca.contracts.parts import QuotaKind
from torca.host.process import scrub_env
from torca.plugins import (
    CredentialPlan,
    Outcome,
    QuotaSignal,
    RunContext,
    RunnerProbe,
    RunnerRequest,
    RunnerResult,
    Usage,
)
from torca.testing.fake_agent import DEFAULT_TOKEN, commit_file

__all__ = ["FakeRunner", "Script", "parse_script", "script_for"]

VERSION = "fake-1"
IN_PROCESS = ("success", "no_changes", "task_failed", "quota", "auth_expired")
SUBPROCESS = ("hang", "crash", "emit_secret")
_PROMPT_LINE = re.compile(r"^[ \t]*torca-fake:[ \t]*(\S.*?)[ \t]*$", re.MULTILINE)
_CALL = re.compile(r"^(?P<name>[a-z_]+)(?:\((?P<args>.*)\))?$", re.DOTALL)
_POSITIONAL = {"quota": "resets_in", "hang": "seconds", "crash": "exit", "success": "decide"}


def _run_number(job_key: str) -> int:
    """The ``<n>`` of a job key that ends in ``:r<n>`` (1 if it does not)."""
    tail = job_key.rsplit(":", 1)[-1]
    return int(tail[1:]) if tail[:1] == "r" and tail[1:].isdigit() else 1


@dataclass(frozen=True)
class Script:
    """A parsed script: its name and its arguments by name."""

    name: str
    args: dict[str, str] = field(default_factory=dict)


def parse_script(text: str) -> Script:
    """Parse ``name``, ``name(value)`` or ``name(key=value, ...)``.

    For ``success`` the whole argument text after ``decide=`` is the decision text (it may hold
    commas), or the whole text after ``author=`` the commit author. Raises ValueError for text
    that is not a script call.
    """
    m = _CALL.match(text.strip())
    if m is None:
        raise ValueError(f"not a fake script: {text!r}")
    name, raw = m["name"], (m["args"] or "").strip()
    if name == "success" and raw.startswith("author="):
        return Script(name, {"author": raw.removeprefix("author=").strip()})
    if name == "success" and raw:
        return Script(name, {"decide": raw.removeprefix("decide=").strip()})
    args: dict[str, str] = {}
    for i, part in enumerate(p.strip() for p in raw.split(",") if p.strip()):
        key, sep, value = part.partition("=")
        if sep:
            args[key.strip()] = value.strip()
        elif i == 0 and name in _POSITIONAL:
            args[_POSITIONAL[name]] = part
        else:
            raise ValueError(f"bad argument {part!r} for fake script {name!r}")
    return Script(name, args)


def script_for(req: RunnerRequest) -> Script:
    """The script a request asks for: prompt line, else a ``fake:`` label, else ``success``."""
    found = _PROMPT_LINE.search(req.prompt)
    if found:
        return parse_script(found[1])
    labels = req.options.get("labels") or []
    for label in labels:
        if isinstance(label, str) and label.startswith("fake:"):
            return parse_script(label.removeprefix("fake:"))
    return Script("success")


class FakeRunner:
    """Implements :class:`~torca.plugins.Runner` without an agent."""

    def probe(self) -> RunnerProbe:
        return RunnerProbe(available=True, version=VERSION, authenticated=True, detail="fake")

    def credentials(self) -> CredentialPlan:
        return CredentialPlan()

    def run(self, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        if ctx.cancel_requested():
            return self._result(Outcome.CANCELLED, "cancelled before start", req)
        try:
            script = script_for(req)
        except ValueError as exc:
            return self._result(Outcome.INFRA_FAILURE, str(exc), req, error_kind="bad_script")
        if (
            script.name == "crash"
            and _run_number(req.job_key) > int(script.args.get("runs", 0)) > 0
        ):
            script = Script("success")
        ctx.emit("progress", {"script": script.name})
        if script.name in SUBPROCESS:
            return self._run_child(script, req, ctx)
        try:
            return self._run_in_process(script, req)
        except (ValueError, RuntimeError) as exc:
            return self._result(Outcome.INFRA_FAILURE, str(exc), req, error_kind="fake_error")

    # ------------------------------------------------------------------------------- in process

    def _run_in_process(self, script: Script, req: RunnerRequest) -> RunnerResult:
        match script.name:
            case "success":
                name = commit_file(req.workspace, req.job_key, author=script.args.get("author"))
                summary = f"Wrote and committed `{name}`."
                if decide := script.args.get("decide"):
                    summary += f"\n\nDECIDE: {decide}"
                return self._result(
                    Outcome.SUCCESS, "completed", req, summary_md=summary, turns=1, cost=0.0
                )
            case "no_changes":
                return self._result(
                    Outcome.NO_CHANGES, "the agent made no changes", req, turns=1, cost=0.0
                )
            case "task_failed":
                return self._result(
                    Outcome.TASK_FAILED,
                    "Reached maximum number of turns (1)",
                    req,
                    error_kind="error_max_turns",
                    turns=1,
                    cost=0.0,
                )
            case "quota":
                seconds = float(script.args.get("resets_in", "60"))
                quota = QuotaSignal(
                    kind=QuotaKind.USAGE_WINDOW,
                    scope="five_hour",
                    resets_at=datetime.now(UTC) + timedelta(seconds=seconds),
                )
                return self._result(
                    Outcome.QUOTA_EXHAUSTED,
                    "usage window exhausted",
                    req,
                    error_kind="rate_limit",
                    quota=quota,
                )
            case "auth_expired":
                return self._result(
                    Outcome.AUTH_EXPIRED,
                    "Not logged in · Please run /login",
                    req,
                    error_kind="authentication_failed",
                )
        raise ValueError(f"unknown fake script {script.name!r}")

    # ------------------------------------------------------------------------------- subprocess

    def _run_child(self, script: Script, req: RunnerRequest, ctx: RunContext) -> RunnerResult:
        runner_env = {"TORCA_FAKE_JOB_KEY": req.job_key}
        if script.name == "emit_secret":
            runner_env["TORCA_FAKE_TOKEN"] = str(req.options.get("token", DEFAULT_TOKEN))
        env = scrub_env(
            os.environ,
            runner_env=runner_env,
            pass_env=["TORCA_FAULTS"],
            job_dir=req.log_dir / "fake-run",
            keep_home=False,
        )
        cmd = [
            sys.executable,
            "-I",
            "-m",
            "torca.testing.fake_agent",
            script.name,
            *(f"{k}={v}" for k, v in script.args.items()),
        ]
        done = ctx.process.run(
            cmd,
            timeout_s=req.limits.timeout_s,
            log_path=req.log_dir / "agent.log",
            env=env,
            cwd=req.workspace,
        )
        if done.timed_out:
            return self._result(
                Outcome.TIMEOUT,
                f"timed out after {req.limits.timeout_s} s",
                req,
                error_kind="timeout",
            )
        if done.exit_code == 0:
            summary = ""
            if script.name == "emit_secret":
                summary = "Wrote and committed a file; printed a token to both streams."
            return self._result(Outcome.SUCCESS, "completed", req, summary_md=summary)
        what = f"signal {done.signal}" if done.exit_code is None else f"code {done.exit_code}"
        return self._result(
            Outcome.INFRA_FAILURE, f"the agent process ended with {what}", req, error_kind="crash"
        )

    # --------------------------------------------------------------------------------- results

    def _result(
        self,
        outcome: Outcome,
        detail: str,
        req: RunnerRequest,
        *,
        summary_md: str = "",
        error_kind: str | None = None,
        quota: QuotaSignal | None = None,
        turns: int | None = None,
        cost: float | None = None,
    ) -> RunnerResult:
        return RunnerResult(
            outcome=outcome,
            detail=detail,
            summary_md=summary_md,
            usage=Usage(cost_usd=cost, turns=turns),
            quota=quota,
            error_kind=error_kind,
            session_ref=f"fake-{req.job_key}",
            runner_version=VERSION,
        )
