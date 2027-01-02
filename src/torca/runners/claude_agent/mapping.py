"""Evidence of one Agent SDK session → :class:`~torca.plugins.RunnerResult` (SPEC §5.2 table).

The child writes the evidence to ``result.json`` (see :mod:`torca.runners.claude_agent.child`);
:func:`map_evidence` turns it, together with what ``ProcessHost`` saw, into an outcome. Field names
are the ones recorded by the M0 spike (``docs/agent-sdk-notes.md``): auth errors arrive as
``subtype "success"`` with ``is_error`` and the assistant error ``authentication_failed``, so the
assistant error is checked before ``subtype``; utilisation per window is only in
``rate_limit_info.raw.unifiedWindows``.

:class:`ClaudeEvidence` is the model of ``result.json``: the child builds and writes it, the runner
reads the file into it (:func:`~torca.runners.stream.read_evidence`). Evidence that does not fit the
model is no evidence (the no-result row); a :data:`~torca.runners.stream.Side` field that does not
fit is only dropped.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from torca.contracts.parts import QuotaKind, QuotaWindow
from torca.plugins import Cause, Outcome, QuotaSignal, RunnerResult, Usage
from torca.runners.stream import Side, StreamEvidence

__all__ = [
    "EVIDENCE_SCHEMA",
    "LOGIN_HINT_API_KEY",
    "LOGIN_HINT_HOST",
    "SUMMARY_MAX_CHARS",
    "ClaudeEvidence",
    "ClaudeRateLimit",
    "ClaudeResult",
    "ErrorInfo",
    "StoppedAfterResult",
    "map_evidence",
]

EVIDENCE_SCHEMA = "torca.claude_agent.evidence/1"
SUMMARY_MAX_CHARS = 16 * 1024

LOGIN_HINT_HOST = (
    "log in to Claude as the user that runs the worker: `claude auth login` (in tmux when there is "
    "no desktop session; install Claude Code first if there is no `claude` command), then run "
    "`torca worker check --probe`"
)
LOGIN_HINT_API_KEY = (
    "replace the API key the runner's `credentials` reference points to, then run "
    "`torca worker check --probe`"
)

# Rate-limit windows of a subscription login; anything else is a plain rate limit.
_USAGE_WINDOWS = frozenset({"five_hour", "seven_day", "seven_day_opus", "seven_day_sonnet"})


# ------------------------------------------------------------------------------------------ models

# The SDK's objects keep every field they were given (``extra="allow"``): ``RunnerResult.raw`` is
# the result as the child wrote it. The camelCase names are those of the CLI's JSON.


class _Open(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True, protected_namespaces=())


class TokenUsage(_Open):
    """``ResultMessage.usage``: the main model's view of the last turn."""

    input_tokens: Side[int] = None
    output_tokens: Side[int] = None
    cache_read_input_tokens: Side[int] = None
    cache_creation_input_tokens: Side[int] = None


class ModelUsage(_Open):
    """One entry of ``ResultMessage.model_usage`` (the CLI's ``modelUsage``)."""

    input_tokens: Side[int] = Field(None, alias="inputTokens")
    output_tokens: Side[int] = Field(None, alias="outputTokens")
    cache_read_input_tokens: Side[int] = Field(None, alias="cacheReadInputTokens")
    cache_creation_input_tokens: Side[int] = Field(None, alias="cacheCreationInputTokens")
    cost_basis: Side[str] = Field(None, alias="costBasis")


class PermissionDenial(_Open):
    """One entry of ``ResultMessage.permission_denials``."""

    tool_name: Side[str] = "?"


class ClaudeResult(_Open):
    """The session's last ``ResultMessage``, as the child wrote it."""

    subtype: str | None = None
    is_error: bool = False
    num_turns: Side[int] = None
    session_id: Side[str] = None
    stop_reason: str | None = None
    total_cost_usd: Side[float] = None
    usage: Side[TokenUsage] = None
    result: Side[str] = None
    model_usage: Side[dict[str, ModelUsage]] = None
    model_usage_cli: Side[dict[str, ModelUsage]] = Field(None, alias="modelUsage")
    """The same numbers under the CLI's name; read when ``model_usage`` is empty."""
    permission_denials: list[PermissionDenial] | None = None
    errors: Side[list[str]] = None
    api_error_status: int | None = None

    def raw(self) -> dict[str, JsonValue]:
        """The result as written (only the keys the file had, under their written names)."""
        return self.model_dump(mode="json", by_alias=True, exclude_unset=True)


class UsageWindow(_Open):
    """One window of ``rate_limit_info.raw.unifiedWindows``."""

    utilization: Side[float] = None
    status: Side[str] = None
    resets_at: Side[int | float] = Field(None, alias="resetsAt")


class RateLimitRaw(_Open):
    """``rate_limit_info.raw``: the CLI's rate-limit headers."""

    unified_windows: Side[dict[str, UsageWindow]] = Field(None, alias="unifiedWindows")


class ClaudeRateLimit(BaseModel):
    """The session's last rate-limit event."""

    model_config = ConfigDict(extra="ignore")

    status: str | None = None
    rate_limit_type: Side[str] = None
    resets_at: Side[int | float] = None
    utilization: Side[float] = None
    raw: Side[RateLimitRaw] = None


class ErrorInfo(BaseModel):
    """An exception of the child (``exception``) or the SDK's ``ResultError`` (``result_error``)."""

    model_config = ConfigDict(extra="ignore")

    type: str = "error"
    text: str = ""


class StoppedAfterResult(BaseModel):
    """Background commands still ran after the final result and were stopped (ticket 3230)."""

    model_config = ConfigDict(extra="ignore")

    quiet_s: float
    processes: int
    commands: list[str] = Field(default_factory=list)


class ClaudeEvidence(StreamEvidence):
    """``result.json`` of the ``claude_agent`` child (schema :data:`EVIDENCE_SCHEMA`)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    schema_: str = Field(EVIDENCE_SCHEMA, alias="schema")
    sdk_version: str | None = None
    cli_version: str | None = None
    init: Side[dict[str, JsonValue]] = None
    result: ClaudeResult | None = None
    assistant_error: str | None = None
    assistant_error_text: str | None = None
    rate_limit: Side[ClaudeRateLimit] = None
    rate_limit_warning: bool = False
    exception: ErrorInfo | None = None
    result_error: ErrorInfo | None = None
    turns: int = 0
    console_bytes_seen: int = 0
    console_bytes_kept: int = 0
    console_error: str | None = None
    stopped_after_result: StoppedAfterResult | None = None
    windows: Side[dict[str, UsageWindow]] = None
    """The latest numbers of every usage window seen; absent in evidence of older children."""


def map_evidence(
    evidence: ClaudeEvidence | None,
    *,
    timed_out: bool = False,
    timeout_s: float | None = None,
    cancelled: bool = False,
    exit_code: int | None = None,
    signal: int | None = None,
    stderr_tail: str = "",
    credentials: str = "host_login",
) -> RunnerResult:
    """Map the child's evidence and the process result to a :class:`RunnerResult`.

    ``evidence`` is ``None`` when the child wrote no ``result.json`` (it crashed, was killed, or
    could not start the SDK), or one that does not fit :class:`ClaudeEvidence`.
    """
    ev = evidence or ClaudeEvidence()
    result = ev.result
    common: dict[str, Any] = {
        "usage": _usage(result),
        "session_ref": _str(result.session_id) if result else None,
        "runner_version": _version(ev),
        "raw": result.raw() if result else None,
        "windows": _windows(ev),
    }

    if timed_out:
        limit = f" after {timeout_s:g} s" if timeout_s else ""
        return RunnerResult(outcome=Outcome.TIMEOUT, detail=f"agent timed out{limit}", **common)
    if cancelled:
        return RunnerResult(outcome=Outcome.CANCELLED, detail="job cancelled", **common)

    a_error = _str(ev.assistant_error)
    a_text = _str(ev.assistant_error_text) or ""
    status = result.api_error_status if result else None
    rate_limit = ev.rate_limit

    if a_error == "authentication_failed" or status in (401, 403):
        hint = LOGIN_HINT_API_KEY if credentials == "api_key" else LOGIN_HINT_HOST
        said = a_text or _str(result.result if result else None) or "authentication failed"
        return RunnerResult(
            outcome=Outcome.AUTH_EXPIRED,
            detail=f"Claude login failed ({said}); {hint}",
            error_kind="authentication_failed",
            **common,
        )
    if a_error == "billing_error":
        return RunnerResult(
            outcome=Outcome.QUOTA_EXHAUSTED,
            detail=f"billing error: {a_text or 'the account cannot be billed'}",
            error_kind="billing_error",
            quota=QuotaSignal(kind=QuotaKind.BILLING, scope="billing"),
            **common,
        )
    rejected = rate_limit is not None and rate_limit.status == "rejected"
    if a_error == "rate_limit" or rejected or status == 429:
        quota = _quota(rate_limit)
        when = f"; resets at {quota.resets_at.isoformat()}" if quota.resets_at else ""
        return RunnerResult(
            outcome=Outcome.QUOTA_EXHAUSTED,
            detail=f"Claude usage limit reached ({quota.scope or 'rate limit'}){when}",
            error_kind="rate_limit",
            quota=quota,
            **common,
        )
    if a_error == "server_error" or (status is not None and status >= 500):
        overloaded = status == 529
        return RunnerResult(
            outcome=Outcome.INFRA_FAILURE,
            detail=f"Claude API error{f' {status}' if status else ''}: {a_text or 'server error'}",
            error_kind="overloaded" if overloaded else "server_error",
            quota=QuotaSignal(kind=QuotaKind.OVERLOADED, scope="api") if overloaded else None,
            **common,
        )

    if result is None:
        return RunnerResult(
            outcome=Outcome.INFRA_FAILURE,
            detail=_no_result_detail(evidence, exit_code, signal, stderr_tail),
            error_kind="no_result",
            **common,
        )

    subtype = _str(result.subtype) or ""
    errors = "; ".join(result.errors or [])
    if subtype == "error_max_budget_usd":
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail="budget limit reached" + (f" ({errors})" if errors else ""),
            cause=Cause.BUDGET_STOP,
            error_kind=subtype,
            **common,
        )
    if subtype == "error_max_turns":
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail="turn limit reached" + (f" ({errors})" if errors else ""),
            error_kind=subtype,
            **common,
        )
    if result.stop_reason == "refusal":
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail="the model refused the task",
            error_kind="refusal",
            **common,
        )
    denials = result.permission_denials or []
    tools = ", ".join(sorted({str(d.tool_name) for d in denials}))
    if denials and not _never_prompts(ev):
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail=f"{len(denials)} tool call(s) refused by the permission mode: {tools}",
            error_kind="permission_denied",
            summary_md=_summary(result),
            **common,
        )
    if subtype == "success" and not result.is_error:
        return RunnerResult(
            outcome=Outcome.SUCCESS,
            detail="agent finished"
            + (
                f"; {len(denials)} tool call(s) refused by a rule or hook: {tools}"
                if denials
                else ""
            ),
            summary_md=_summary(result),
            **common,
        )
    return RunnerResult(
        outcome=Outcome.TASK_FAILED,
        detail=f"agent ended with an error ({subtype or 'unknown'})"
        + (f": {errors}" if errors else ""),
        error_kind=subtype or "error",
        **common,
    )


# ----------------------------------------------------------------------------------------- helpers


def _str(value: str | None) -> str | None:
    return value or None


def _int(value: int | None) -> int | None:
    return value if value is not None and value >= 0 else None


def _version(ev: ClaudeEvidence) -> str | None:
    sdk, cli = _str(ev.sdk_version), _str(ev.cli_version)
    parts = [f"claude-agent-sdk {sdk}" if sdk else "", f"Claude Code {cli}" if cli else ""]
    return ", ".join(p for p in parts if p) or None


def _usage(result: ClaudeResult | None) -> Usage:
    if not result:
        return Usage()
    cost = result.total_cost_usd
    cost = cost if cost is not None and cost >= 0 else None
    # `modelUsage` covers every model the session used, and matches `total_cost_usd`; `usage` is
    # the main model's last-turn view and is empty on some error results.
    model_usage = result.model_usage or result.model_usage_cli or {}
    if model_usage:
        totals = {"in": 0, "out": 0, "read": 0, "write": 0}
        for entry in model_usage.values():
            totals["in"] += _int(entry.input_tokens) or 0
            totals["out"] += _int(entry.output_tokens) or 0
            totals["read"] += _int(entry.cache_read_input_tokens) or 0
            totals["write"] += _int(entry.cache_creation_input_tokens) or 0
        tokens: dict[str, int | None] = dict(totals)
    else:
        u = result.usage or TokenUsage()
        tokens = {
            "in": _int(u.input_tokens),
            "out": _int(u.output_tokens),
            "read": _int(u.cache_read_input_tokens),
            "write": _int(u.cache_creation_input_tokens),
        }
    return Usage(
        cost_usd=cost,
        # The CLI computes `total_cost_usd` itself at list prices (`costBasis: "list"`); the SDK
        # documents it as an estimate, and under a subscription login nothing is billed per call.
        cost_is_estimate=_cost_is_estimate(model_usage),
        tokens_in=tokens["in"],
        tokens_out=tokens["out"],
        cache_read=tokens["read"],
        cache_write=tokens["write"],
        turns=_int(result.num_turns),
    )


def _cost_is_estimate(model_usage: dict[str, ModelUsage]) -> bool:
    """True unless every model entry names a cost basis other than the list-price estimate."""
    if not model_usage:
        return True
    return any(e.cost_basis in (None, "list", "estimate") for e in model_usage.values())


def _quota(rate_limit: ClaudeRateLimit | None) -> QuotaSignal:
    if not rate_limit:
        return QuotaSignal(kind=QuotaKind.RATE_LIMIT)
    scope = _str(rate_limit.rate_limit_type) or ""
    windows = rate_limit.raw.unified_windows if rate_limit.raw else None
    resets = rate_limit.resets_at
    if windows is not None:
        # The window that is rejected, else the one named by `rateLimitType`.
        rejected = [k for k, w in windows.items() if w.status == "rejected"]
        name = rejected[0] if rejected else scope
        window = windows.get(name)
        if window is not None:
            scope = name
            if "resets_at" in window.model_fields_set:
                resets = window.resets_at
    kind = QuotaKind.USAGE_WINDOW if scope in _USAGE_WINDOWS else QuotaKind.RATE_LIMIT
    return QuotaSignal(kind=kind, scope=scope, resets_at=_epoch(resets))


def _windows(ev: ClaudeEvidence) -> list[QuotaWindow]:
    """Latest numbers per usage window, from every rate-limit event of the session.

    The child keeps them in ``windows``; evidence from before that only has the last event's
    ``rate_limit.raw.unifiedWindows``, which is read instead.
    """
    seen = ev.windows
    if seen is None:
        raw = ev.rate_limit.raw if ev.rate_limit else None
        seen = raw.unified_windows if raw else None
    if seen is None:
        return []
    found: list[QuotaWindow] = []
    for name, window in sorted(seen.items()):
        used = window.utilization
        if not name or used is None or used < 0:
            continue
        found.append(QuotaWindow(window=name, utilization=used, resets_at=_epoch(window.resets_at)))
    return found


def _epoch(value: float | None) -> datetime | None:
    if value is not None and value > 0:
        # Seconds; some CLI fields are milliseconds.
        seconds = value / 1000 if value > 10**11 else value
        return datetime.fromtimestamp(seconds, tz=UTC)
    return None


def _never_prompts(ev: ClaudeEvidence) -> bool:
    """Whether the session ran with ``bypassPermissions``. A refused call is then the work of a
    deny rule or a hook, for example the repository's own guard: the agent was told why and went
    on, so its result counts and verify, review judges the work. In every other
    mode a refusal is a prompt that nobody could answer."""
    return (ev.init or {}).get("permissionMode") == "bypassPermissions"


def _summary(result: ClaudeResult) -> str:
    text = _str(result.result) or ""
    if len(text) > SUMMARY_MAX_CHARS:
        text = text[: SUMMARY_MAX_CHARS - 1] + "…"
    return text


def _no_result_detail(
    ev: ClaudeEvidence | None, exit_code: int | None, signal: int | None, stderr_tail: str
) -> str:
    parts = ["agent stream ended without a result"]
    exc = ev.exception if ev else None
    if exc is not None:
        parts.append(f"{exc.type}: {exc.text[:500]}")
    if signal is not None:
        parts.append(f"child ended by signal {signal}")
    elif exit_code not in (None, 0):
        parts.append(f"child exit code {exit_code}")
    if ev is None or not ev.model_fields_set:  # nothing written: stderr is all there is
        last = [ln for ln in stderr_tail.strip().splitlines() if ln.strip()][-3:]
        if last:
            parts.append("stderr: " + " | ".join(ln.strip()[:200] for ln in last))
    return "; ".join(parts)
