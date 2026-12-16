"""Evidence of one Agent SDK session → :class:`~torca.plugins.RunnerResult` (SPEC §5.2 table).

The child writes the evidence to ``result.json`` (see :mod:`torca.runners.claude_agent.child`);
:func:`map_evidence` turns it, together with what ``ProcessHost`` saw, into an outcome. Field names
are the ones recorded by the M0 spike (``docs/agent-sdk-notes.md``): auth errors arrive as
``subtype "success"`` with ``is_error`` and the assistant error ``authentication_failed``, so the
assistant error is checked before ``subtype``; utilisation per window is only in
``rate_limit_info.raw.unifiedWindows``.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from torca.contracts.parts import QuotaKind, QuotaWindow
from torca.plugins import Outcome, QuotaSignal, RunnerResult, Usage

__all__ = [
    "EVIDENCE_SCHEMA",
    "LOGIN_HINT_API_KEY",
    "LOGIN_HINT_HOST",
    "SUMMARY_MAX_CHARS",
    "map_evidence",
]

EVIDENCE_SCHEMA = "torca.claude_agent.evidence/1"
SUMMARY_MAX_CHARS = 16 * 1024

LOGIN_HINT_HOST = (
    "log in to Claude again as the service user on this host (run `claude auth login`, in tmux "
    "when there is no desktop session), then run `torca worker check --probe`"
)
LOGIN_HINT_API_KEY = (
    "replace the API key the runner's `credentials` reference points to, then run "
    "`torca worker check --probe`"
)

# Rate-limit windows of a subscription login; anything else is a plain rate limit.
_USAGE_WINDOWS = frozenset({"five_hour", "seven_day", "seven_day_opus", "seven_day_sonnet"})


def map_evidence(
    evidence: Mapping[str, Any] | None,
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
    could not start the SDK).
    """
    ev: Mapping[str, Any] = evidence or {}
    result: Mapping[str, Any] | None = ev.get("result")
    usage = _usage(result)
    session_ref = _str(result.get("session_id")) if result else None
    common: dict[str, Any] = {
        "usage": usage,
        "session_ref": session_ref,
        "runner_version": _version(ev),
        "raw": dict(result) if result else None,
        "windows": _windows(ev),
    }

    if timed_out:
        limit = f" after {timeout_s:g} s" if timeout_s else ""
        return RunnerResult(outcome=Outcome.TIMEOUT, detail=f"agent timed out{limit}", **common)
    if cancelled:
        return RunnerResult(outcome=Outcome.CANCELLED, detail="job cancelled", **common)

    a_error = _str(ev.get("assistant_error"))
    a_text = _str(ev.get("assistant_error_text")) or ""
    status = result.get("api_error_status") if result else None
    status = status if isinstance(status, int) else None
    rate_limit: Mapping[str, Any] | None = ev.get("rate_limit")

    if a_error == "authentication_failed" or status in (401, 403):
        hint = LOGIN_HINT_API_KEY if credentials == "api_key" else LOGIN_HINT_HOST
        said = a_text or _str(result.get("result") if result else None) or "authentication failed"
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
    rejected = rate_limit is not None and rate_limit.get("status") == "rejected"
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
            detail=_no_result_detail(ev, exit_code, signal, stderr_tail),
            error_kind="no_result",
            **common,
        )

    subtype = _str(result.get("subtype")) or ""
    is_error = bool(result.get("is_error"))
    errors = "; ".join(str(e) for e in result.get("errors") or [])
    if subtype == "error_max_budget_usd":
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail="budget limit reached" + (f" ({errors})" if errors else ""),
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
    if result.get("stop_reason") == "refusal":
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail="the model refused the task",
            error_kind="refusal",
            **common,
        )
    denials = result.get("permission_denials") or []
    if denials:
        tools = sorted({str(d.get("tool_name", "?")) for d in denials if isinstance(d, Mapping)})
        return RunnerResult(
            outcome=Outcome.TASK_FAILED,
            detail=f"{len(denials)} tool call(s) refused by the permission mode: "
            + ", ".join(tools),
            error_kind="permission_denied",
            summary_md=_summary(result),
            **common,
        )
    if subtype == "success" and not is_error:
        return RunnerResult(
            outcome=Outcome.SUCCESS,
            detail="agent finished",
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


def _str(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _version(ev: Mapping[str, Any]) -> str | None:
    sdk, cli = _str(ev.get("sdk_version")), _str(ev.get("cli_version"))
    parts = [f"claude-agent-sdk {sdk}" if sdk else "", f"Claude Code {cli}" if cli else ""]
    return ", ".join(p for p in parts if p) or None


def _usage(result: Mapping[str, Any] | None) -> Usage:
    if not result:
        return Usage()
    cost = result.get("total_cost_usd")
    cost = float(cost) if isinstance(cost, int | float) and cost >= 0 else None
    # `modelUsage` covers every model the session used, and matches `total_cost_usd`; `usage` is
    # the main model's last-turn view and is empty on some error results.
    totals = {"in": 0, "out": 0, "read": 0, "write": 0}
    model_usage = result.get("model_usage") or result.get("modelUsage") or {}
    if isinstance(model_usage, Mapping) and model_usage:
        for entry in model_usage.values():
            if not isinstance(entry, Mapping):
                continue
            totals["in"] += _int(entry.get("inputTokens")) or 0
            totals["out"] += _int(entry.get("outputTokens")) or 0
            totals["read"] += _int(entry.get("cacheReadInputTokens")) or 0
            totals["write"] += _int(entry.get("cacheCreationInputTokens")) or 0
        tokens: dict[str, int | None] = dict(totals)
    else:
        u = result.get("usage") or {}
        tokens = {
            "in": _int(u.get("input_tokens")),
            "out": _int(u.get("output_tokens")),
            "read": _int(u.get("cache_read_input_tokens")),
            "write": _int(u.get("cache_creation_input_tokens")),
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
        turns=_int(result.get("num_turns")),
    )


def _cost_is_estimate(model_usage: object) -> bool:
    """True unless every model entry names a cost basis other than the list-price estimate."""
    if not isinstance(model_usage, Mapping) or not model_usage:
        return True
    bases = [e.get("costBasis") if isinstance(e, Mapping) else None for e in model_usage.values()]
    return any(b in (None, "list", "estimate") for b in bases)


def _quota(rate_limit: Mapping[str, Any] | None) -> QuotaSignal:
    if not rate_limit:
        return QuotaSignal(kind=QuotaKind.RATE_LIMIT)
    scope = _str(rate_limit.get("rate_limit_type")) or ""
    raw = rate_limit.get("raw") or {}
    windows = raw.get("unifiedWindows") if isinstance(raw, Mapping) else None
    resets = rate_limit.get("resets_at")
    if isinstance(windows, Mapping):
        # The window that is rejected, else the one named by `rateLimitType`.
        rejected = [
            k
            for k, w in windows.items()
            if isinstance(w, Mapping) and w.get("status") == "rejected"
        ]
        name = rejected[0] if rejected else scope
        window = windows.get(name)
        if isinstance(window, Mapping):
            scope = name
            resets = window.get("resetsAt", resets)
    kind = QuotaKind.USAGE_WINDOW if scope in _USAGE_WINDOWS else QuotaKind.RATE_LIMIT
    return QuotaSignal(kind=kind, scope=scope, resets_at=_epoch(resets))


def _windows(ev: Mapping[str, Any]) -> list[QuotaWindow]:
    """Latest numbers per usage window, from every rate-limit event of the session.

    The child keeps them in ``windows``; evidence from before that only has the last event's
    ``rate_limit.raw.unifiedWindows``, which is read instead.
    """
    seen = ev.get("windows")
    if not isinstance(seen, Mapping):
        rate_limit = ev.get("rate_limit")
        raw = rate_limit.get("raw") if isinstance(rate_limit, Mapping) else None
        seen = raw.get("unifiedWindows") if isinstance(raw, Mapping) else None
    if not isinstance(seen, Mapping):
        return []
    found: list[QuotaWindow] = []
    for name, window in sorted(seen.items()):
        if not isinstance(name, str) or not name or not isinstance(window, Mapping):
            continue
        used = window.get("utilization")
        if not isinstance(used, int | float) or isinstance(used, bool) or used < 0:
            continue
        found.append(
            QuotaWindow(
                window=name, utilization=float(used), resets_at=_epoch(window.get("resetsAt"))
            )
        )
    return found


def _epoch(value: object) -> datetime | None:
    if isinstance(value, int | float) and not isinstance(value, bool) and value > 0:
        # Seconds; some CLI fields are milliseconds.
        seconds = value / 1000 if value > 10**11 else value
        return datetime.fromtimestamp(seconds, tz=UTC)
    return None


def _summary(result: Mapping[str, Any]) -> str:
    text = _str(result.get("result")) or ""
    if len(text) > SUMMARY_MAX_CHARS:
        text = text[: SUMMARY_MAX_CHARS - 1] + "…"
    return text


def _no_result_detail(
    ev: Mapping[str, Any], exit_code: int | None, signal: int | None, stderr_tail: str
) -> str:
    parts = ["agent stream ended without a result"]
    exc = ev.get("exception")
    if isinstance(exc, Mapping):
        parts.append(f"{exc.get('type', 'error')}: {str(exc.get('text', ''))[:500]}")
    if signal is not None:
        parts.append(f"child ended by signal {signal}")
    elif exit_code not in (None, 0):
        parts.append(f"child exit code {exit_code}")
    if not ev:
        last = [ln for ln in stderr_tail.strip().splitlines() if ln.strip()][-3:]
        if last:
            parts.append("stderr: " + " | ".join(ln.strip()[:200] for ln in last))
    return "; ".join(parts)
