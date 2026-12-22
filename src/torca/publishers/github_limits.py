"""How GitHub says "not now": rate limits, server errors (PUBLISH-RATE-LIMIT, ``docs/outages.md``).

GitHub counts its limits per account, so another program on the same account can use them up.
Such an answer is not a missing right: :func:`unavailable` turns it into
:class:`~torca.plugins.PublisherUnavailable` with the time GitHub named, and the job flow waits.

- **Used-up limit**: 403 or 429 with ``x-ratelimit-remaining: 0``; try again at
  ``x-ratelimit-reset`` (seconds since the epoch).
- **Secondary limit**: 403 or 429 with ``retry-after`` (seconds, or an HTTP date), or one whose
  message says "rate limit"; without a time GitHub asks for at least a minute.
- **Server error**: any 5xx, with ``retry-after`` if given.

401, and 403 without any of these signs, stay credential errors; the caller decides.
"""

from __future__ import annotations

from email.utils import parsedate_to_datetime

import httpx

from torca.plugins import PublisherUnavailable

__all__ = ["SECONDARY_WAIT_S", "is_rate_limited", "message", "retry_after_s", "unavailable"]

SECONDARY_WAIT_S = 60.0
"""The wait after a secondary limit that names no time (GitHub: "at least one minute")."""


def is_rate_limited(resp: httpx.Response) -> bool:
    """True for a 403 or 429 that is a used-up or secondary rate limit."""
    if resp.status_code not in (403, 429):
        return False
    headers = resp.headers
    return (
        resp.status_code == 429
        or headers.get("x-ratelimit-remaining") == "0"
        or "retry-after" in headers
        or "rate limit" in resp.text.lower()
    )


def retry_after_s(resp: httpx.Response, now: float) -> float | None:
    """Seconds to wait from ``now`` (epoch seconds) as GitHub asks, or None if it names no time."""
    headers = resp.headers
    after = (headers.get("retry-after") or "").strip()
    if after:
        try:
            return max(0.0, float(after))
        except ValueError:
            pass
        try:
            return max(0.0, parsedate_to_datetime(after).timestamp() - now)
        except (TypeError, ValueError, IndexError, OverflowError):
            pass
    reset = headers.get("x-ratelimit-reset")
    if headers.get("x-ratelimit-remaining") == "0" and reset:
        try:
            return max(0.0, float(reset) - now)
        except ValueError:
            return None
    return None


def unavailable(resp: httpx.Response, what: str, now: float) -> PublisherUnavailable | None:
    """The error for an answer that means "not now", else None. ``what`` names the request."""
    status = resp.status_code
    if is_rate_limited(resp):
        wait = retry_after_s(resp, now)
        if wait is None and resp.headers.get("x-ratelimit-remaining") != "0":
            wait = SECONDARY_WAIT_S
        text = message(resp) or "rate limit"
        if "rate limit" not in text.lower():
            text = f"rate limit: {text}"
        return PublisherUnavailable(f"GitHub answered {status} for {what}: {text}", wait)
    if status >= 500:
        return PublisherUnavailable(
            f"GitHub answered {status} for {what}: {message(resp)}".rstrip(": "),
            retry_after_s(resp, now),
        )
    return None


def message(resp: httpx.Response) -> str:
    """GitHub's ``message`` (and ``errors``), or the start of the body; at most 300 characters."""
    try:
        data = resp.json()
    except ValueError:
        return resp.text[:200]
    if isinstance(data, dict):
        msg = str(data.get("message", ""))[:200]
        errs = data.get("errors")
        return f"{msg} {errs}"[:300] if errs else msg
    return str(data)[:200]
