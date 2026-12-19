"""The connector's HTTP client for ``torca.cloud/1``: ``hello``, ``sync``, ``logs`` and ``bye``.

Rules (SPEC-R3-UI §3.4, §7.2; ``docs/cloud.md``):

- ``https://`` only; ``http://`` only for a loopback address (the local app on the Bridge host).
- Redirects are never followed: a ``3xx`` answer is an error, its target is never called.
- Every answer is parsed as a ``torca.cloud/1`` message; anything else is an error.
- The token is registered with the redactor, so no log line or error repeats it.

Errors are sorted for the loop: :class:`Transient` (retry with back-off), :class:`RateLimited`
(retry after ``retry_after_s``) and :class:`Fatal` (stop; :class:`Unauthorized`,
:class:`OtherConnector`, :class:`UpgradeRequired`).
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError

from torca.config.schema import is_loopback_host
from torca.contracts.base import ContractVersionError
from torca.contracts.cloud.messages import (
    Bye,
    ByeAnswer,
    Hello,
    HelloAnswer,
    Logs,
    LogsAnswer,
    Message,
    RefusalAnswer,
    RefusalCode,
    Sync,
    SyncAnswer,
    parse_message,
)
from torca.contracts.cloud.signing import loads_strict
from torca.redact import get_redactor, redact

__all__ = [
    "CallError",
    "CloudClient",
    "Fatal",
    "OtherConnector",
    "RateLimited",
    "TooLarge",
    "Transient",
    "Unauthorized",
    "UpgradeRequired",
    "check_service_url",
]

TIMEOUT_S = 30.0


class CallError(Exception):
    """A call that did not give an answer. The message is redacted."""

    def __init__(self, message: str, *, code: str | None = None, status: int | None = None) -> None:
        super().__init__(redact(message))
        self.code = code
        self.status = status


class Transient(CallError):
    """Network error, timeout, 5xx, redirect, an answer that is not ``torca.cloud/1``: retry."""


class RateLimited(Transient):
    """``429``: wait ``retry_after_s`` before the next call."""

    def __init__(self, message: str, retry_after_s: float) -> None:
        super().__init__(message, code=RefusalCode.RATE_LIMITED, status=429)
        self.retry_after_s = retry_after_s


class TooLarge(Transient):
    """``413``: the call was over a limit; send less."""


class Fatal(CallError):
    """The connector must stop; the message says what to do."""


class Unauthorized(Fatal):
    """``401``: the token is unknown, revoked or expired."""


class OtherConnector(Fatal):
    """``409``: another installation, or another running connector, uses this token."""


class UpgradeRequired(Fatal):
    """``426``: no protocol version in common."""

    def __init__(self, message: str, protocols: list[str]) -> None:
        super().__init__(message, code=RefusalCode.UPGRADE_REQUIRED, status=426)
        self.protocols = protocols


def check_service_url(url: str) -> str:
    """``url`` without a trailing ``/``, if it is https, or http to a loopback address."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    if not host or parts.username or parts.password or parts.query or parts.fragment:
        raise ValueError("the service URL must be a plain https:// URL")
    if parts.scheme == "https" or (parts.scheme == "http" and is_loopback_host(host)):
        return url.rstrip("/")
    raise ValueError("the service URL must be https:// (http:// only for a loopback address)")


class CloudClient:
    """Calls ``/connect/v1/<call>`` of the service at ``url`` with ``token``.

    ``transport`` replaces the network (tests pass :meth:`FakeCloud.transport`). One
    ``httpx.Client`` is kept for the life of the object; :meth:`close` ends it.
    """

    def __init__(
        self,
        url: str,
        token: str,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = TIMEOUT_S,
    ) -> None:
        self.url = check_service_url(url)
        get_redactor().register(token)
        self._requests: list[dict[str, Any]] = []
        self.raw_requests: list[dict[str, Any]] = []
        """``requests`` of the last ``sync_answer`` as received (signatures cover all members)."""
        self._http = httpx.Client(
            transport=transport,
            follow_redirects=False,
            timeout=timeout,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> CloudClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def hello(self, message: Hello) -> HelloAnswer:
        return self._call("hello", message, HelloAnswer)

    def sync(self, message: Sync) -> SyncAnswer:
        self.raw_requests = []
        answer = self._call("sync", message, SyncAnswer)
        self.raw_requests = self._requests
        return answer

    def logs(self, message: Logs) -> LogsAnswer:
        return self._call("logs", message, LogsAnswer)

    def bye(self, message: Bye) -> ByeAnswer:
        return self._call("bye", message, ByeAnswer)

    def _call[A: Message](self, call: str, message: Message, answer: type[A]) -> A:
        try:
            response = self._http.post(
                f"{self.url}/connect/v1/{call}", content=message.to_json().encode()
            )
        except httpx.HTTPError as error:
            raise Transient(f"{call}: cannot reach the service: {error}") from None
        status = response.status_code
        if 300 <= status < 400:
            raise Transient(
                f"{call}: the service answered with a redirect (HTTP {status}); redirects are "
                "never followed. Check [cloud] url",
                status=status,
            )
        try:
            parsed = parse_message(response.json())
        except (ValueError, ValidationError, ContractVersionError):
            if status == 401:
                raise _unauthorized("") from None
            raise Transient(
                f"{call}: the answer is not torca.cloud/1 (HTTP {status})", status=status
            ) from None
        if isinstance(parsed, RefusalAnswer):
            raise _refused(call, status, parsed)
        if not isinstance(parsed, answer) or status != 200:
            raise Transient(
                f"{call}: unexpected answer {type(parsed).__name__} (HTTP {status})", status=status
            )
        if call == "sync":
            self._requests = _raw_requests(response.content)
        return parsed


def _raw_requests(body: bytes) -> list[dict[str, Any]]:
    """The request objects of a ``sync_answer`` as received. An answer with a member name twice
    anywhere is read by no one: parsers disagree on which value wins (``loads_strict``)."""
    try:
        found = loads_strict(body).get("requests", [])
    except ValueError:
        return []
    return [item for item in found if isinstance(item, dict)] if isinstance(found, list) else []


def _unauthorized(reason: str) -> Unauthorized:
    return Unauthorized(
        "the service refused the token (unknown, revoked or expired)"
        + (f": {reason}" if reason else "")
        + ". Create a new token in the UI and run 'torca cloud connect'",
        code=RefusalCode.UNAUTHORIZED,
        status=401,
    )


def _refused(call: str, status: int, answer: RefusalAnswer) -> CallError:
    refusal = answer.refusal
    code, reason = refusal.code, refusal.reason
    if status == 401 or code == RefusalCode.UNAUTHORIZED:
        return _unauthorized(reason)
    if status == 409 or code in (RefusalCode.OTHER_INSTALLATION, RefusalCode.OTHER_INSTANCE):
        if code == RefusalCode.OTHER_INSTALLATION:
            text = (
                "this token belongs to another installation; create a token for this Bridge "
                "and run 'torca cloud connect'"
            )
        else:
            text = (
                "another connector is using this token; stop it first (the service lets a new "
                "one take over 2 minutes after the old one's last call)"
            )
        return OtherConnector(text, code=code, status=status)
    if status == 426 or code == RefusalCode.UPGRADE_REQUIRED:
        wanted = ", ".join(refusal.protocols or []) or "unknown"
        return UpgradeRequired(
            f"the service does not speak this torca's protocol (it speaks: {wanted}); "
            "upgrade torca",
            list(refusal.protocols or []),
        )
    if status == 429 or code == RefusalCode.RATE_LIMITED:
        wait = refusal.retry_after_s if refusal.retry_after_s is not None else 60
        return RateLimited(f"{call}: rate limited; retrying after {wait} s", float(wait))
    if status == 413 or code == RefusalCode.TOO_LARGE:
        return TooLarge(f"{call}: too large: {reason}", code=code, status=status)
    return Transient(f"{call}: refused ({status} {code}): {reason}", code=code, status=status)
