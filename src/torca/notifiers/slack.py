"""The ``slack`` notification channel: POST each notice to a Slack incoming webhook (SPEC §5.4).

The webhook URL is the secret: the config holds a reference, the value is resolved at each use and
never appears in a log or in a :class:`~torca.plugins.CheckResult`. httpx logs the URL of every
request, so its records are dropped while this channel sends.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from contextvars import ContextVar
from typing import Any
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator

from torca.plugins import CheckResult, Notification, SecretResolver

__all__ = ["BUDGET_S", "SlackNotifier", "payload"]

BUDGET_S = 10.0
"""The longest one :meth:`SlackNotifier.send` should take, the retry and its wait included."""

_MAX_TEXT = 3000  # Slack's limit for the text of a section or context block
_SEVERITY = {
    "info": ":information_source: Info",
    "warning": ":warning: Warning",
    "error": ":rotating_light: Error",
}
_log = logging.getLogger(__name__)

_sending: ContextVar[bool] = ContextVar("torca_slack_sending", default=False)


def _hide_own_requests(record: logging.LogRecord) -> bool:
    return not _sending.get()


logging.getLogger("httpx").addFilter(_hide_own_requests)


def _escape(text: str) -> str:
    # Slack's three control characters; this also keeps "<!channel>" in a notice from pinging.
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _clip(text: str, limit: int = _MAX_TEXT) -> str:
    if len(text) <= limit:
        return text
    return re.sub(r"&[a-z]{0,3}$", "", text[: limit - 1]) + "…"  # never half an entity


def _links(links: dict[str, str]) -> str:
    """``<url|label>`` entries, as many whole ones as fit in one block."""
    out = ""
    for label, url in links.items():
        target = _escape(url.replace("<", "%3C").replace(">", "%3E").replace("|", "%7C"))
        item = f"<{target}|{_escape(label)}>"
        joined = f"{out} · {item}" if out else item
        if len(joined) <= _MAX_TEXT:
            out = joined
    return out


def _mrkdwn(text: str) -> dict[str, str]:
    return {"type": "mrkdwn", "text": text}


def payload(n: Notification) -> dict[str, Any]:
    """The webhook message for ``n``: the title as ``text`` and the same notice as blocks."""
    title = _escape(n.title)
    blocks: list[dict[str, Any]] = [
        {"type": "section", "text": _mrkdwn(_clip(f"*{title}*"))},
        {"type": "context", "elements": [_mrkdwn(_SEVERITY[n.severity])]},
    ]
    if n.body_md.strip():
        blocks.append({"type": "section", "text": _mrkdwn(_clip(_escape(n.body_md)))})
    if links := _links(n.links):
        blocks.append({"type": "context", "elements": [_mrkdwn(links)]})
    return {"text": _clip(title), "blocks": blocks}


def _has_url_shape(url: str) -> bool:
    if any(c.isspace() or not c.isprintable() for c in url):
        return False
    try:
        parts = urlsplit(url)
        _ = parts.port  # raises for a port that is not a number
    except ValueError:
        return False
    return parts.scheme == "https" and bool(parts.hostname) and len(parts.path) > 1


def _retry_after(response: httpx.Response) -> int | None:
    """The wait in seconds that a 429 or 503 answer asks for, if it gives one."""
    value = response.headers.get("retry-after", "").strip()
    if response.status_code not in (429, 503) or not re.fullmatch(r"[0-9]{1,6}", value):
        return None
    return int(value)


class SlackNotifier:
    """Posts one message per notice; False on a non-2xx answer or a network error."""

    PLUGIN_NAME = "slack"
    type = "slack"

    class Config(BaseModel):
        """The keys of a ``[notify.channels.<c>]`` table with ``type = "slack"``."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        webhook_url: str
        """A secret reference to the incoming webhook URL, never the URL itself."""
        timeout_s: float = Field(default=10, gt=0, le=BUDGET_S)

        @field_validator("webhook_url")
        @classmethod
        def _is_reference(cls, value: str) -> str:
            scheme, _, rest = value.partition(":")
            if scheme not in ("env", "file", "keyring") or not rest:
                # The message must not repeat the value: it may be the URL itself.
                raise ValueError(
                    'expected a secret reference "env:NAME", "file:PATH" or '
                    '"keyring:SERVICE/NAME", never the webhook URL itself'
                )
            return value

    def __init__(
        self,
        config: Config,
        *,
        resolver: SecretResolver | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._resolver = resolver or SecretResolver()
        self._sleep = sleep
        self._clock = clock

    def _url(self) -> str:
        """The webhook URL; raises ``ValueError`` without repeating it."""
        url = self._resolver.resolve(self._config.webhook_url).get_secret_value()
        if not _has_url_shape(url):
            raise ValueError("the webhook URL is not an https URL with a path")
        return url

    def send(self, n: Notification) -> bool:
        try:
            url = self._url()
        except ValueError as exc:  # includes SecretError; neither message holds the value
            _log.warning("slack notifier cannot send: %s", exc)
            return False
        token = _sending.set(True)
        try:
            return self._post(url, payload(n))
        except Exception as exc:  # a broken channel never breaks a flow
            # Only the type: the message of an HTTP error may hold the URL.
            _log.warning("slack notifier failed: %s", type(exc).__name__)
            return False
        finally:
            _sending.reset(token)

    def _post(self, url: str, message: dict[str, Any]) -> bool:
        deadline = self._clock() + BUDGET_S
        with httpx.Client() as client:
            response = client.post(url, json=message, timeout=self._config.timeout_s)
            wait = _retry_after(response)
            if wait is not None and wait < deadline - self._clock():
                self._sleep(wait)
                left = deadline - self._clock()
                if left > 0:
                    timeout = min(self._config.timeout_s, left)
                    response = client.post(url, json=message, timeout=timeout)
        if not response.is_success:
            _log.warning("slack notifier failed: HTTP %s", response.status_code)
        return response.is_success

    def healthcheck(self) -> CheckResult:
        """Resolve the reference and check the URL's shape; nothing is sent."""
        try:
            self._url()
        except ValueError as exc:
            return CheckResult(ok=False, detail=str(exc))
        return CheckResult(
            ok=True,
            detail="webhook URL shape is valid; nothing was sent (Slack has no dry-run endpoint)",
        )
