"""The ``ntfy`` notification channel: phone push through an ntfy server (SPEC §5.4).

A notice is one ``POST <url>/<topic>`` with the Markdown body as the message and the rest in ntfy's
headers. ``token`` is a secret reference, resolved at each use and sent as a bearer token. Only the
status code or the type of an error is logged, never a header or the text of an exception.
"""

from __future__ import annotations

import base64
import logging
from typing import Annotated

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator

from torca.config.schema import SecretRef
from torca.plugins import CheckResult, Notification, SecretResolver

__all__ = ["MAX_BODY_BYTES", "NtfyNotifier"]

MAX_BODY_BYTES = 4096
"""ntfy's default message limit; a longer body would become an attachment or be refused."""

_PRIORITY = {"error": "5", "warning": "4", "info": "3"}
_CUT = "\n…"
_log = logging.getLogger(__name__)


def _header(value: str) -> str:
    """``value`` as one header line; text outside ASCII as an RFC 2047 word, which ntfy decodes."""
    line = "".join(c if c.isprintable() else " " for c in value).strip()
    if line.isascii():
        return line
    return f"=?utf-8?b?{base64.b64encode(line.encode()).decode()}?="


def _body(text: str) -> bytes:
    """``text`` as UTF-8, cut to :data:`MAX_BODY_BYTES` at a character boundary."""
    data = text.encode(errors="replace")
    if len(data) <= MAX_BODY_BYTES:
        return data
    end = MAX_BODY_BYTES - len(_CUT.encode())
    return (data[:end].decode(errors="ignore") + _CUT).encode()


class NtfyNotifier:
    """Publishes each notice to one ntfy topic; False when the server does not accept it."""

    PLUGIN_NAME = "ntfy"
    type = "ntfy"

    class Config(BaseModel):
        """The keys of a ``[notify.channels.<c>]`` table with ``type = "ntfy"``."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        url: str
        """The server, for example ``http://127.0.0.1:8090``."""
        topic: Annotated[str, Field(pattern=r"^[-_A-Za-z0-9]{1,64}$")]
        token: SecretRef = ""
        """A secret reference (``env:NAME``, ``file:PATH``, …), never the token itself."""
        timeout_s: Annotated[float, Field(gt=0, allow_inf_nan=False)] = 10

        @field_validator("url")
        @classmethod
        def _server_url(cls, value: str) -> str:
            try:
                url = httpx.URL(value)
            except httpx.InvalidURL:
                raise ValueError("not a valid URL") from None
            if url.scheme not in ("http", "https") or not url.host:
                raise ValueError("must be an http:// or https:// address")
            if url.userinfo or url.query or url.fragment:
                raise ValueError("must hold no user name, password, query or fragment")
            return value.rstrip("/")

    def __init__(self, config: Config, *, resolver: SecretResolver | None = None) -> None:
        self._config = config
        self._resolver = resolver or SecretResolver()

    def _auth(self) -> dict[str, str]:
        if not self._config.token:
            return {}
        secret = self._resolver.resolve(self._config.token)
        return {"Authorization": f"Bearer {secret.get_secret_value()}"}

    def send(self, n: Notification) -> bool:
        try:
            headers = {
                "Title": _header(n.title),
                "Priority": _PRIORITY[n.severity],
                "Tags": n.kind,
                "Markdown": "yes",
                **self._auth(),
            }
            if n.links:
                headers["Click"] = _header(next(iter(n.links.values())))
            response = httpx.post(
                f"{self._config.url}/{self._config.topic}",
                content=_body(n.body_md),
                headers=headers,
                timeout=self._config.timeout_s,
            )
        except Exception as exc:  # a broken channel never breaks a flow
            _log.warning("ntfy notifier failed: %s", type(exc).__name__)
            return False
        if not response.is_success:
            _log.warning("ntfy notifier failed: HTTP %s", response.status_code)
            return False
        return True

    def healthcheck(self) -> CheckResult:
        """Is the server up and the token reference resolvable. Publishes nothing."""
        try:
            response = httpx.get(
                f"{self._config.url}/v1/health",
                headers=self._auth(),
                timeout=self._config.timeout_s,
            )
            if not response.is_success:
                return CheckResult(ok=False, detail=f"ntfy: HTTP {response.status_code}")
            healthy = response.json()["healthy"] is True
        except Exception as exc:
            return CheckResult(ok=False, detail=f"ntfy: {type(exc).__name__}")
        return CheckResult(ok=healthy, detail="ntfy: healthy" if healthy else "ntfy: unhealthy")
