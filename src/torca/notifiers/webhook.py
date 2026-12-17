"""The ``webhook`` notification channel: POST each notice as JSON (SPEC §5.4).

The body is the :class:`~torca.plugins.Notification` dump plus ``schema``; the core has redacted
its text. The optional token is resolved at each send and goes only into the ``Authorization``
header. Log lines carry neither the URL nor the headers, which may hold credentials.
"""

from __future__ import annotations

import logging
from typing import Self

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from torca.plugins import CheckResult, Notification, SecretResolver

__all__ = ["SCHEMA", "WebhookNotifier"]

SCHEMA = "torca.notification/1"
_REF_PREFIXES = ("env:", "file:", "keyring:")
_log = logging.getLogger(__name__)


class WebhookNotifier:
    """POSTs once per notice; False on a non-2xx answer or any error. Redirects are not followed."""

    PLUGIN_NAME = "webhook"
    type = "webhook"

    class Config(BaseModel):
        """The keys of a ``[notify.channels.<c>]`` table with ``type = "webhook"``."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        url: str
        token: str = ""
        """A secret reference (``env:``, ``file:`` or ``keyring:``), sent as a bearer token."""
        timeout_s: float = Field(default=10, gt=0, allow_inf_nan=False)
        headers: dict[str, str] = Field(default_factory=dict)
        """Plain values only; secrets go in ``token``."""

        @field_validator("url")
        @classmethod
        def _http_url(cls, value: str) -> str:
            try:
                url = httpx.URL(value)
            except httpx.InvalidURL:
                url = None
            if url is None or url.scheme not in ("http", "https") or not url.host:
                raise ValueError("expected an http:// or https:// URL")
            return value

        @field_validator("token")
        @classmethod
        def _token_is_a_reference(cls, value: str) -> str:
            # The message must not repeat the value: it may be a secret pasted by mistake.
            if value and not value.startswith(_REF_PREFIXES):
                raise ValueError(
                    'expected a secret reference "env:NAME", "file:PATH" or "keyring:SERVICE/NAME"'
                )
            return value

        @model_validator(mode="after")
        def _one_authorization(self) -> Self:
            if self.token and any(k.lower() == "authorization" for k in self.headers):
                raise ValueError("set either token or an Authorization header, not both")
            return self

    def __init__(self, config: Config, *, resolver: SecretResolver | None = None) -> None:
        self._config = config
        self._resolver = resolver or SecretResolver()

    def send(self, n: Notification) -> bool:
        try:
            headers = httpx.Headers(self._config.headers)
            if self._config.token:
                token = self._resolver.resolve(self._config.token)
                headers["Authorization"] = f"Bearer {token.get_secret_value()}"
            # Streamed: only the status matters, so the answer's body is never read.
            with httpx.stream(
                "POST",
                self._config.url,
                json={"schema": SCHEMA, **n.model_dump(mode="json")},
                headers=headers,
                timeout=self._config.timeout_s,
            ) as response:
                status = response.status_code
                delivered = response.is_success
        except Exception as exc:  # a broken channel never breaks a flow
            # Only the type: a message may quote a header value or the URL.
            _log.warning("webhook notifier failed: %s", type(exc).__name__)
            return False
        if not delivered:
            _log.warning("webhook notifier failed: HTTP %s", status)
        return delivered

    def healthcheck(self) -> CheckResult:
        """Always ok: any request to the endpoint could create a notice there."""
        return CheckResult(ok=True, detail="not checked")
