"""The ``smtp`` notification channel: one plain-text e-mail per notice (SPEC §5.4).

Works with any SMTP server: STARTTLS (the default), TLS from the first byte (``ssl = true``) or,
for a relay on the same machine, neither. The server's certificate is always verified. The
password is a secret reference, resolved at the moment of use and never logged.
"""

from __future__ import annotations

import contextlib
import logging
import smtplib
import ssl
from collections.abc import Iterator
from email.message import EmailMessage
from email.utils import formatdate, make_msgid, parseaddr
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from torca.plugins import CheckResult, Notification, SecretResolver

__all__ = ["SmtpNotifier"]

_log = logging.getLogger(__name__)


class SmtpNotifier:
    """Sends each notice to every address in ``to``.

    False on any error; True once the server accepts the message for at least one of them.
    """

    PLUGIN_NAME = "smtp"
    type = "smtp"

    class Config(BaseModel):
        """The keys of a ``[notify.channels.<c>]`` table with ``type = "smtp"``."""

        model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

        host: str = Field(min_length=1)
        port: int = Field(default=587, ge=1, le=65535)
        starttls: bool = True
        """Off by default when ``ssl`` is true."""
        ssl: bool = False
        user: str = ""
        password: str = ""
        """A secret reference (``env:``, ``file:`` or ``keyring:``), never the password itself."""
        from_addr: str = Field(min_length=1)
        to: list[str] = Field(min_length=1)
        timeout_s: float = Field(default=10, gt=0)

        @field_validator("password")
        @classmethod
        def _is_reference(cls, value: str) -> str:
            scheme, _, rest = value.partition(":")
            if value and not (scheme in ("env", "file", "keyring") and rest):
                # Never repeat the value: it may be the password itself.
                raise ValueError(
                    'expected a secret reference "env:NAME", "file:PATH" or "keyring:SERVICE/NAME"'
                )
            return value

        @model_validator(mode="after")
        def _consistent(self) -> Self:
            if self.ssl and self.starttls:
                if "starttls" in self.model_fields_set:
                    raise ValueError("ssl and starttls are exclusive; set one of them")
                self.starttls = False
            if bool(self.user) != bool(self.password):
                raise ValueError("user and password go together; set both or neither")
            return self

    def __init__(self, config: Config, *, resolver: SecretResolver | None = None) -> None:
        self._config = config
        self._resolver = resolver or SecretResolver()

    @contextlib.contextmanager
    def _session(self) -> Iterator[smtplib.SMTP]:
        """A connected, encrypted (as configured) and logged-in session."""
        c = self._config
        # Resolved first: a missing secret needs no connection.
        password = self._resolver.resolve(c.password) if c.password else None
        client: smtplib.SMTP
        if c.ssl:
            client = smtplib.SMTP_SSL(
                c.host, c.port, timeout=c.timeout_s, context=ssl.create_default_context()
            )
        else:
            client = smtplib.SMTP(c.host, c.port, timeout=c.timeout_s)
        try:
            if c.starttls:
                # Without a context, smtplib does not verify the certificate. A server that offers
                # no STARTTLS raises here: the login is never sent in clear text instead.
                client.starttls(context=ssl.create_default_context())
            if password is not None:
                client.login(c.user, password.get_secret_value())
            yield client
            # What was asked for is done; a failing goodbye does not undo it.
            with contextlib.suppress(OSError):
                client.quit()
        finally:
            client.close()

    def _message(self, n: Notification) -> EmailMessage:
        c = self._config
        msg = EmailMessage()
        # A header is one line.
        msg["Subject"] = f"[torca] {' '.join(n.title.split())}"
        msg["From"] = c.from_addr
        msg["To"] = ", ".join(c.to)
        msg["Date"] = formatdate(localtime=True)
        # The sender's domain, so that the machine's host name is not put into the message.
        domain = parseaddr(c.from_addr)[1].rpartition("@")[2]
        msg["Message-ID"] = make_msgid(domain=domain or "localhost")
        parts = [n.body_md] if n.body_md else []
        for items in (n.links, n.facts):
            if items:
                parts.append("\n".join(f"{name}: {value}" for name, value in items.items()))
        msg.set_content("\n\n".join(parts) + "\n")
        return msg

    def send(self, n: Notification) -> bool:
        try:
            message = self._message(n)
            with self._session() as client:
                refused = client.send_message(message)
        except Exception as exc:  # a broken channel never breaks a flow
            _log.warning("smtp notifier failed: %s", _describe(exc))
            return False
        if refused:
            _log.warning(
                "smtp notifier: the server refused %d of %d recipients",
                len(refused),
                len(self._config.to),
            )
        # Accepted for at least one recipient (a full refusal raises), so it is delivered:
        # False would hold off the cooldown and mail the others again at every recurrence.
        return True

    def healthcheck(self) -> CheckResult:
        c = self._config
        try:
            with self._session() as client:
                code, _ = client.noop()
        except Exception as exc:
            return CheckResult(ok=False, detail=f"{c.host}:{c.port}: {_describe(exc)}")
        return CheckResult(ok=code == 250, detail=f"{c.host}:{c.port}: NOOP {code}")


def _describe(exc: Exception) -> str:
    """The error's type and SMTP code only: its text may quote what was sent, password included."""
    code = getattr(exc, "smtp_code", None)
    return type(exc).__name__ + (f" ({code})" if code is not None else "")
