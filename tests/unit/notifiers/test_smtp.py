"""The ``smtp`` notifier: the message, the config and what is logged."""

import logging
import smtplib
from email.message import EmailMessage
from typing import Any, ClassVar

import pytest
from pydantic import ValidationError

from torca.notifiers.smtp import SmtpNotifier
from torca.plugins import Notification, SecretResolver

PASSWORD = "FAKE-smtp-password-5d1f"  # noqa: S105
BASE: dict[str, Any] = {
    "host": "127.0.0.1",
    "from_addr": "torca@example.org",
    "to": ["ops@example.org", "dev@example.com"],
}


def _notice(**update: Any) -> Notification:
    values: dict[str, Any] = {
        "kind": "blocked",
        "severity": "warning",
        "title": "ticket 7 blocked",
        "body_md": "Verify **failed**.",
        "links": {"ticket": "http://127.0.0.1:4210/t/7"},
        "facts": {"project": "example-org/app"},
        "dedup_key": "t7",
    }
    return Notification(**(values | update))


class _FakeSMTP:
    """Stands in for ``smtplib.SMTP``; ``fail`` is raised by ``login``."""

    sent: ClassVar[list[EmailMessage]]
    fail: ClassVar[Exception | None] = None
    refused: ClassVar[dict[str, tuple[int, bytes]]] = {}

    def __init__(self, host: str, port: int, **kwargs: Any) -> None:
        pass

    def starttls(self, **kwargs: Any) -> None:
        pass

    def login(self, user: str, password: str) -> None:
        if self.fail:
            raise self.fail

    def send_message(self, msg: EmailMessage) -> dict[str, tuple[int, bytes]]:
        type(self).sent.append(msg)
        return self.refused

    def noop(self) -> tuple[int, bytes]:
        return 250, b"OK"

    def quit(self) -> None:
        raise smtplib.SMTPServerDisconnected("FAKE gone")

    def close(self) -> None:
        pass


@pytest.fixture
def smtp(monkeypatch: pytest.MonkeyPatch) -> type[_FakeSMTP]:
    class Fake(_FakeSMTP):
        sent: ClassVar[list[EmailMessage]] = []

    monkeypatch.setattr(smtplib, "SMTP", Fake)
    return Fake


def _notifier(**update: Any) -> SmtpNotifier:
    config = SmtpNotifier.Config(**(BASE | update))
    return SmtpNotifier(config, resolver=SecretResolver(environ={"SMTP_PASSWORD": PASSWORD}))


def test_message_shape(smtp: type[_FakeSMTP]) -> None:
    # A failing QUIT after the message was accepted is still a delivery.
    assert _notifier().send(_notice(title="ticket 7\r\nblocked")) is True
    (msg,) = smtp.sent
    assert msg["Subject"] == "[torca] ticket 7 blocked"
    assert msg["From"] == "torca@example.org"
    assert msg["To"] == "ops@example.org, dev@example.com"
    assert msg["Date"]
    assert msg["Message-ID"].endswith("@example.org>")
    assert msg.get_content_type() == "text/plain"
    assert msg.get_content() == (
        "Verify **failed**.\n\nticket: http://127.0.0.1:4210/t/7\n\nproject: example-org/app\n"
    )


def test_partly_refused_message_counts_as_delivered(
    smtp: type[_FakeSMTP], caplog: pytest.LogCaptureFixture
) -> None:
    # True starts the cooldown: the accepted recipients are not mailed again at every recurrence.
    smtp.refused = {"dev@example.com": (550, b"no")}
    assert _notifier().send(_notice()) is True
    assert "refused 1 of 2 recipients" in caplog.text


def test_message_refused_for_every_recipient_returns_false(
    smtp: type[_FakeSMTP], monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(self: _FakeSMTP, msg: EmailMessage) -> None:
        raise smtplib.SMTPRecipientsRefused({})

    monkeypatch.setattr(smtp, "send_message", refuse)
    assert _notifier().send(_notice()) is False


@pytest.mark.parametrize(
    "error",
    [
        smtplib.SMTPAuthenticationError(535, f"bad password {PASSWORD}".encode()),
        ValueError(f"cannot encode {PASSWORD}"),
    ],
)
def test_password_not_logged(
    smtp: type[_FakeSMTP], caplog: pytest.LogCaptureFixture, error: Exception
) -> None:
    smtp.fail = error
    notifier = _notifier(user="torca", password="env:SMTP_PASSWORD")  # noqa: S106
    with caplog.at_level(logging.DEBUG):
        assert notifier.send(_notice()) is False
        health = notifier.healthcheck()
    assert health.ok is False
    assert type(error).__name__ in caplog.text
    assert PASSWORD not in caplog.text + health.detail


def test_unset_secret_returns_false(smtp: type[_FakeSMTP]) -> None:
    notifier = _notifier(user="torca", password="env:NOT_SET")  # noqa: S106
    assert notifier.send(_notice()) is False
    assert smtp.sent == []


def test_ssl_and_starttls_exclusive() -> None:
    with pytest.raises(ValidationError, match="exclusive"):
        SmtpNotifier.Config(**BASE, ssl=True, starttls=True)
    assert SmtpNotifier.Config(**BASE, ssl=True).starttls is False
    assert SmtpNotifier.Config(**BASE).starttls is True


@pytest.mark.parametrize(
    "update",
    [{"password": PASSWORD, "user": "torca"}, {"user": "torca"}, {"to": []}],
)
def test_bad_config_is_refused_without_echoing_it(update: dict[str, Any]) -> None:
    with pytest.raises(ValidationError) as info:
        SmtpNotifier.Config(**(BASE | update))
    assert PASSWORD not in str(info.value)
