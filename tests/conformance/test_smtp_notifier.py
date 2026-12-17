"""The notifier conformance suite for ``smtp``, with a local ``aiosmtpd`` server.

The session is the real one: STARTTLS with a verified (throwaway) certificate, then login.
"""

import asyncio
import datetime as dt
import ipaddress
import socket
import ssl
from collections.abc import Iterator
from email import message_from_bytes, policy
from pathlib import Path
from typing import Any

import pytest
from aiosmtpd.controller import Controller
from aiosmtpd.smtp import AuthResult, LoginPassword
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from torca.notifiers.smtp import SmtpNotifier
from torca.plugins import Notification, SecretResolver
from torca.testing.conformance.notifier import NotifierConformance

PASSWORD = "FAKE-smtp-password-5d1f"  # noqa: S105


@pytest.fixture(scope="module")
def certificate(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """A self-signed certificate for 127.0.0.1 and its key, as PEM files."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    folder = tmp_path_factory.mktemp("tls")
    cert_file, key_file = folder / "cert.pem", folder / "key.pem"
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return cert_file, key_file


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _Inbox:
    """Keeps what arrives; ``fail`` answers the message with a server error instead."""

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.messages: list[dict[str, Any]] = []

    async def handle_DATA(self, server, session, envelope) -> str:
        if self.fail:
            return "451 FAKE server error"
        msg = message_from_bytes(envelope.content, policy=policy.default)
        self.messages.append({"subject": str(msg["Subject"]), "body": msg.get_content()})
        return "250 OK"

    async def handle_NOOP(self, server, session, envelope, arg) -> str:
        return "451 FAKE server error" if self.fail else "250 OK"


def _authenticate(server, session, envelope, mechanism, auth_data) -> AuthResult:
    ok = isinstance(auth_data, LoginPassword) and auth_data == LoginPassword(
        b"torca", PASSWORD.encode()
    )
    return AuthResult(success=ok)


class TestSmtpNotifier(NotifierConformance):
    """The endpoint is an SMTP server that offers STARTTLS and requires a login."""

    @pytest.fixture(autouse=True)
    def _server(
        self, certificate: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
    ) -> Iterator[None]:
        # Trusted by ssl.create_default_context(), which the notifier uses.
        monkeypatch.setenv("SSL_CERT_FILE", str(certificate[0]))
        self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.tls.load_cert_chain(*certificate)
        self.servers: list[Controller] = []
        self.silent: list[socket.socket] = []
        self.inbox = _Inbox()
        yield
        for server in self.servers:
            server.stop()
        for listener in self.silent:
            listener.close()

    def _serve(self, inbox: _Inbox) -> int:
        server = Controller(
            inbox,
            hostname="127.0.0.1",
            port=_free_port(),
            loop=asyncio.new_event_loop(),
            tls_context=self.tls,
            require_starttls=True,
            authenticator=_authenticate,
            auth_required=True,
        )
        server.start()
        self.servers.append(server)
        return int(server.port)

    def _notifier(self, port: int, **update: Any) -> SmtpNotifier:
        config = SmtpNotifier.Config(
            host="127.0.0.1",
            port=port,
            user="torca",
            password="env:SMTP_PASSWORD",  # noqa: S106
            from_addr="torca@example.org",
            to=["ops@example.org"],
            timeout_s=1,
            **update,
        )
        return SmtpNotifier(config, resolver=SecretResolver(environ={"SMTP_PASSWORD": PASSWORD}))

    def make_notifier(self) -> SmtpNotifier:
        return self._notifier(self._serve(self.inbox))

    def make_failing_notifier(self) -> SmtpNotifier:
        if self.failure == "refused":
            return self._notifier(_free_port())
        if self.failure == "http_500":
            return self._notifier(self._serve(_Inbox(fail=True)))
        listener = socket.create_server(("127.0.0.1", 0))  # accepts, never greets
        self.silent.append(listener)
        return self._notifier(listener.getsockname()[1])

    def delivered(self) -> list[dict[str, Any]]:
        return self.inbox.messages

    def test_healthcheck_of_working_server_is_ok(self) -> None:
        result = self.make_notifier().healthcheck()
        assert result.ok, result.detail

    def test_no_plain_text_fallback_without_starttls(self) -> None:
        server = Controller(self.inbox, hostname="127.0.0.1", port=_free_port())
        server.start()
        self.servers.append(server)
        notice = Notification(kind="blocked", severity="info", title="t", dedup_key="k")
        assert self._notifier(server.port).send(notice) is False
        assert self.inbox.messages == []

    def test_untrusted_certificate_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("SSL_CERT_FILE")
        assert self.make_notifier().healthcheck().ok is False
