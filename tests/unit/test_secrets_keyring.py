"""``keyring:`` secret references."""

import sys
from collections.abc import Iterator

import keyring
import pytest
from keyring.backend import KeyringBackend

from torca.config.secrets import SecretError, SecretResolver
from torca.redact import Redactor

SECRET = "FAKE-keyring-value-0123456789"  # noqa: S105 - a fake value


class MemoryKeyring(KeyringBackend):
    priority = 1

    def __init__(self) -> None:
        super().__init__()
        self.entries: dict[tuple[str, str], str] = {}

    def get_password(self, service: str, username: str) -> str | None:
        return self.entries.get((service, username))

    def set_password(self, service: str, username: str, password: str) -> None:
        self.entries[service, username] = password

    def delete_password(self, service: str, username: str) -> None:
        del self.entries[service, username]


@pytest.fixture
def backend() -> Iterator[MemoryKeyring]:
    before = keyring.get_keyring()
    memory = MemoryKeyring()
    keyring.set_keyring(memory)
    yield memory
    keyring.set_keyring(before)


def test_keyring_ref_resolves(backend: MemoryKeyring) -> None:
    backend.set_password("torca", "gh", SECRET)
    redactor = Redactor()
    value = SecretResolver(redactor=redactor).resolve("keyring:torca/gh")
    assert value.get_secret_value() == SECRET
    assert value.ref == "keyring:torca/gh"
    assert SECRET not in redactor.redact(f"token {SECRET}")


def test_missing_entry_error(backend: MemoryKeyring) -> None:
    with pytest.raises(SecretError, match=r"keyring:torca/gh.*not found in the keyring"):
        SecretResolver().resolve("keyring:torca/gh")


def test_no_package_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "keyring", None)  # makes ``import keyring`` fail
    with pytest.raises(SecretError, match=r"torca-cli\[keyring\]"):
        SecretResolver().resolve("keyring:torca/gh")


@pytest.mark.parametrize("ref", ["keyring:", "keyring:torca", "keyring:/gh", "keyring:torca/"])
def test_malformed_ref(ref: str) -> None:
    with pytest.raises(SecretError, match="SERVICE/NAME"):
        SecretResolver().resolve(ref)


def test_backend_error_is_a_secret_error(
    backend: MemoryKeyring, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(service: str, username: str) -> str:
        raise RuntimeError(SECRET)

    monkeypatch.setattr(backend, "get_password", broken)
    with pytest.raises(SecretError, match="cannot read the keyring") as caught:
        SecretResolver().resolve("keyring:torca/gh")
    assert SECRET not in str(caught.value)
