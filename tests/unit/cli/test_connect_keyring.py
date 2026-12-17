"""``torca connect github --keyring``."""

from collections.abc import Iterator
from pathlib import Path

import keyring
import pytest
import respx
from keyring.backend import KeyringBackend
from keyring.backends import fail, null
from typer.testing import CliRunner, Result

from torca.cli.main import app
from torca.config.load import load_config
from torca.control import connect as control

API = "https://api.github.com"
TOKEN = "ghp_" + "FAKE" + "0123456789abcdefghijklmnopqrstuv"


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


@pytest.fixture
def github() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_called=False) as router:
        router.get(f"{API}/user").respond(200, json={"login": "octo-maintainer"})
        yield router


def run(*args: str, token: str = TOKEN) -> Result:
    command = ["connect", "github", "--token-stdin", "--keyring", *args]
    return CliRunner().invoke(app, command, input=token)


def test_connect_writes_keyring_ref(
    config_folder: Path, backend: MemoryKeyring, github: respx.MockRouter
) -> None:
    result = run("--name", "gh")
    assert result.exit_code == 0, result.output
    assert backend.entries == {("torca", "gh"): TOKEN}
    assert load_config().publishers["gh"].token == "keyring:torca/gh"  # noqa: S105 - a reference
    assert [p.name for p in config_folder.rglob("*")] == ["torca.toml"]
    assert TOKEN not in (config_folder / "torca.toml").read_text()
    assert TOKEN not in result.output


@pytest.mark.parametrize("backend_type", [fail.Keyring, null.Keyring])
def test_no_backend_error_hint(
    config_folder: Path,
    backend: MemoryKeyring,
    github: respx.MockRouter,
    backend_type: type[KeyringBackend],
) -> None:
    keyring.set_keyring(backend_type())
    result = run()
    assert result.exit_code == 4, result.output
    assert "cannot use the OS keyring" in result.output
    assert "without --keyring" in result.output
    assert TOKEN not in result.output
    assert list(config_folder.iterdir()) == []


def test_existing_entry_needs_force(
    config_folder: Path, backend: MemoryKeyring, github: respx.MockRouter
) -> None:
    backend.set_password("torca", "gh", "FAKE-old")
    assert run().exit_code == 5
    assert backend.entries == {("torca", "gh"): "FAKE-old"}
    assert list(config_folder.iterdir()) == []
    assert run("--force").exit_code == 0
    assert backend.entries == {("torca", "gh"): TOKEN}


@pytest.mark.parametrize("previous", [None, "FAKE-old"])
def test_config_write_failure_restores_keyring(
    config_folder: Path,
    backend: MemoryKeyring,
    github: respx.MockRouter,
    monkeypatch: pytest.MonkeyPatch,
    previous: str | None,
) -> None:
    if previous is not None:
        backend.set_password("torca", "gh", previous)

    def full(path: Path, data: bytes, mode: int) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(control, "_write_atomic", full)
    result = run("--force")
    assert result.exit_code == 1, result.output
    assert backend.get_password("torca", "gh") == previous
