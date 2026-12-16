import os
import pickle
from pathlib import Path

import pytest

from torca.config.secrets import SecretError, SecretResolver, SecretValue
from torca.redact import REDACTED, Redactor, get_redactor

SECRET = "FAKE" + "-secret-value-0123456789"


def _write(path: Path, content: str, mode: int) -> Path:
    path.write_text(content)
    path.chmod(mode)
    return path


@pytest.mark.parametrize(
    ("kind", "mode", "expected", "error"),
    [
        pytest.param("env", None, SECRET, None, id="env"),
        pytest.param("file", 0o600, SECRET, None, id="file-0600"),
        pytest.param("file", 0o400, SECRET, None, id="file-0400"),
        pytest.param("file", 0o644, None, "mode 0644 is too open", id="file-0644-refused"),
        pytest.param("file", 0o640, None, "mode 0640 is too open", id="file-0640-refused"),
        pytest.param("env-missing", None, None, "env:TORCA_TEST_MISSING", id="env-missing"),
        pytest.param("file-missing", None, None, "cannot open", id="file-missing"),
        pytest.param("file-empty", 0o600, None, "empty", id="file-empty"),
        pytest.param("file-dir", None, None, "not a regular file", id="file-directory"),
        pytest.param("keyring", None, None, "unsupported secret scheme 'keyring'", id="keyring"),
        pytest.param("cmd", None, None, "unsupported secret scheme 'cmd'", id="cmd"),
        pytest.param("bare", None, None, "not a secret reference", id="no-scheme"),
    ],
)
def test_secret_resolve(
    tmp_path: Path, kind: str, mode: int | None, expected: str | None, error: str | None
) -> None:
    redactor = Redactor()
    resolver = SecretResolver(environ={"TORCA_TEST_SECRET": SECRET}, redactor=redactor)
    path = tmp_path / "secret"
    ref = {
        "env": "env:TORCA_TEST_SECRET",
        "env-missing": "env:TORCA_TEST_MISSING",
        "file-missing": f"file:{tmp_path / 'nope'}",
        "file-dir": f"file:{tmp_path}",
        "keyring": "keyring:torca/anthropic",
        "cmd": "cmd:pass show torca",
        "bare": SECRET,
    }.get(kind, f"file:{path}")
    if kind == "file-empty":
        _write(path, "\n", 0o600)
    elif kind == "file":
        assert mode is not None
        _write(path, SECRET + "\n", mode)

    if error is None:
        value = resolver.resolve(ref)
        assert value.get_secret_value() == expected
        assert value.ref == ref
        return
    with pytest.raises(SecretError, match=error) as info:
        resolver.resolve(ref)
    message = str(info.value)
    assert SECRET not in message
    if kind.startswith("file") and kind != "file-dir":
        assert str(path if kind != "file-missing" else tmp_path / "nope") in message


def test_file_secret_expands_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    _write(tmp_path / "token", SECRET, 0o600)
    value = SecretResolver(redactor=Redactor()).resolve("file:~/token")
    assert value.get_secret_value() == SECRET


def test_resolved_values_are_registered(tmp_path: Path) -> None:
    redactor = Redactor()
    resolver = SecretResolver(environ={"A": SECRET}, redactor=redactor)
    resolver.resolve("env:A")
    assert redactor.redact(f"x {SECRET} y") == f"x {REDACTED} y"


def test_default_resolver_registers_with_process_redactor() -> None:
    secret = "FAKE" + "-process-wide-9876"
    SecretResolver(environ={"B": secret}).resolve("env:B")
    assert get_redactor().redact(secret) == REDACTED


def test_secret_value_repr_hidden() -> None:
    value = SecretValue(SECRET, "env:TORCA_TEST_SECRET")
    for text in (repr(value), str(value), f"{value}", format(value), f"{value!r}", repr([value])):
        assert SECRET not in text
        assert "FAKE" not in text
    assert "env:TORCA_TEST_SECRET" in repr(value)
    assert value.get_secret_value() == SECRET
    with pytest.raises(TypeError):
        pickle.dumps(value)


def test_secret_value_equality() -> None:
    assert SecretValue(SECRET, "env:A") == SecretValue(SECRET, "file:/x")
    assert SecretValue(SECRET, "env:A") != SecretValue(SECRET + "x", "env:A")
    assert len({SecretValue(SECRET, "env:A"), SecretValue(SECRET, "env:B")}) == 1


@pytest.mark.skipif(os.geteuid() == 0, reason="root can read any file")
def test_unreadable_file_names_path(tmp_path: Path) -> None:
    path = _write(tmp_path / "secret", SECRET, 0o000)
    with pytest.raises(SecretError, match="cannot open") as info:
        SecretResolver(redactor=Redactor()).resolve(f"file:{path}")
    assert str(path) in str(info.value)
