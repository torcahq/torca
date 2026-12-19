"""The job process's second redaction pass over ``logs/console.log`` fails closed (PR 218)."""

from __future__ import annotations

from pathlib import Path

import pytest

from torca.core import job
from torca.core.job import CONSOLE_NOT_REDACTED, redact_console
from torca.redact import REDACTED, Redactor

SECRET = "FAKE" + "-console-secret-1618"


@pytest.fixture
def redactor(monkeypatch: pytest.MonkeyPatch) -> Redactor:
    r = Redactor()
    r.register(SECRET)
    monkeypatch.setattr("torca.redact._DEFAULT", r)
    return r


def test_console_is_redacted_with_the_job_secrets(tmp_path: Path, redactor: Redactor) -> None:
    f = tmp_path / "console.log"
    f.write_text(f"[out 1] {SECRET}\n")
    redact_console(f)
    assert f.read_text() == f"[out 1] {REDACTED}\n"


def test_missing_console_is_fine(tmp_path: Path, redactor: Redactor) -> None:
    redact_console(tmp_path / "console.log")
    assert not (tmp_path / "console.log").exists()


def test_a_failed_redaction_replaces_the_file(
    tmp_path: Path, redactor: Redactor, monkeypatch: pytest.MonkeyPatch
) -> None:
    f = tmp_path / "console.log"
    f.write_text(f"[out 1] {SECRET}\n")

    def fail(*_a: object, **_k: object) -> bool:
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(job, "redact_file", fail)
    redact_console(f)
    assert f.read_text() == CONSOLE_NOT_REDACTED


def test_a_symlinked_console_is_replaced_not_followed(tmp_path: Path, redactor: Redactor) -> None:
    secrets = tmp_path / "secrets.env"
    secrets.write_text(f"PW={SECRET}\n")
    f = tmp_path / "console.log"
    f.symlink_to(secrets)
    redact_console(f)
    assert not f.is_symlink()
    assert f.read_text() == CONSOLE_NOT_REDACTED
    assert secrets.read_text() == f"PW={SECRET}\n"
