"""The ``code_store`` check of ``torca worker check``, with a stub ``ssh`` on ``PATH``."""

import os
from pathlib import Path

import pytest

from torca.config.schema import HostConfig
from torca.host import checks
from torca.host.checks import HostCheck, accepting, code_store

URL = "ssh://git@bridge.example.internal/srv/repos/app.git"
KEY_TEXT = "PRIVATE-KEY-CONTENTS"


def stub_ssh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    ssh = folder / "ssh"
    ssh.write_text(f"#!/bin/sh\n{script}\n")
    ssh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.delenv("GIT_SSH_COMMAND", raising=False)


def fails(*lines: str) -> str:
    echoes = "\n".join(f'echo "{line}" >&2' for line in lines)
    return f"{echoes}\nexit 255"


def check(tmp_path: Path, *repos: str) -> HostCheck:
    key = tmp_path / "id_torca"
    key.write_text(f"{KEY_TEXT}\n")
    host = HostConfig.model_validate(
        {"name": "h1", "allowed_repos": list(repos), "repos": {"ssh_key": str(key)}}
    )
    result = code_store(host)
    assert result.name == "code_store"
    assert not result.hard
    assert accepting([result])
    assert KEY_TEXT not in result.detail
    return result


def test_reachable_ok(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # An empty ref advertisement: what an empty repository answers.
    stub_ssh(tmp_path, monkeypatch, "printf 0000\ncat >/dev/null")
    other = "ssh://bridge.example.internal:2222/~/repos/lib.git"
    result = check(tmp_path, URL, other, URL)
    assert result.ok, result.detail
    assert result.detail == f"{URL}: ok; {other}: ok"


def test_permission_denied_hint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_ssh(tmp_path, monkeypatch, fails("git@bridge: Permission denied (publickey)."))
    result = check(tmp_path, URL)
    assert not result.ok
    assert result.detail == (
        f"{URL}: git@bridge: Permission denied (publickey). (check the key {tmp_path / 'id_torca'})"
    )


@pytest.mark.parametrize(
    ("lines", "first"),
    [
        (["Host key verification failed."], "Host key verification failed."),
        (
            [
                "@@@@@@@@@@@@@@@",
                "@    WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!     @",
                "@@@@@@@@@@@@@@@",
                "Host key verification failed.",
            ],
            "WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!",
        ),
    ],
)
def test_host_key_failure_hint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lines: list[str], first: str
) -> None:
    stub_ssh(tmp_path, monkeypatch, fails(*lines))
    result = check(tmp_path, URL)
    assert not result.ok
    assert result.detail == f"{URL}: {first} (check the Bridge's host key in known_hosts)"


def test_forced_command_refusal_hint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    refusal = "torca repos serve: refused: this key may not use app"
    stub_ssh(tmp_path, monkeypatch, fails(refusal))
    result = check(tmp_path, URL)
    assert not result.ok
    hint = "is the key's forced command allowed for this entry?"
    assert result.detail == f"{URL}: {refusal} ({hint})"


def test_no_store_urls_ok(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_ssh(tmp_path, monkeypatch, fails("ssh must not run"))
    result = check(
        tmp_path,
        "example-org/app",
        "https://example.internal/repos/app.git",
        "ssh://git@example.internal/example-org/app.git",
        "ssh://git@example.internal/srv/repos/app",
    )
    assert result.ok
    assert result.detail == "no torca repos URLs in allowed_repos"


def test_timeout_is_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    stub_ssh(tmp_path, monkeypatch, "exec sleep 5")
    monkeypatch.setattr(checks, "_STORE_TIMEOUT_S", 0.2)
    result = check(tmp_path, URL)
    assert not result.ok
    assert result.detail == (
        f"{URL}: did not answer in 0.2 s (check that the Bridge is reachable over SSH)"
    )


def test_password_in_url_is_not_printed(tmp_path: Path) -> None:
    result = check(tmp_path, "ssh://git:FAKEpassword@example.internal/srv/repos/app.git")
    assert not result.ok
    assert "FAKEpassword" not in result.detail
