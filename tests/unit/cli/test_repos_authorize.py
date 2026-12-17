"""``torca repos authorize`` and the ``repos serve`` command line (M1-E6-S8c)."""

from __future__ import annotations

import base64
import shlex
import struct
from pathlib import Path

import pytest
from typer.testing import CliRunner

from torca.cli.main import app


def _key(kind: str = "ssh-ed25519") -> str:
    """A well-formed public key (all-zero body; not a real key)."""
    blob = struct.pack(">I", len(kind)) + kind.encode() + struct.pack(">I", 32) + bytes(32)
    return f"{kind} {base64.b64encode(blob).decode()} worker@example"


KEY = _key()


def authorize(*args: str) -> tuple[int, str, str]:
    result = CliRunner().invoke(app, ["repos", "authorize", *args])
    return result.exit_code, result.stdout, result.stderr


def test_authorize_line_shape(tmp_path: Path) -> None:
    code, out, _ = authorize("--key", KEY)
    assert code == 0
    assert out.count("\n") == 1
    options, key = out.rstrip("\n").split(" ", 1)[0], out.rstrip("\n").split(",restrict ", 1)[1]
    assert options.startswith('command="/')
    assert 'repos serve",restrict' in out
    assert key == KEY

    code, out, _ = authorize("--key", KEY, "--allow", "app,lib", "--allow", "docs")
    command = out.split('"')[1]
    assert shlex.split(command)[1:] == ["repos", "serve", "--allow", "app,lib,docs"]

    pub = tmp_path / "id_ed25519.pub"
    pub.write_text(KEY + "\n", encoding="utf-8")
    root = tmp_path / "my repos"
    code, out, _ = authorize("--key-file", str(pub), "--root", str(root))
    assert code == 0
    command = out.split('"')[1]
    assert shlex.split(command)[1:] == ["repos", "serve", "--root", str(root)]
    assert out.rstrip("\n").endswith(",restrict " + KEY)


@pytest.mark.parametrize(
    "key",
    [
        f'command="sh" {KEY}',
        f"no-pty {KEY}",
        f'from="*" {KEY}',
        KEY + "\nssh-ed25519 AAAA second",
        KEY + "\rcommand=x",
        "ssh-ed25519",
        "ssh-ed25519 not*base64",
        _key("ssh-rsa").replace("ssh-rsa ", "ssh-ed25519 ", 1),
        "",
    ],
)
def test_key_with_options_refused(key: str) -> None:
    code, out, err = authorize("--key", key)
    assert code == 1
    assert out == ""
    assert err.startswith("error: ")


def test_key_file_with_two_keys_refused(tmp_path: Path) -> None:
    pub = tmp_path / "keys.pub"
    pub.write_text(f"{KEY}\n{KEY}\n", encoding="utf-8")
    assert authorize("--key-file", str(pub))[0] == 1


def test_authorize_needs_exactly_one_key(tmp_path: Path) -> None:
    assert authorize()[0] == 1
    pub = tmp_path / "id.pub"
    pub.write_text(KEY, encoding="utf-8")
    assert authorize("--key", KEY, "--key-file", str(pub))[0] == 1


def test_unquotable_root_and_bad_allow_refused(tmp_path: Path) -> None:
    assert authorize("--key", KEY, "--root", str(tmp_path / 'a"b'))[0] == 1
    assert authorize("--key", KEY, "--root", str(tmp_path / "a'b"))[0] == 1
    assert authorize("--key", KEY, "--allow", "app;rm")[0] == 1


def test_serve_command_reads_ssh_original_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(
        "torca.codestore_serve.os.execvpe", lambda file, argv, env: calls.append(list(argv))
    )
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path))
    (tmp_path / "repos" / "app.git").mkdir(parents=True)
    monkeypatch.setenv("SSH_ORIGINAL_COMMAND", "git-upload-pack 'app.git'")
    result = CliRunner().invoke(app, ["repos", "serve"])
    assert result.exit_code == 0
    assert calls == [["git", "upload-pack", str(tmp_path / "repos" / "app.git")]]

    monkeypatch.delenv("SSH_ORIGINAL_COMMAND")
    result = CliRunner().invoke(app, ["repos", "serve", "--root", str(tmp_path / "repos")])
    assert result.exit_code == 1
    assert result.stderr.startswith("torca repos serve: refused: ")


def test_serve_uses_configured_repos_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(
        "torca.codestore_serve.os.execvpe", lambda file, argv, env: calls.append(list(argv))
    )
    store = tmp_path / "store"
    (store / "app.git").mkdir(parents=True)
    config = tmp_path / "torca.toml"
    config.write_text(f"[repos]\npath = '{store}'\n", encoding="utf-8")
    monkeypatch.setenv("SSH_ORIGINAL_COMMAND", "git-upload-pack 'app.git'")
    result = CliRunner().invoke(app, ["--config", str(config), "repos", "serve"])
    assert result.exit_code == 0, result.output
    assert calls == [["git", "upload-pack", str(store / "app.git")]]
