"""``torca --on HOST``, against a stub ``ssh`` that records its argv and runs the command here."""

import json
import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from torca.cli import remote

TORCA = str(Path(sys.executable).parent / "torca")

# Like sshd: the words after "--" are joined with spaces and given to a shell.
SSH = """
import json, os, sys
with open(os.environ["STUB_SSH_LOG"], "a") as log:
    log.write(json.dumps(sys.argv[1:]) + "\\n")
env = dict(os.environ)
env.pop("TORCA_BRIDGE", None)
env["PATH"] = os.environ["STUB_REMOTE_PATH"] + os.pathsep + env["PATH"]
os.execve("/bin/sh", ["sh", "-c", " ".join(sys.argv[sys.argv.index("--") + 1 :])], env)
"""

# The Bridge's torca: says what it was given.
BRIDGE_TORCA = """
import json, os, sys
data = sys.stdin.buffer.read().decode()
print(json.dumps({"args": sys.argv[1:], "stdin": data}))
print("from the bridge", file=sys.stderr)
sys.exit(int(os.environ.get("STUB_EXIT", "0")))
"""

Run = Callable[..., "subprocess.CompletedProcess[str]"]


def _script(path: Path, body: str) -> None:
    path.parent.mkdir(exist_ok=True)
    path.write_text(f"#!{sys.executable}\n{body}")
    path.chmod(0o755)


@pytest.fixture
def torca(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Run:
    _script(tmp_path / "bin" / "ssh", SSH)
    _script(tmp_path / "bridge" / "torca", BRIDGE_TORCA)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("STUB_SSH_LOG", str(tmp_path / "ssh.log"))
    monkeypatch.setenv("STUB_REMOTE_PATH", str(tmp_path / "bridge"))
    monkeypatch.delenv("TORCA_REMOTE_CMD", raising=False)
    monkeypatch.chdir(tmp_path)

    def run(*args: str, stdin: str = "") -> "subprocess.CompletedProcess[str]":
        return subprocess.run(  # noqa: S603
            [TORCA, *args], input=stdin, capture_output=True, text=True, check=False, timeout=60
        )

    return run


def _seen(result: "subprocess.CompletedProcess[str]") -> Any:
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _ssh_calls(tmp_path: Path) -> list[list[str]]:
    log = tmp_path / "ssh.log"
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


@pytest.mark.parametrize("on", [["--on", "host-a"], ["--on=host-a"]], ids=["space", "equals"])
def test_args_quoted(torca: Run, tmp_path: Path, on: list[str]) -> None:
    title = """Fix the "two words" bug in $HOME, it's `id`; rm *\nsecond line"""
    result = torca("--json", *on, "ticket", "add", title, "--repo", "example-org/app", "")
    assert _seen(result)["args"] == [
        "--json",
        "ticket",
        "add",
        title,
        "--repo",
        "example-org/app",
        "",
    ]
    assert result.stderr == "from the bridge\n"
    [call] = _ssh_calls(tmp_path)
    assert call[:5] == ["-o", "BatchMode=yes", "host-a", "--", "torca"]


def test_value_that_looks_like_an_option_is_kept(torca: Run) -> None:
    args = ["ticket", "add", "--body", "--on", "--repo", "--config", "--", "--on=x"]
    assert _seen(torca("--on", "host-a", *args))["args"] == args


def test_stdin_passthrough(torca: Run) -> None:
    for args in (
        ["ticket", "add", "--json", "-", "--repo", "a"],
        ["ticket", "add", "T", "--repo", "a", "-F", "-"],
    ):
        seen = _seen(torca("--on", "host-a", *args, stdin="line one\nline two\n"))
        assert seen == {"args": args, "stdin": "line one\nline two\n"}


@pytest.mark.parametrize("code", [1, 5, 7, 127, 255])
def test_exit_code_kept(torca: Run, monkeypatch: pytest.MonkeyPatch, code: int) -> None:
    monkeypatch.setenv("STUB_EXIT", str(code))
    result = torca("--on", "host-a", "status")
    assert result.returncode == code
    assert "hint:" not in result.stderr


@pytest.mark.parametrize(
    "args",
    [
        ["worker", "join", "http://127.0.0.1:4210"],
        ["dev", "run-job", "spec.json"],
        ["--config", "torca.toml", "status"],
        ["--config=torca.toml", "status"],
        ["--host-config", "host.toml", "status"],
    ],
)
def test_local_only_commands_refused(torca: Run, tmp_path: Path, args: list[str]) -> None:
    result = torca("--on", "host-a", *args)
    assert result.returncode == 2
    assert "--on or TORCA_BRIDGE" in result.stderr
    assert _ssh_calls(tmp_path) == []


@pytest.mark.parametrize("command", ["up", "down"])
def test_up_and_down_refused(command: str, capsys: pytest.CaptureFixture[str]) -> None:
    # Called directly: these commands are not registered yet.
    assert remote.run("host-a", ["--on", "host-a", command], None) == 2
    assert f"`torca {command}`" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("given", "sent"),
    [
        (["-F", "story.md"], ["-F", "-"]),
        (["-Fstory.md"], ["-F-"]),
        (["--body-file", "story.md"], ["--body-file", "-"]),
        (["--body-file=story.md"], ["--body-file=-"]),
        (["-F", "only-on-bridge.md"], ["-F", "only-on-bridge.md"]),
    ],
)
def test_local_file_streamed(torca: Run, tmp_path: Path, given: list[str], sent: list[str]) -> None:
    (tmp_path / "story.md").write_text("a story\n")
    seen = _seen(
        torca("--on", "host-a", "ticket", "add", "T", "--repo", "a", *given, stdin="typed")
    )
    assert seen["args"] == ["ticket", "add", "T", "--repo", "a", *sent]
    assert seen["stdin"] == ("typed" if given == sent else "a story\n")


@pytest.mark.parametrize(
    "args",
    [["-F", "a.md", "--body-file", "b.md"], ["-F", "a.md", "--json", "-"]],
    ids=["two-files", "file-and-dash"],
)
def test_one_stream_only(torca: Run, tmp_path: Path, args: list[str]) -> None:
    (tmp_path / "a.md").write_text("a")
    (tmp_path / "b.md").write_text("b")
    result = torca("--on", "host-a", "ticket", "add", *args)
    assert result.returncode == 2
    assert result.stderr.startswith("error: ")
    assert _ssh_calls(tmp_path) == []


def test_torca_bridge_env(torca: Run, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TORCA_BRIDGE", "ssh://user@host-b")
    assert _seen(torca("status"))["args"] == ["status"]
    assert _seen(torca("--on", "host-a", "status"))["args"] == ["status"]
    assert [call[2] for call in _ssh_calls(tmp_path)] == ["user@host-b", "host-a"]


@pytest.mark.parametrize(
    "value", ["host-a", "http://host-a", "ssh://", "ssh://-V", "ssh://host-a/x", "ssh://host-a:22"]
)
def test_torca_bridge_invalid(
    torca: Run, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("TORCA_BRIDGE", value)
    assert torca("status").returncode == 2
    assert _ssh_calls(tmp_path) == []


def test_remote_cmd_override(torca: Run, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _script(tmp_path / "opt" / "my-torca", BRIDGE_TORCA)
    command = str(tmp_path / "opt" / "my-torca")
    monkeypatch.setenv("TORCA_REMOTE_CMD", command)
    assert _seen(torca("--on", "host-a", "status"))["args"] == ["status"]
    assert _ssh_calls(tmp_path)[0][4] == command


def test_not_found_hint(torca: Run, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TORCA_REMOTE_CMD", "no-such-torca")
    result = torca("--on", "host-a", "status")
    assert result.returncode == 127
    assert "not found" in result.stderr
    assert "hint:" in result.stderr
    assert "TORCA_REMOTE_CMD" in result.stderr
    assert "bash -lc" in result.stderr


def test_login_shell_form_keeps_args(
    torca: Run, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".profile").write_text(f'PATH="{tmp_path / "bridge"}:$PATH"\n')
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("TORCA_REMOTE_CMD", remote._LOGIN_SHELL)
    assert _seen(torca("--on", "host-a", "ticket", "show", "3"))["args"] == ["ticket", "show", "3"]


def test_origin_of_the_callers_folder_is_sent_as_repo(torca: Run, tmp_path: Path) -> None:
    """The folder is on the caller's machine: its origin goes to the Bridge, without credentials."""
    folder = tmp_path / "checkout"
    folder.mkdir()
    for args in (
        ["init", "-q"],
        ["remote", "add", "origin", "https://me:secret@example.org/acme/web.git"],
    ):
        subprocess.run(["git", "-C", str(folder), *args], check=True)  # noqa: S603, S607
    os.chdir(folder)
    result = torca("--on", "host-a", "ticket", "add", "T")
    assert _seen(result)["args"] == [
        "ticket",
        "add",
        "T",
        "--repo",
        "https://example.org/acme/web.git",
    ]
    assert "secret" not in result.stdout + result.stderr
    # A ticket that names its repository is sent as it is.
    given = ["ticket", "add", "T", "--repo", "api"]
    assert _seen(torca("--on", "host-a", *given))["args"] == given


def test_without_an_origin_the_bridges_own_folder_is_never_used(torca: Run, tmp_path: Path) -> None:
    folder = tmp_path / "plain"
    folder.mkdir()
    os.chdir(folder)
    result = torca("--on", "host-a", "ticket", "add", "T")
    assert result.returncode == 2
    assert "--repo" in result.stderr
    many = torca("--on", "host-a", "ticket", "add", "--json", "-")
    assert _seen(many)["args"] == ["ticket", "add", "--json", "-", "--no-origin"]


@pytest.mark.parametrize("name", ["web", "cloud"])
def test_web_and_cloud_are_forwarded_alike(torca: Run, tmp_path: Path, name: str) -> None:
    sent = _seen(
        torca(
            "--on",
            "host-a",
            name,
            "connect",
            "--url",
            "https://x.example.org",
            "--token",
            "-",
            stdin="t\n",
        )
    )
    assert sent == {
        "args": [name, "connect", "--url", "https://x.example.org", "--token", "-"],
        "stdin": "t\n",
    }
    assert _seen(torca("--on", "host-a", name, "status", "--json"))["args"] == [
        name,
        "status",
        "--json",
    ]
    refused = torca("--on", "host-a", "--config", "torca.toml", name, "status")
    assert refused.returncode == 2
    assert "--on or TORCA_BRIDGE" in refused.stderr
