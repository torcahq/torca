"""``torca --on HOST …``: run a command on the Bridge over SSH (see ``docs/remote-cli.md``)."""

import contextlib
import os
import shlex
import subprocess
import sys
import threading
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, cast  # noqa: TID251 - existing cast; remove with the type it narrows

import typer

from torca.cli.origin import NO_ORIGIN, origin_address

_USAGE = 2
_LOCAL_COMMANDS = ("worker", "up", "down", "dev")
_PATH_OPTIONS = {"--config", "--host-config"}
_FILE_OPTIONS = {"-F", "--body-file", "--from"}

# `bash -lc torca` alone would drop the arguments, so they are handed on with "$@".
_LOGIN_SHELL = """bash -lc 'torca "$@"' torca"""


def bridge_host(on: str | None) -> str | None:
    """The host to run on: ``--on``, else ``TORCA_BRIDGE``, else None (run here)."""
    if on is not None:
        source, host = "--on", on
    else:
        bridge = os.environ.get("TORCA_BRIDGE")
        if not bridge:
            return None
        source, host = "TORCA_BRIDGE", bridge.removeprefix("ssh://")
        # A port or a path would reach ssh as part of the host name.
        port = host.count(":") == 1 or "]:" in host
        if host == bridge or port or "/" in host:
            raise typer.BadParameter(
                "TORCA_BRIDGE must be ssh://HOST or ssh://USER@HOST (set a port in the SSH config)"
            )
    # A leading "-" would be read by ssh as an option.
    if not host or host.startswith("-"):
        raise typer.BadParameter(f"{source} does not name a host")
    return host


@dataclass
class _Scan:
    """What the arguments hold, read the way the command line parser reads them."""

    args: list[str]
    command: str | None = None
    paths: set[str] = field(default_factory=set)
    files: list[tuple[int, str, str]] = field(default_factory=list)  # index, prefix, path
    stdin_dashes: int = 0

    def value(self, names: set[str], index: int, prefix: str, value: str) -> None:
        if value == "-":
            self.stdin_dashes += 1
        elif names & _FILE_OPTIONS:
            path = Path(value)
            # Not only regular files: <(…) gives a pipe.
            if path.exists() and not path.is_dir() and os.access(path, os.R_OK):
                self.files.append((index, prefix, value))


def _find(command: Any, name: str) -> Any:  # noqa: ANN401 - click command and option
    for param in command.params:
        if param.param_type_name == "option" and name in (*param.opts, *param.secondary_opts):
            return param
    return None


def _scan(argv: Sequence[str]) -> _Scan:
    """Read ``argv`` against the command tree and drop the global ``--on``."""
    from torca.cli.main import app  # main imports this module

    root: Any = typer.main.get_command(app)
    command = root
    scan = _Scan(args=[])
    rest = iter(argv)
    for word in rest:
        if word == "--":
            scan.args += [word, *rest]
        elif word.startswith("--"):
            name, equals, value = word.partition("=")
            if command is root and name == "--on":
                if not equals:
                    next(rest, None)
                continue
            scan.paths |= {name} & _PATH_OPTIONS
            scan.args.append(word)
            option = _find(command, name)
            if option is None or option.is_flag or option.count:
                continue
            prefix = f"{name}="
            if not equals:
                following = next(rest, None)
                if following is None:
                    continue
                value, prefix = following, ""
                scan.args.append(value)
            scan.value(set(option.opts), len(scan.args) - 1, prefix, value)
        elif word.startswith("-") and word != "-":
            scan.args.append(word)
            for position in range(1, len(word)):
                option = _find(command, f"-{word[position]}")
                if option is None or option.is_flag or option.count:
                    continue
                value, prefix = word[position + 1 :], word[: position + 1]
                if not value:
                    following = next(rest, None)
                    if following is None:
                        break
                    value, prefix = following, ""
                    scan.args.append(value)
                scan.value(set(option.opts), len(scan.args) - 1, prefix, value)
                break
        else:
            scan.args.append(word)
            if command is root and scan.command is None:
                scan.command = word
            if word == "-":
                scan.stdin_dashes += 1
            command = getattr(command, "commands", {}).get(word, command)
    return scan


def _refusal(scan: _Scan) -> str | None:
    if scan.command in _LOCAL_COMMANDS:
        return (
            f"`torca {scan.command}` acts on the machine it runs on; "
            "run it without --on or TORCA_BRIDGE"
        )
    if scan.paths:
        return (
            f"{', '.join(sorted(scan.paths))} cannot be used with --on or TORCA_BRIDGE: "
            "the path would be read on the Bridge"
        )
    if len(scan.files) > 1:
        return "only one local file can be sent to the Bridge"
    if scan.files and scan.stdin_dashes:
        return f"cannot send {scan.files[0][2]} and also read `-`: both need stdin"
    return None


def _forward(source: IO[bytes], tail: bytearray) -> None:
    """Copy ssh's stderr to ours as it arrives and keep its end."""
    while chunk := os.read(source.fileno(), 4096):
        sys.stderr.buffer.write(chunk)
        sys.stderr.buffer.flush()
        tail += chunk
        del tail[:-4096]


def _ssh(command: list[str], stdin: IO[Any] | None) -> tuple[int, str]:
    tail = bytearray()
    # The arguments are a list and the remote ones are quoted.
    with subprocess.Popen(command, stdin=stdin, stderr=subprocess.PIPE) as process:  # noqa: S603
        stderr = cast("IO[bytes]", process.stderr)  # a pipe was asked for
        reader = threading.Thread(target=_forward, args=(stderr, tail), daemon=True)
        reader.start()
        try:
            code = process.wait()
        except BaseException:
            process.kill()
            raise
        # A process that ssh leaves behind (a shared connection) may keep stderr open.
        reader.join(timeout=2)
    return (code if code >= 0 else 128 - code), tail.decode("utf-8", "replace")


def _names_repo(args: Sequence[str]) -> bool:
    """False for ``ticket add`` that names no repository, so the caller's origin is needed."""
    words = [a for a in args if not a.startswith("-")][:2]
    if words != ["ticket", "add"] or any(a in ("--help", "-h") for a in args):
        return True
    return any(
        a in ("--repo", "--project") or a.startswith(("--repo=", "--project=")) for a in args
    )


def run(host: str, argv: Sequence[str], stdin: IO[Any] | None) -> int:
    """Run ``torca`` with ``argv`` on ``host`` and return the exit code.

    ``argv`` is this command's own argument list; ``--on`` is removed from it. A local file given
    to ``-F``, ``--body-file`` or ``--from`` is sent as ``stdin`` in place of the one passed in.
    """
    scan = _scan(argv)
    if reason := _refusal(scan):
        typer.echo(f"error: {reason}", err=True)
        return _USAGE
    if not _names_repo(scan.args):
        # The folder is on this machine, so its origin is read here and sent as --repo.
        address = origin_address()
        if address is not None:
            typer.echo(f"using repository {address} (the origin of this folder)", err=True)
            scan.args += ["--repo", address]
        elif any(a.split("=", 1)[0] in ("--json", "--from") for a in scan.args):
            scan.args.append("--no-origin")  # each ticket names its own, or says what it lacks
        else:
            typer.echo(f"error: {NO_ORIGIN}", err=True)
            return _USAGE
    source: contextlib.AbstractContextManager[IO[Any] | None] = contextlib.nullcontext(stdin)
    if scan.files:
        index, prefix, path = scan.files[0]
        scan.args[index] = f"{prefix}-"
        try:
            source = Path(path).open("rb")  # noqa: SIM115 - closed below
        except OSError as error:
            typer.echo(f"error: cannot read {path}: {error}", err=True)
            return _USAGE
    remote_command = os.environ.get("TORCA_REMOTE_CMD") or "torca"
    command = ["ssh", "-o", "BatchMode=yes", host, "--", remote_command, shlex.join(scan.args)]
    with source as stream:
        try:
            code, errors = _ssh(command, stream)
        except FileNotFoundError:
            typer.echo("error: no `ssh` program found on this machine", err=True)
            return 1
    # bash and zsh say "command not found", dash says "torca: not found".
    if code == 127 and ("command not found" in errors or ": not found" in errors):
        typer.echo(
            "hint: the Bridge's non-interactive shell did not find the command. Set "
            "TORCA_REMOTE_CMD to its full path, or use the login-shell form: "
            f"TORCA_REMOTE_CMD={shlex.quote(_LOGIN_SHELL)}",
            err=True,
        )
    return code
