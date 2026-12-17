"""``torca worker service``: the worker as a service of the user's own (SPEC §7, §11.2).

Linux and WSL2 get a systemd user unit, macOS a LaunchAgent. :func:`systemd_unit` and
:func:`launchd_plist` render the files; :func:`install` and :func:`uninstall` write or remove them
and drive ``systemctl`` or ``launchctl`` through the :class:`System` they are given, so tests run
no real command.
"""

from __future__ import annotations

import getpass
import os
import plistlib
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

__all__ = [
    "LAUNCHD_LABEL",
    "STOP_TIMEOUT_S",
    "UNIT_NAME",
    "Command",
    "InstallResult",
    "ServiceError",
    "System",
    "UninstallResult",
    "install",
    "launchd_plist",
    "service_env",
    "service_path",
    "systemd_unit",
    "torca_executable",
    "uninstall",
]

Kind = Literal["systemd", "launchd"]

UNIT_NAME = "torca-worker.service"
LAUNCHD_LABEL = "com.torcahq.torca.worker"

STOP_TIMEOUT_S = 60
"""Time the service manager gives the worker to stop before it kills it. The Watchkeeper gives its
child 10 s (``STOP_GRACE_S``) and then publishes a last host report."""

_ENV_NAMES = (
    "PATH",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "TORCA_CONFIG_DIR",
    "TORCA_DATA_DIR",
    "TORCA_STATE_DIR",
)
_BOOTSTRAP_TRIES = 5
_UNLOAD_POLL_S = 1.0
_UNLOAD_POLLS = STOP_TIMEOUT_S + 5  # launchd kills the agent after STOP_TIMEOUT_S
_COMMAND_TIMEOUT_S = 120.0

_WSL_FIX = (
    "this WSL distribution does not run systemd. Add these lines to /etc/wsl.conf:\n"
    "  [boot]\n"
    "  systemd=true\n"
    "then run `wsl --shutdown` in Windows, open the distribution again and repeat this command"
)


class ServiceError(Exception):
    """The service cannot be installed or removed. The message is shown to the user."""


Command = Callable[[Sequence[str]], "subprocess.CompletedProcess[str]"]


def _run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(  # noqa: S603 - fixed commands, no shell
            list(argv), capture_output=True, text=True, timeout=_COMMAND_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return subprocess.CompletedProcess(list(argv), 127, "", str(exc))


def _read_comm() -> str:
    try:
        return Path("/proc/1/comm").read_text(encoding="utf-8").strip()
    except OSError:
        return ""


@dataclass
class System:
    """The machine as the service commands see it; tests replace any part of it."""

    run: Command = _run
    home: Path = field(default_factory=Path.home)
    environ: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    uid: int = field(default_factory=os.getuid)
    user: str = field(default_factory=getpass.getuser)
    platform: str = sys.platform
    init_comm: Callable[[], str] = _read_comm
    sleep: Callable[[float], None] = time.sleep

    @property
    def kind(self) -> Kind:
        """The service manager of this platform."""
        if self.platform == "darwin":
            return "launchd"
        if self.platform.startswith("linux"):
            return "systemd"
        raise ServiceError(f"no worker service on {self.platform}: use Linux, WSL2 or macOS")


@dataclass(frozen=True)
class InstallResult:
    """What :func:`install` wrote (or would write) and ran (or would run)."""

    path: Path
    content: str
    commands: list[list[str]]
    hints: list[str]


@dataclass(frozen=True)
class UninstallResult:
    """What :func:`uninstall` removed."""

    path: Path
    removed: bool


# --------------------------------------------------------------------------------------- files


def torca_executable(argv0: str | None = None) -> str:
    """The absolute path of the ``torca`` command: the running one, else the one on ``PATH``.

    Symlinks are kept: an installer's link stays valid across upgrades, its target may not.
    """
    running = Path(argv0 if argv0 is not None else sys.argv[0])
    if running.name == "torca" and running.is_file():
        return os.path.abspath(running)
    found = shutil.which("torca")
    if found is None:
        raise ServiceError("cannot find the `torca` command; install it and put it on PATH")
    return os.path.abspath(found)


def service_env(environ: Mapping[str, str]) -> dict[str, str]:
    """The variables the service keeps from the installing shell: ``PATH`` (services get a short
    one) and where torca's folders are. Nothing else, so no secret ends up in the file."""
    return {name: environ[name] for name in _ENV_NAMES if environ.get(name)}


def _arguments(exe: str, host_config: Path | None, config: Path | None) -> list[str]:
    argv = [exe]
    if config is not None:
        argv += ["--config", str(config)]
    if host_config is not None:
        argv += ["--host-config", str(host_config)]
    return [*argv, "worker", "run"]


def _quote(value: str) -> str:
    if any(c in value for c in "\n\r\0"):
        raise ServiceError(f"a line break cannot be written into a unit file: {value!r}")
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")
    return f'"{escaped}"'


def systemd_unit(
    exe: str,
    host_config: Path | None,
    env: Mapping[str, str],
    *,
    config: Path | None = None,
) -> str:
    """The systemd user unit that runs ``<exe> worker run`` with ``env``."""
    # ExecStart= also expands $VARIABLES; Environment= does not.
    command = " ".join(_quote(a).replace("$", "$$") for a in _arguments(exe, host_config, config))
    lines = [
        "# Written by `torca worker service install`; installing again replaces it.",
        "[Unit]",
        "Description=torca worker",
        "After=network-online.target",
        "Wants=network-online.target",
        "",
        "[Service]",
        *(f"Environment={_quote(f'{name}={value}')}" for name, value in sorted(env.items())),
        f"ExecStart={command}",
        "Restart=always",
        "RestartSec=5",
        "KillMode=mixed",
        f"TimeoutStopSec={STOP_TIMEOUT_S}",
        "",
        "[Install]",
        "WantedBy=default.target",
    ]
    return "\n".join(lines) + "\n"


def launchd_plist(
    exe: str,
    host_config: Path | None,
    env: Mapping[str, str],
    *,
    log_path: Path,
    config: Path | None = None,
    keep_awake: bool = False,
) -> str:
    """The LaunchAgent that runs ``<exe> worker run``, logging to ``log_path``.

    With ``keep_awake`` it runs under ``caffeinate -s``, which keeps a Mac on AC power awake.
    """
    argv = _arguments(exe, host_config, config)
    if keep_awake:
        argv = ["/usr/bin/caffeinate", "-s", *argv]
    agent = {
        "Label": LAUNCHD_LABEL,
        "ProgramArguments": argv,
        "EnvironmentVariables": dict(env),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ExitTimeOut": STOP_TIMEOUT_S,
        "StandardOutPath": str(log_path),
        "StandardErrorPath": str(log_path),
    }
    return plistlib.dumps(agent).decode("utf-8")


def service_path(kind: Kind, system: System) -> Path:
    """Where the unit or LaunchAgent file of this user lives."""
    if kind == "launchd":
        return system.home / "Library" / "LaunchAgents" / f"{LAUNCHD_LABEL}.plist"
    configured = system.environ.get("XDG_CONFIG_HOME", "")
    base = Path(configured) if os.path.isabs(configured) else system.home / ".config"
    return base / "systemd" / "user" / UNIT_NAME


# ------------------------------------------------------------------------------------- commands


def _systemctl(*args: str) -> list[str]:
    return ["systemctl", "--user", *args]


def _domain(system: System) -> str:
    return f"gui/{system.uid}"


def _target(system: System) -> str:
    return f"{_domain(system)}/{LAUNCHD_LABEL}"


def _checked(system: System, argv: Sequence[str]) -> None:
    result = system.run(argv)
    if result.returncode == 0:
        return
    detail = (result.stderr or result.stdout or "").strip()
    message = f"`{' '.join(argv)}` failed (exit {result.returncode}): {detail}"
    if "connect to bus" in detail:
        message += (
            "\nThere is no user session here; enable linger and set "
            f"XDG_RUNTIME_DIR=/run/user/{system.uid}"
        )
    raise ServiceError(message)


def _linger_hint(system: System) -> list[str]:
    result = system.run(["loginctl", "show-user", system.user, "--property=Linger"])
    if result.returncode == 0 and result.stdout.strip() == "Linger=yes":
        return []
    return [
        "linger is off, so the worker stops when you log out; turn it on with:  "
        f"sudo loginctl enable-linger {system.user}"
    ]


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(content, encoding="utf-8")
    tmp.replace(path)


def _bootout(system: System) -> None:
    """Unload the LaunchAgent and wait until it has stopped.

    ``launchctl bootout`` returns before the agent has exited.
    """
    _checked(system, ["launchctl", "bootout", _target(system)])
    for _ in range(_UNLOAD_POLLS):
        if system.run(["launchctl", "print", _target(system)]).returncode != 0:
            return
        system.sleep(_UNLOAD_POLL_S)
    raise ServiceError(
        f"{_target(system)} is still loaded {STOP_TIMEOUT_S} s after `launchctl bootout`; "
        "repeat this command when the worker has stopped"
    )


def install(
    kind: Kind,
    *,
    system: System,
    exe: str,
    state_dir: Path,
    host_config: Path | None = None,
    config: Path | None = None,
    keep_awake: bool = False,
    wsl: bool = False,
    dry_run: bool = False,
) -> InstallResult:
    """Write the service file and start the service. With ``dry_run`` nothing is written or run.

    Raises :class:`ServiceError` on WSL without systemd, for ``keep_awake`` outside macOS and when
    a command fails.
    """
    env = service_env(system.environ)
    path = service_path(kind, system)
    if kind == "systemd":
        if wsl and system.init_comm() != "systemd":
            raise ServiceError(_WSL_FIX)
        if keep_awake:
            raise ServiceError("--keep-awake is only for macOS")
        content = systemd_unit(exe, host_config, env, config=config)
        commands = [_systemctl("daemon-reload"), _systemctl("enable", "--now", UNIT_NAME)]
    else:
        content = launchd_plist(
            exe,
            host_config,
            env,
            log_path=state_dir / "worker-service.log",
            config=config,
            keep_awake=keep_awake,
        )
        commands = [["launchctl", "bootstrap", _domain(system), str(path)]]
    if dry_run:
        return InstallResult(path, content, commands, [])

    changed = path.exists() and path.read_text(encoding="utf-8") != content
    hints: list[str] = []
    if kind == "systemd":
        running = system.run(_systemctl("is-active", "--quiet", UNIT_NAME)).returncode == 0
        _write(path, content)
        for argv in commands:
            _checked(system, argv)
        if running and changed:
            hints.append(
                "the worker still runs with the old unit; apply the new one with:  "
                f"systemctl --user restart {UNIT_NAME}  (running jobs are lost)"
            )
        hints += _linger_hint(system)
    else:
        state_dir.mkdir(parents=True, exist_ok=True)
        loaded = system.run(["launchctl", "print", _target(system)]).returncode == 0
        _write(path, content)
        if loaded and not changed:
            return InstallResult(path, content, [], ["the worker is already loaded"])
        if loaded:
            _checked(system, ["launchctl", "bootout", _target(system)])
        # A bootout finishes in the background; bootstrap fails until it has.
        for _ in range(_BOOTSTRAP_TRIES - 1):
            if system.run(commands[0]).returncode == 0:
                break
            system.sleep(1.0)
        else:
            _checked(system, commands[0])
    return InstallResult(path, content, commands, hints)


def uninstall(kind: Kind, *, system: System) -> UninstallResult:
    """Stop and disable the service and remove its file; does nothing that is already done.

    Raises :class:`ServiceError` if an installed service cannot be stopped; the file then stays.
    """
    path = service_path(kind, system)
    present = path.exists()
    if kind == "systemd":
        # Without systemd (WSL under a scheduled task) nothing can be running as a unit.
        managed = system.init_comm() == "systemd"
        if present and managed:
            _checked(system, _systemctl("disable", "--now", UNIT_NAME))
        path.unlink(missing_ok=True)
        if present and managed:
            _checked(system, _systemctl("daemon-reload"))
    else:
        if system.run(["launchctl", "print", _target(system)]).returncode == 0:
            _bootout(system)
        path.unlink(missing_ok=True)
    return UninstallResult(path, present)
