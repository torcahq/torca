import plistlib
import subprocess
from collections.abc import Sequence
from pathlib import Path

import pytest

from torca.host import service

ENV = {"PATH": "/opt/tools/bin:/usr/bin", "TORCA_STATE_DIR": "/srv/torca state"}


class Commands:
    """Records commands; ``answers`` maps a word of the command to (exit code, stdout)."""

    def __init__(self, answers: dict[str, tuple[int, str]] | None = None) -> None:
        self.answers = answers or {}
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        code, out = next((a for word, a in self.answers.items() if word in argv), (0, ""))
        return subprocess.CompletedProcess(list(argv), code, out, "")


def _system(tmp_path: Path, run: Commands, **kwargs: object) -> service.System:
    options: dict[str, object] = {
        "run": run,
        "home": tmp_path,
        "environ": {"PATH": "/usr/bin", "GITHUB_TOKEN": "FAKE"},
        "uid": 1000,
        "user": "octo-maintainer",
        "platform": "linux",
        "init_comm": lambda: "systemd",
        "sleep": lambda _s: None,
    }
    options.update(kwargs)
    return service.System(**options)  # type: ignore[arg-type]


def test_systemd_unit_golden() -> None:
    unit = service.systemd_unit("/opt/bin/torca", Path("/etc/t/100%$host.toml"), ENV)
    assert unit == (
        "# Written by `torca worker service install`; installing again replaces it.\n"
        "[Unit]\n"
        "Description=torca worker\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n"
        "\n"
        "[Service]\n"
        'Environment="PATH=/opt/tools/bin:/usr/bin"\n'
        'Environment="TORCA_STATE_DIR=/srv/torca state"\n'
        'ExecStart="/opt/bin/torca" "--host-config" "/etc/t/100%%$$host.toml" "worker" "run"\n'
        "Restart=always\n"
        "RestartSec=5\n"
        "KillMode=mixed\n"
        "TimeoutStopSec=60\n"
        "\n"
        "[Install]\n"
        "WantedBy=default.target\n"
    )


def test_launchd_plist_golden() -> None:
    log = Path("/state/worker-service.log")
    plist = service.launchd_plist("/opt/bin/torca", None, {"PATH": "/usr/bin"}, log_path=log)
    assert plistlib.loads(plist.encode()) == {
        "Label": "com.torcahq.torca.worker",
        "ProgramArguments": ["/opt/bin/torca", "worker", "run"],
        "EnvironmentVariables": {"PATH": "/usr/bin"},
        "RunAtLoad": True,
        "KeepAlive": True,
        "ExitTimeOut": 60,
        "StandardOutPath": str(log),
        "StandardErrorPath": str(log),
    }
    awake = service.launchd_plist("/opt/bin/torca", None, {}, log_path=log, keep_awake=True)
    assert plistlib.loads(awake.encode())["ProgramArguments"][:3] == [
        "/usr/bin/caffeinate",
        "-s",
        "/opt/bin/torca",
    ]


def test_wsl_without_systemd_message(tmp_path: Path) -> None:
    run = Commands()
    system = _system(tmp_path, run, init_comm=lambda: "init")
    with pytest.raises(service.ServiceError) as error:
        service.install("systemd", system=system, exe="/t", state_dir=tmp_path, wsl=True)
    for part in ("/etc/wsl.conf", "[boot]", "systemd=true", "wsl --shutdown"):
        assert part in str(error.value)
    assert run.calls == []
    assert not service.service_path("systemd", system).exists()


@pytest.mark.parametrize(
    ("answer", "hinted"),
    [((0, "Linger=no\n"), True), ((1, ""), True), ((0, "Linger=yes\n"), False)],
)
def test_linger_hint(tmp_path: Path, answer: tuple[int, str], hinted: bool) -> None:
    system = _system(tmp_path, Commands({"show-user": answer, "is-active": (3, "")}))
    result = service.install("systemd", system=system, exe="/t", state_dir=tmp_path)
    assert any("sudo loginctl enable-linger octo-maintainer" in h for h in result.hints) is hinted
    assert "FAKE" not in result.path.read_text()


def test_reinstall_of_a_running_changed_unit_hints_a_restart(tmp_path: Path) -> None:
    system = _system(tmp_path, Commands({"show-user": (0, "Linger=yes")}))
    service.install("systemd", system=system, exe="/old", state_dir=tmp_path)
    result = service.install("systemd", system=system, exe="/new", state_dir=tmp_path)
    assert "systemctl --user restart" in result.hints[0]


def test_uninstall_keeps_the_unit_when_it_cannot_be_stopped(tmp_path: Path) -> None:
    system = _system(tmp_path, Commands({"disable": (1, "")}))
    path = service.service_path("systemd", system)
    path.parent.mkdir(parents=True)
    path.write_text("x")
    with pytest.raises(service.ServiceError):
        service.uninstall("systemd", system=system)
    assert path.exists()


def test_launchd_install_and_uninstall(tmp_path: Path) -> None:
    run = Commands({"print": (113, "")})
    system = _system(tmp_path, run, platform="darwin")
    result = service.install("launchd", system=system, exe="/t", state_dir=tmp_path / "state")
    assert run.calls[-1] == ["launchctl", "bootstrap", "gui/1000", str(result.path)]
    run = SlowBootout(polls=0)
    system = _system(tmp_path, run, platform="darwin")
    assert service.uninstall("launchd", system=system).removed
    assert ["launchctl", "bootout", "gui/1000/com.torcahq.torca.worker"] in run.calls
    assert not result.path.exists()


def test_launchd_bootstrap_failure_is_retried_then_reported(tmp_path: Path) -> None:
    run = Commands({"print": (113, ""), "bootstrap": (5, "")})
    system = _system(tmp_path, run, platform="darwin")
    with pytest.raises(service.ServiceError):
        service.install("launchd", system=system, exe="/t", state_dir=tmp_path / "state")
    assert sum("bootstrap" in call for call in run.calls) == 5


class SlowBootout(Commands):
    """``launchctl print`` still finds the agent for ``polls`` calls after ``bootout``."""

    def __init__(self, polls: int) -> None:
        super().__init__()
        self.polls = polls

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        result = super().__call__(argv)
        if "print" in argv and any("bootout" in call for call in self.calls):
            if self.polls == 0:
                result.returncode = 113
            else:
                self.polls -= 1
        return result


def _installed_agent(system: service.System) -> Path:
    path = service.service_path("launchd", system)
    path.parent.mkdir(parents=True)
    path.write_text("x")
    return path


def test_launchd_uninstall_waits_until_the_agent_is_gone(tmp_path: Path) -> None:
    run = SlowBootout(polls=3)
    waits: list[float] = []
    system = _system(tmp_path, run, platform="darwin", sleep=waits.append)
    path = _installed_agent(system)
    assert service.uninstall("launchd", system=system).removed
    assert run.calls[-1] == ["launchctl", "print", "gui/1000/com.torcahq.torca.worker"]
    assert run.polls == 0
    assert len(waits) == 3
    assert not path.exists()


def test_launchd_uninstall_fails_when_the_agent_never_stops(tmp_path: Path) -> None:
    waits: list[float] = []
    system = _system(tmp_path, Commands(), platform="darwin", sleep=waits.append)
    path = _installed_agent(system)
    with pytest.raises(service.ServiceError, match="still loaded"):
        service.uninstall("launchd", system=system)
    assert sum(waits) >= service.STOP_TIMEOUT_S
    assert path.exists()
