from pathlib import Path

import pytest

from torca.config.schema import HostConfig
from torca.host.capabilities import (
    LinuxFactSource,
    capabilities_of,
    detect,
    missing,
    satisfies,
)

MEMINFO = "MemTotal:       16384000 kB\nMemFree:         1000000 kB\nMemAvailable:    9000000 kB\n"


def proc(root: Path, *, osrelease: str, version: str, meminfo: str = MEMINFO) -> LinuxFactSource:
    (root / "proc/sys/kernel").mkdir(parents=True)
    (root / "proc/sys/kernel/osrelease").write_text(osrelease)
    (root / "proc/version").write_text(version)
    (root / "proc/meminfo").write_text(meminfo)
    return LinuxFactSource(root)


class Fixed(LinuxFactSource):
    def system(self) -> str:
        return "linux"

    def machine(self) -> str:
        return "x86_64"

    def cpu_count(self) -> int:
        return 8


def fixed(root: Path, **kw: str) -> Fixed:
    src = proc(root, **kw)
    return Fixed(src._root)


def test_detect_linux_facts(tmp_path: Path) -> None:
    src = fixed(
        tmp_path,
        osrelease="6.8.0-generic\n",
        version="Linux version 6.8.0-generic (builder@host) #1 SMP\n",
    )
    assert detect(src) == {"os:linux", "arch:x86_64", "cpu:8", "ram_gb:16"}


def test_detect_wsl2_facts(tmp_path: Path) -> None:
    src = fixed(
        tmp_path,
        osrelease="5.15.153.1-microsoft-standard-WSL2\n",
        version="Linux version 5.15.153.1-microsoft-standard-WSL2 #1 SMP\n",
    )
    assert detect(src) == {"os:linux", "arch:x86_64", "cpu:8", "ram_gb:16", "wsl"}


def test_detect_without_proc_files(tmp_path: Path) -> None:
    assert detect(Fixed(tmp_path)) == {"os:linux", "arch:x86_64", "cpu:8"}


def test_detect_real_source_has_core_facts() -> None:
    assert any(c.startswith("arch:") for c in detect())


@pytest.mark.parametrize(
    ("requires", "caps", "ok", "absent"),
    [
        ([], {"os:linux"}, True, []),
        (["docker"], {"os:linux", "docker"}, True, []),
        (["docker", "wsl"], {"docker"}, False, ["wsl"]),
        (["special"], set(), False, ["special"]),
        (["os:linux", "docker"], {"docker", "os:linux", "extra"}, True, []),
    ],
)
def test_capabilities_declared_and_required(
    requires: list[str], caps: set[str], ok: bool, absent: list[str]
) -> None:
    assert satisfies(requires, caps) is ok
    assert missing(requires, caps) == absent


def test_declared_capabilities_join_detected(tmp_path: Path) -> None:
    host = HostConfig.model_validate({"capabilities": ["docker"]})
    caps = capabilities_of(host, Fixed(tmp_path))
    assert "docker" in caps
    assert "os:linux" in caps
    assert satisfies(["docker", "os:linux"], caps)
