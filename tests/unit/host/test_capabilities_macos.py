import sys
from collections.abc import Sequence
from pathlib import Path

import pytest

from torca.host import capabilities
from torca.host.capabilities import LinuxFactSource, MacFactSource, detect

FIXTURES = Path(__file__).parents[2] / "fixtures/host/macos"


def fixture_run(argv: Sequence[str]) -> str | None:
    assert list(argv[:2]) == ["/usr/sbin/sysctl", "-n"]
    return (FIXTURES / f"sysctl_{argv[2].replace('.', '_')}.txt").read_text()


def test_macos_facts_from_fixtures() -> None:
    assert detect(MacFactSource(fixture_run)) == {"os:darwin", "arch:arm64", "cpu:8", "ram_gb:16"}


def test_macos_facts_when_sysctl_fails() -> None:
    found = detect(MacFactSource(lambda _argv: None))
    assert "os:darwin" in found
    assert any(c.startswith("cpu:") for c in found)
    assert not any(c.startswith("ram_gb:") for c in found)


def test_source_follows_platform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(capabilities, "MacFactSource", lambda: MacFactSource(fixture_run))
    assert "os:darwin" in detect()


def test_wsl_detected(tmp_path: Path) -> None:
    class Linux(LinuxFactSource):
        def system(self) -> str:
            return "linux"

    osrelease = tmp_path / "proc/sys/kernel/osrelease"
    osrelease.parent.mkdir(parents=True)
    osrelease.write_text("5.15.153.1-microsoft-standard-WSL2\n")
    assert "wsl" in detect(Linux(tmp_path))
    osrelease.write_text("6.8.0-generic\n")
    assert "wsl" not in detect(Linux(tmp_path))
