"""``torca worker upgrade`` with real ``uv``: a local wheel index with a good and a bad build.

The wheels are small stand-ins named ``torca-cli``: their ``torca`` command answers ``--version``
and ``worker check`` (exit 0 for a good build, 4 for a bad one), so the installer, the check of the
new executable and the rollback run for real without building torca itself. ``uv`` installs into
a temporary tool folder, offline, from the local index only.
"""

from __future__ import annotations

import base64
import hashlib
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from torca.host import upgrade as upgrading
from torca.host.upgrade import UpgradeHost, UvInstaller

_MAIN = """import sys

VERSION = "{version}"
HEALTHY = {healthy}


def main() -> None:
    args = sys.argv[1:]
    if args == ["--version"]:
        print(f"torca {{VERSION}}")
        return
    if args[-2:] == ["worker", "check"]:
        print("host host-a: " + ("accepting" if HEALTHY else "not accepting"))
        sys.exit(0 if HEALTHY else 4)
    sys.exit(2)
"""


def _wheel(folder: Path, version: str, *, healthy: bool) -> Path:
    dist = f"torca_cli-{version}.dist-info"
    files = {
        "torca_stub/__init__.py": _MAIN.format(version=version, healthy=healthy),
        f"{dist}/METADATA": f"Metadata-Version: 2.1\nName: torca-cli\nVersion: {version}\n",
        f"{dist}/WHEEL": "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\n"
        "Tag: py3-none-any\n",
        f"{dist}/entry_points.txt": "[console_scripts]\ntorca = torca_stub:main\n",
    }
    record = []
    for name, text in files.items():
        digest = hashlib.sha256(text.encode()).digest()
        b64 = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
        record.append(f"{name},sha256={b64},{len(text.encode())}")
    record.append(f"{dist}/RECORD,,")
    files[f"{dist}/RECORD"] = "\n".join(record) + "\n"
    path = folder / f"torca_cli-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as archive:
        for name, text in files.items():
            archive.writestr(name, text)
    return path


@pytest.fixture
def uv_tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A private uv tool folder with stand-in torca-cli 1.10.0 installed; the index has 1.11.0
    (good) and 1.12.0 (its check fails)."""
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is not installed, so no wheel can be installed")
    index = tmp_path / "index"
    index.mkdir()
    try:
        _wheel(index, "1.10.0", healthy=True)
        _wheel(index, "1.11.0", healthy=True)
        _wheel(index, "1.12.0", healthy=False)
    except OSError as exc:
        pytest.skip(f"cannot build the test wheels: {exc}")
    for name, value in {
        "UV_TOOL_DIR": tmp_path / "tools",
        "UV_TOOL_BIN_DIR": tmp_path / "bin",
        "UV_CACHE_DIR": tmp_path / "cache",
        "UV_FIND_LINKS": index,
    }.items():
        monkeypatch.setenv(name, str(value))
    monkeypatch.setenv("UV_NO_INDEX", "1")
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.setenv("UV_PYTHON_DOWNLOADS", "never")
    first = subprocess.run(  # noqa: S603 - fixed command, no shell
        [uv, "tool", "install", "--python", sys.executable, "torca-cli==1.10.0"],
        capture_output=True,
        text=True,
        check=False,
    )
    if first.returncode != 0:
        pytest.skip(f"uv cannot install a local wheel here: {first.stderr.strip()}")
    return tmp_path


class Host:
    def __init__(self, installer: UvInstaller) -> None:
        self.installer = installer
        self.drained = False
        self.restarts = 0

    def steps(self) -> UpgradeHost:
        def drain() -> None:
            self.drained = True

        def undrain() -> None:
            self.drained = False

        def restart() -> None:
            self.restarts += 1

        def check() -> str:
            argv = upgrading.check_command(self.installer.executable, config=None, host_config=None)
            return upgrading.run_check(argv)

        return UpgradeHost(
            draining=lambda: self.drained,
            drain=drain,
            undrain=undrain,
            check=check,
            restart=restart,
        )


def test_upgrade_with_uv_and_roll_back(uv_tools: Path) -> None:
    installer = UvInstaller.from_uv()
    host = Host(installer)
    good = upgrading.upgrade(
        "1.11.0", installer=installer, host=host.steps(), state_dir=uv_tools / "state"
    )
    assert good.outcome == "upgraded", good.steps
    assert installer.current_version() == "1.11.0"
    assert not host.drained

    installer = UvInstaller.from_uv()  # a new command run reads the new receipt
    host = Host(installer)
    bad = upgrading.upgrade(
        "1.12.0", installer=installer, host=host.steps(), state_dir=uv_tools / "state"
    )
    assert bad.outcome == "rolled_back", bad.steps
    assert [s.name for s in bad.steps if not s.ok] == ["check 1.12.0"]
    assert installer.current_version() == "1.11.0"
    assert host.restarts == 1
    assert not host.drained
