"""The core wheel does not carry the test helpers (LEAN-TESTING-OUT)."""

from __future__ import annotations

import importlib
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
UV = shutil.which("uv")


@pytest.fixture(scope="module")
def wheel_names(tmp_path_factory: pytest.TempPathFactory) -> list[str]:
    if UV is None:
        pytest.skip("uv is needed to build the wheel")
    out = tmp_path_factory.mktemp("wheel")
    subprocess.run(  # noqa: S603 - absolute uv path, fixed arguments
        [UV, "build", "--wheel", "--out-dir", str(out), str(ROOT)],
        check=True,
        capture_output=True,
    )
    (wheel,) = out.glob("torca_cli-*.whl")
    return zipfile.ZipFile(wheel).namelist()


def test_wheel_has_only_the_thin_testing_module(wheel_names: list[str]) -> None:
    assert not [n for n in wheel_names if n.startswith("torca/testing/")]
    assert not [n for n in wheel_names if n.startswith("torca_testing/")]
    assert "torca/testing.py" in wheel_names


def test_wheel_keeps_the_fault_hooks(wheel_names: list[str]) -> None:
    assert "torca/faults.py" in wheel_names


def test_thin_module_names_the_package_when_missing() -> None:
    code = (
        "import sys\n"
        "sys.modules['torca_testing'] = None\n"  # makes `import torca_testing` fail
        "try:\n"
        "    import torca.testing\n"
        "except ImportError as exc:\n"
        "    print(exc)\n"
    )
    done = subprocess.run(  # noqa: S603 - fixed arguments
        [sys.executable, "-c", code], check=True, capture_output=True, text=True
    )
    assert "torca-testing" in done.stdout


def test_thin_module_is_the_real_one() -> None:
    for name in ("conformance", "feeder"):
        assert importlib.import_module(f"torca.testing.{name}") is importlib.import_module(
            f"torca_testing.{name}"
        )
