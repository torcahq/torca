"""Import boundaries inside ``src/torca`` (SPEC §8: every Prefect client call goes through
``torca.prefect_io``)."""

from __future__ import annotations

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
PACKAGE = SRC / "torca"
TESTING = SRC.parent / "plugins" / "torca-testing" / "src"

# The only module allowed to talk to the Prefect API, and the integration test harness (M1-E2-S4),
# which needs a raw client to set up servers in tests and is never used by torca itself.
CLIENT_ALLOWED = {"torca/prefect_io.py", "torca_testing/prefect_harness.py"}


def _client_imports(source: str) -> list[str]:
    """``prefect.client`` imports in ``source``, including ``from prefect import get_client``."""
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found += [a.name for a in node.names if _is_client(a.name)]
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            if _is_client(node.module):
                found.append(node.module)
            elif node.module == "prefect":
                found += [f"prefect.{a.name}" for a in node.names if a.name in _CLIENT_NAMES]
    return found


_CLIENT_NAMES = {"client", "get_client"}


def _is_client(module: str) -> bool:
    return module == "prefect.client" or module.startswith("prefect.client.")


def _prefect_imports(source: str) -> list[str]:
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found += [a.name for a in node.names if a.name.split(".")[0] == "prefect"]
        elif (
            isinstance(node, ast.ImportFrom)
            and node.module
            and node.level == 0
            and node.module.split(".")[0] == "prefect"
        ):
            found.append(node.module)
    return found


def test_prefect_client_import_boundary() -> None:
    offenders = {}
    paths = [(SRC, p) for p in sorted(PACKAGE.rglob("*.py"))]
    paths += [(TESTING, p) for p in sorted((TESTING / "torca_testing").rglob("*.py"))]
    for root, path in paths:
        rel = path.relative_to(root).as_posix()
        if rel in CLIENT_ALLOWED:
            continue
        imports = _client_imports(path.read_text(encoding="utf-8"))
        if imports:
            offenders[rel] = imports
    assert offenders == {}, f"only torca.prefect_io may import the Prefect client: {offenders}"


def test_fake_prefect_io_imports_no_prefect() -> None:
    source = (TESTING / "torca_testing" / "fake_prefect_io.py").read_text(encoding="utf-8")
    assert _prefect_imports(source) == []


def test_boundary_check_finds_client_imports() -> None:
    bad = """
import prefect.client.orchestration
from prefect.client.schemas.objects import FlowRun
from prefect import get_client
from prefect import client
def f():
    from prefect.client import orchestration
"""
    assert _client_imports(bad) == [
        "prefect.client.orchestration",
        "prefect.client.schemas.objects",
        "prefect.get_client",
        "prefect.client",
        "prefect.client",
    ]
    allowed = """
from prefect import flow, serve
from prefect.states import Cancelled
from prefect.exceptions import TerminationSignal
import prefect
"""
    assert _client_imports(allowed) == []
