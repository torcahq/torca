"""Moved to the package ``torca-testing`` (import name ``torca_testing``).

This thin module stays for one release: with ``torca-testing`` installed, ``torca.testing`` and
every submodule (``torca.testing.conformance``, ...) is the same module as ``torca_testing``'s.
Without it, importing raises an error that names the package.
"""

from __future__ import annotations

import importlib
import importlib.abc
import importlib.machinery
import sys
from types import ModuleType

_PACKAGE = "torca-testing"
_REAL = "torca_testing"


def _real(name: str) -> ModuleType:
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name == _REAL:
            raise ImportError(
                f"torca.testing moved to the package {_PACKAGE!r} (import name {_REAL!r}); "
                "install it from plugins/torca-testing of the torca repository "
                f"(docs/writing-plugins.md), and import {_REAL} instead"
            ) from exc
        raise


class _Alias(importlib.abc.Loader):
    def __init__(self, real: str) -> None:
        self._real = real

    def create_module(self, spec: importlib.machinery.ModuleSpec) -> ModuleType:
        return _real(self._real)

    def exec_module(self, module: ModuleType) -> None:
        return None


class _Finder(importlib.abc.MetaPathFinder):
    def find_spec(
        self, fullname: str, path: object = None, target: ModuleType | None = None
    ) -> importlib.machinery.ModuleSpec | None:
        if not fullname.startswith("torca.testing."):
            return None
        real = _REAL + fullname[len("torca.testing") :]
        return importlib.machinery.ModuleSpec(fullname, _Alias(real))


_pkg = _real(_REAL)
# Submodules of the old package resolve to the real ones, not to copies.
__path__: list[str] = list(getattr(_pkg, "__path__", []))
sys.meta_path.insert(0, _Finder())


def __getattr__(name: str) -> object:
    return getattr(_pkg, name)
