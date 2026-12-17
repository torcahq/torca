"""Find the entries of a plug-in package by scanning it (plan decision B3: one file per entry).

Used for record kinds and request arguments here, and by :mod:`torca.cloud.registry` for
collectors, request handlers and topic sources, so that every seam is discovered the same way.
"""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable
from types import ModuleType
from typing import Any


def modules_in(package: str) -> list[ModuleType]:
    """Import and return every direct submodule of ``package``, sorted by name.

    Modules whose name starts with ``_`` are skipped (helpers, not entries). A package that does
    not exist yet gives an empty list, so a seam with no entries is not an error.
    """
    try:
        root = importlib.import_module(package)
    except ModuleNotFoundError as exc:
        if exc.name is not None and package.startswith(exc.name):
            return []
        raise
    path = getattr(root, "__path__", None)
    if path is None:
        return []
    found = [
        importlib.import_module(f"{package}.{info.name}")
        for info in pkgutil.iter_modules(path)
        if not info.name.startswith("_")
    ]
    return sorted(found, key=lambda module: module.__name__)


def classes_in(package: str, base: type, accept: Callable[[type], bool]) -> list[type[Any]]:
    """Every class defined in a submodule of ``package`` that subclasses ``base`` and is accepted.

    Only classes whose ``__module__`` is the scanned module count, so an imported base class or a
    class imported from another entry is not found twice.
    """
    out: list[type[Any]] = []
    for module in modules_in(package):
        for value in vars(module).values():
            if (
                isinstance(value, type)
                and value is not base
                and issubclass(value, base)
                and value.__module__ == module.__name__
                and accept(value)
            ):
                out.append(value)
    return out


def index_by[T](classes: list[type[T]], attr: str, seam: str) -> dict[str, type[T]]:
    """Map ``cls.<attr>`` to ``cls``; two entries with the same name are an error."""
    out: dict[str, type[T]] = {}
    for cls in classes:
        name = getattr(cls, attr)
        if name in out:
            raise ValueError(
                f"two {seam} entries named {name!r}: "
                f"{out[name].__module__}.{out[name].__qualname__} and "
                f"{cls.__module__}.{cls.__qualname__}"
            )
        out[name] = cls
    return dict(sorted(out.items()))
