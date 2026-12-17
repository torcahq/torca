"""Test kit for feeders: programs that turn items of another system into torca tickets.

A feeder names each item with an ``external_ref``, so that running it again adds nothing. Check
that with a throwaway Bridge::

    from torca.testing.feeder import assert_idempotent_import, temp_bridge


    def test_my_feeder(tmp_path):
        bridge = temp_bridge(tmp_path, projects=["app"])

        def feed():
            subprocess.run([sys.executable, "my_feeder.py"], env=bridge.env, check=True)

        assert_idempotent_import(feed, bridge.store)

The names in ``__all__`` are stable within
:data:`torca.testing.conformance.SUITE_VERSION`. This module does not need pytest.
"""

from __future__ import annotations

import os
import sys
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from torca.store import DB_NAME, Store, Ticket

__all__ = ["TempBridge", "assert_idempotent_import", "temp_bridge"]


@dataclass(frozen=True)
class TempBridge:
    """A throwaway Bridge: its ticket store, and the environment that points ``torca`` at it."""

    store: Store
    env: dict[str, str]
    """For a feeder that runs in a subprocess: this process's environment with its ``TORCA_*``
    variables replaced, and the folder of this Python (where ``torca`` is) first on ``PATH``."""


def temp_bridge(folder: Path, *, projects: Sequence[str] = ("app",)) -> TempBridge:
    """Set up a Bridge under ``folder`` (for example ``tmp_path``) that knows ``projects``.

    It has a config and an empty ticket store, which is all ``torca ticket add`` needs: no server
    is started. Project names are plain TOML keys (letters, digits, ``-`` and ``_``).
    """
    folder = folder.resolve()
    config_dir, data_dir = folder / "config", folder / "data"
    config_dir.mkdir(parents=True, exist_ok=True)
    tables = ['[bridge]\ninstallation = "test"\n', '[publishers.github]\ntype = "github"\n']
    tables += [
        f"[projects.{name}]\n"
        f'repo = "https://example.org/example-org/{name}.git"\n'
        'publisher = "github"\n'
        for name in projects
    ]
    config = config_dir / "torca.toml"
    config.write_text("\n".join(tables), encoding="utf-8")

    env = {k: v for k, v in os.environ.items() if not k.startswith("TORCA_")}
    env |= {
        "TORCA_CONFIG": str(config),
        "TORCA_CONFIG_DIR": str(config_dir),
        "TORCA_DATA_DIR": str(data_dir),
        "TORCA_STATE_DIR": str(folder / "state"),
    }
    scripts = str(Path(sys.executable).parent)
    env["PATH"] = os.pathsep.join(filter(None, (scripts, env.get("PATH"))))
    return TempBridge(store=Store(data_dir / DB_NAME), env=env)


def assert_idempotent_import(feed: Callable[[], object], store: Store) -> list[Ticket]:
    """Run ``feed`` twice and check that ``store`` got one ticket per ``external_ref``.

    ``feed`` imports the same items into ``store`` on every call. Raises :class:`AssertionError`
    if the first run adds no ticket, if a ticket it adds has no ``external_ref``, if the second
    run adds a ticket, or if two tickets share an ``external_ref``. Return the tickets added.
    """
    before = {t.id for t in store.list_tickets()}
    feed()
    first = [t for t in store.list_tickets() if t.id not in before]
    if not first:
        raise AssertionError("the feeder added no ticket")
    unnamed = sorted(t.id for t in first if t.external_ref is None)
    if unnamed:
        raise AssertionError(f"tickets without an external_ref: {unnamed}")

    feed()
    tickets = store.list_tickets()
    seen = before | {t.id for t in first}
    again = sorted(f"{t.id} ({t.external_ref})" for t in tickets if t.id not in seen)
    if again:
        raise AssertionError(f"the second run added tickets: {', '.join(again)}")
    counts = Counter(t.external_ref for t in tickets if t.external_ref is not None)
    shared = sorted(ref for ref, count in counts.items() if count > 1)
    if shared:
        raise AssertionError(f"more than one ticket for external_ref: {', '.join(shared)}")
    return first
