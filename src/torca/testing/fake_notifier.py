"""A notifier that records what it was asked to send in a JSON file (SPEC §12.1).

The file holds ``{"fail": bool, "attempts": int, "sent": [...]}``. While ``fail`` is set,
:meth:`FakeNotifier.send` returns ``False`` and records nothing in ``sent``, like a broken channel;
it never raises. The switch lives in the file, so a test can flip it for a notifier that runs in
another process.
"""

from __future__ import annotations

import fcntl
import json
from pathlib import Path
from typing import Any

from torca.plugins import CheckResult, Notification

__all__ = ["FakeNotifier"]


class FakeNotifier:
    """Implements :class:`~torca.plugins.Notifier`."""

    def __init__(self, path: Path | str, *, fail: bool = False) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if fail or not self.path.exists():
            self._update(lambda d: d.update(fail=fail))

    def send(self, n: Notification) -> bool:
        try:
            ok = False

            def record(data: dict[str, Any]) -> None:
                nonlocal ok
                data["attempts"] += 1
                ok = not data["fail"]
                if ok:
                    data["sent"].append(n.model_dump(mode="json"))

            self._update(record)
            return ok
        except (OSError, ValueError):
            return False

    def healthcheck(self) -> CheckResult:
        failing = self._state()["fail"]
        return CheckResult(ok=not failing, detail="failing on demand" if failing else "fake")

    # --------------------------------------------------------------------------- test controls

    def set_failing(self, fail: bool = True) -> None:
        self._update(lambda d: d.update(fail=fail))

    def sent(self) -> list[Notification]:
        """What was delivered, oldest first."""
        return [Notification.model_validate(x) for x in self._state()["sent"]]

    @property
    def attempts(self) -> int:
        """Calls to ``send``, delivered or not."""
        return int(self._state()["attempts"])

    # ------------------------------------------------------------------------------- internals

    def _state(self) -> dict[str, Any]:
        try:
            data: dict[str, Any] = json.loads(self.path.read_text())
        except FileNotFoundError:
            data = {}
        return {"fail": False, "attempts": 0, "sent": [], **data}

    def _update(self, change: Any) -> None:  # noqa: ANN401 - a callable that edits the dict
        with open(self.path.with_name(self.path.name + ".lock"), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = self._state()
            change(data)
            tmp = self.path.with_name(self.path.name + ".tmp")
            tmp.write_text(json.dumps(data, indent=2))
            tmp.replace(self.path)
