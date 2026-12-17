"""The ``stdout`` notification channel: one block of text per notice (SPEC §5.4)."""

from __future__ import annotations

import sys
from typing import TextIO

from torca.plugins import CheckResult, Notification

__all__ = ["StdoutNotifier"]


class StdoutNotifier:
    """Prints a notice to standard output (or the stream given)."""

    PLUGIN_NAME = "stdout"
    type = "stdout"

    def __init__(self, stream: TextIO | None = None) -> None:
        self._stream = stream

    def send(self, n: Notification) -> bool:
        out = self._stream if self._stream is not None else sys.stdout
        try:
            lines = [f"[torca] {n.severity.upper()} {n.kind}: {n.title}"]
            if n.body_md:
                lines.append(n.body_md)
            lines.extend(f"  {name}: {url}" for name, url in n.links.items())
            out.write("\n".join(lines) + "\n")
            out.flush()
        except (OSError, ValueError):
            return False
        return True

    def healthcheck(self) -> CheckResult:
        return CheckResult(ok=True, detail="stdout")
