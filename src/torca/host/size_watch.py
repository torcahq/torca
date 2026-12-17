"""Watch a job's workspace size while the agent runs (SPEC §6.2 ``max_workspace_gb``, §9.1).

:class:`SizeWatch` is a daemon thread that measures a folder every ``interval_s`` seconds and sets
:attr:`SizeWatch.exceeded` once it is larger than ``limit_bytes``; then it stops measuring. The job
core turns that into a cancel of the runner and an ``infra_failure``. The walk uses
:func:`os.scandir`, never follows symbolic links and stops as soon as the total is over the limit.
"""

from __future__ import annotations

import logging
import os
import threading
from collections.abc import Callable
from pathlib import Path

__all__ = ["DEFAULT_INTERVAL_S", "GB", "SizeWatch", "folder_size"]

log = logging.getLogger(__name__)

#: Bytes in one GB, as for ``min_free_disk_gb`` (GiB).
GB = 1024**3
DEFAULT_INTERVAL_S = 30.0


def folder_size(path: Path, stop_over: int | None = None) -> int:
    """The bytes in the files under ``path`` (``st_size``, links not followed).

    With ``stop_over`` the walk stops early and returns as soon as the total is larger than it.
    Entries that vanish or cannot be read while walking are skipped.
    """
    total = 0
    stack = [os.fspath(path)]
    while stack:
        try:
            it = os.scandir(stack.pop())
        except OSError:
            continue
        with it:
            for entry in it:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                    else:
                        total += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    continue
                if stop_over is not None and total > stop_over:
                    return total
    return total


class SizeWatch:
    """A daemon thread that sets :attr:`exceeded` once ``path`` holds more than ``limit_bytes``.

    ``measure(path, limit_bytes)`` returns the folder's size (default :func:`folder_size`). Call
    :meth:`start` once and :meth:`stop` always (it joins the thread).
    """

    def __init__(
        self,
        path: Path,
        limit_bytes: int,
        interval_s: float = DEFAULT_INTERVAL_S,
        measure: Callable[[Path, int], int] = folder_size,
    ) -> None:
        self.path = Path(path)
        self.limit_bytes = limit_bytes
        self.interval_s = interval_s
        self.measure = measure
        self._exceeded = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="torca-size-watch", daemon=True)

    @property
    def exceeded(self) -> bool:
        """True once a measurement was over the limit."""
        return self._exceeded.is_set()

    @property
    def alive(self) -> bool:
        return self._thread.is_alive()

    def start(self) -> SizeWatch:
        self._thread.start()
        return self

    def stop(self, timeout: float | None = 5.0) -> None:
        """Stop the thread and wait for it (a measurement in progress finishes first)."""
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout)

    def __enter__(self) -> SizeWatch:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.stop()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                size = self.measure(self.path, self.limit_bytes)
            except Exception as exc:  # a failed measurement must not end the watch
                log.warning("size watch on %s: %s", self.path, exc)
            else:
                if size > self.limit_bytes:
                    log.warning(
                        "workspace %s is over its limit: %d > %d bytes",
                        self.path,
                        size,
                        self.limit_bytes,
                    )
                    self._exceeded.set()
                    return
            self._stop.wait(self.interval_s)
