"""The Watchkeeper's worker child: ``prefect worker start`` with a process worker that takes only
its share of the waiting runs (SPREAD, :mod:`torca.host.spread`, docs/queues.md).

``python -m torca.host.worker_child worker start --pool torca --type process …`` runs Prefect's own
CLI with the same arguments as ``prefect worker start``. Importing this module defines
:class:`TorcaProcessWorker`, a subclass of Prefect's ``ProcessWorker`` with the same worker type
``process``; Prefect's worker registry then returns it for ``--type process``, so the CLI, its
signal handling and the pool checks stay Prefect's.

The subclass changes one thing: the list of Scheduled runs a poll returns is cut down to this
worker's share before Prefect submits it. To do that it overrides
``BaseWorker._get_scheduled_flow_runs``, a private Prefect method (there is no public hook between
fetching and submitting); ``tests/unit/host/test_worker_child.py`` checks that Prefect still calls
it from ``get_and_submit_flow_runs`` and submits only what it returns. When anything goes wrong
(Prefect unreachable, an unreadable answer), the poll keeps every run, as before SPREAD.
"""

from __future__ import annotations

import logging
import sys
import time
import warnings
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import anyio.to_thread
from prefect.settings import PREFECT_WORKER_QUERY_SECONDS
from prefect.workers.process import ProcessWorker

from torca import prefect_io
from torca.host import spread
from torca.prefect_io import StateType

__all__ = ["TorcaProcessWorker", "main"]

Responses = list[Any]
"""Prefect's ``list[WorkerFlowRunResponse]``, whose class lives in ``prefect.client``, which only
:mod:`torca.prefect_io` imports; ``.flow_run`` is a ``FlowRun``."""

log = logging.getLogger("prefect.torca.worker_child")
"""Under ``prefect``, so that Prefect's logging setup shows it next to the worker's own lines."""

MINE_TTL_S = 600.0
"""How long a run this worker passed on to Prefect counts as its own while it has no host tag."""


_monotonic = time.monotonic


def _shared_snapshot(me: str) -> tuple[list[spread.Peer], list[prefect_io.RunInfo]]:
    """The peers of ``me`` and, if there are any, the Pending and Running runs (blocking)."""
    now = datetime.now(UTC)
    others = spread.peers(prefect_io.read_host_reports().values(), me, now)
    if not others:
        return [], []
    active = prefect_io.find_runs(["torca"], [StateType.PENDING, StateType.RUNNING])
    return others, active


with warnings.catch_warnings():
    # Prefect warns that the type key "process" now names this class: that is the point.
    warnings.simplefilter("ignore", UserWarning)

    class TorcaProcessWorker(ProcessWorker):
        """Prefect's process worker that takes only its share of the waiting runs."""

        type = "process"

        def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401 - Prefect's own
            super().__init__(*args, **kwargs)
            self._torca_limit: int | None = kwargs.get("limit")
            self._torca_seen: dict[str, float] = {}
            """When this worker first saw each run that is still waiting (monotonic)."""
            self._torca_mine: dict[str, float] = {}
            """Runs this worker passed on to be submitted, and when."""

        async def _get_scheduled_flow_runs(self) -> Responses:
            responses = await super()._get_scheduled_flow_runs()
            try:
                return await self._torca_share(responses)
            except Exception as exc:  # fail open: take every run, as before SPREAD
                log.warning("cannot work out this worker's share, taking every run: %s", exc)
                return responses

        async def _torca_share(self, responses: Responses) -> Responses:
            now = _monotonic()
            ids = [str(r.flow_run.id) for r in responses]
            self._torca_seen = {i: self._torca_seen.get(i, now) for i in ids}
            self._torca_mine = {i: t for i, t in self._torca_mine.items() if now - t < MINE_TTL_S}
            if not responses or self._torca_limit is None:
                return responses
            others, active = await anyio.to_thread.run_sync(_shared_snapshot, self.name)
            load = int(self.limiter.borrowed_tokens)
            if not others:
                free = max(0, self._torca_limit - load)
                chosen = set([i for i in ids if i not in self._torca_mine][:free])
            else:
                grace = spread.GRACE_POLLS * float(PREFECT_WORKER_QUERY_SECONDS.value())
                waiting = [
                    spread.Waiting(
                        i,
                        r.flow_run.work_queue_name,
                        overdue=now - self._torca_seen[i] >= grace,
                    )
                    for i, r in zip(ids, responses, strict=True)
                    if i not in self._torca_mine
                ]
                loads = spread.peer_loads(others, active, self._torca_mine)
                chosen = set(
                    spread.choose(
                        waiting,
                        load=load,
                        limit=self._torca_limit,
                        others=others,
                        loads=loads,
                    )
                )
                left = len(waiting) - len(chosen)
                if left:
                    log.debug(
                        "taking %d of %d waiting run(s); leaving %d to %s",
                        len(chosen),
                        len(waiting),
                        left,
                        ", ".join(f"{p.name} ({loads.get(p.name, 0)} running)" for p in others),
                    )
            for i in chosen:
                self._torca_mine.setdefault(i, now)
            # Runs taken at an earlier poll and still Scheduled stay in the list: Prefect skips
            # the ones it is submitting and tries again the ones it could not submit.
            return [r for i, r in zip(ids, responses, strict=True) if i in self._torca_mine]


def main(argv: Sequence[str] | None = None) -> None:
    """Run Prefect's CLI (``argv`` as for ``prefect``) with :class:`TorcaProcessWorker` as the
    ``process`` worker."""
    from prefect.cli import app

    sys.argv = ["prefect", *(sys.argv[1:] if argv is None else argv)]
    app()


if __name__ == "__main__":
    main()
