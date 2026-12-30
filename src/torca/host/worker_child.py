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

Before sharing, the load gate (LOAD-GATE, :mod:`torca.host.load_gate`) measures this machine at
every poll and says how many new runs may start now: none while it is busy (unless this worker
runs nothing), at most a step of a few otherwise. Runs it does not take stay Scheduled in their
queue; nothing is declined. A failure of the gate means no limit, so it never stops the worker
from taking work.

While the host drains (``torca worker drain``: the file :data:`torca.paths.DRAIN_FILE`, checked at
every poll) no new run starts, whatever the gate and the slots say, so that a busy pool cannot keep
the host from becoming empty. The same holds while a hard host check fails (the Watchkeeper's file
:data:`torca.paths.HOLD_FILE`): the child takes nothing new and is stopped once nothing it took is
still starting.

With ``slots = "auto"`` (SLOTS-AUTO, :mod:`torca.host.slots`) the child also works out at every poll
how many jobs fit on this machine now, with the same rule as the Watchkeeper's host report.
Prefect's own ``--limit`` stays ``host.toml`` ``limit`` (the most), so the child is never restarted
for a new number: it takes no more new runs than the effective number minus the slots it holds, in
the sharing and in the fallback paths alike. A running run is never stopped when the number falls.
Without the settings (``slots = "fixed"``) or on a failure the number is ``limit``.
"""

from __future__ import annotations

import logging
import os
import sys
import time
import warnings
from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from typing import Any

import anyio.to_thread
from prefect.settings import PREFECT_WORKER_QUERY_SECONDS
from prefect.workers.process import ProcessWorker

from torca import machines, paths, prefect_io
from torca.host import spread
from torca.host.load import LoadReading, LoadSampler
from torca.host.load_gate import GateSettings, LoadGate
from torca.host.slots import Settings as SlotsSettings
from torca.host.slots import Slots
from torca.host.slots_io import make_slots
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


def _draining() -> bool:
    """Whether ``torca worker drain`` is on or the Watchkeeper holds new work (a hard host check
    fails); ``False`` when that cannot be read."""
    try:
        state = paths.state_dir()
        return (state / paths.DRAIN_FILE).exists() or (state / paths.HOLD_FILE).exists()
    except OSError as exc:
        log.warning("cannot check whether this host drains, taking work: %s", exc)
        return False


def _make_gate() -> LoadGate | None:
    """The load gate from the child's environment; ``None`` (no gate) without settings or on an
    error."""
    try:
        settings = GateSettings.from_env(os.environ)
        return None if settings is None else LoadGate(settings, clock=lambda: _monotonic())
    except Exception as exc:
        log.warning("cannot set up the load gate, taking work without it: %s", exc)
        return None


def _make_slots(gate: LoadGate | None) -> Slots | None:
    """SLOTS-AUTO from the child's environment; ``None`` (``limit`` applies) without settings or
    on an error. It uses the memory the load gate measured at this poll, or measures itself."""
    try:
        settings = SlotsSettings.from_env(os.environ)
        if settings is None:
            return None
        if gate is not None:
            return make_slots(settings, lambda: gate.reading)
        sampler = LoadSampler(clock=lambda: _monotonic())

        def reading() -> LoadReading:
            return sampler.sample()

        return make_slots(settings, reading)
    except Exception as exc:
        log.warning("cannot set up automatic slots, using the limit: %s", exc)
        return None


def _read_machines() -> machines.MachinesEnvelope | None:
    """The bindings of the queues and the labels of the hosts (QUEUES-MACHINES); ``None`` when
    they cannot be read or the Bridge published none (blocking): marked runs are then left alone,
    since a missing variable can be a publish that failed."""
    try:
        value = prefect_io.read_variable(machines.MACHINES_VARIABLE)
        if value is None:
            return None
        return machines.MachinesEnvelope.model_validate(value)
    except Exception as exc:
        log.warning("cannot read which machines the queues may use, leaving marked runs: %s", exc)
        return None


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
            self._torca_gate = _make_gate()
            self._torca_was_busy = False
            self._torca_was_draining = False
            self._torca_slots = _make_slots(self._torca_gate)
            self._torca_effective: int | None = self._torca_limit
            """The effective number of slots at the last poll (SLOTS-AUTO)."""
            self._torca_machines: machines.MachinesEnvelope | None = None
            """The bindings read at this poll; ``None`` when they could not be read."""

        async def _get_scheduled_flow_runs(self) -> Responses:
            responses = await super()._get_scheduled_flow_runs()
            responses = await self._torca_bind(responses)
            take = await self._torca_take()
            take = await self._torca_fit(take)
            try:
                return await self._torca_share(responses, take)
            except Exception as exc:  # fail open: take every run, as before SPREAD
                log.warning("cannot work out this worker's share, taking every run: %s", exc)
                return self._torca_fallback(responses, take)

        async def _torca_bind(self, responses: Responses) -> Responses:
            """Drop the runs of a queue bound to machines that this host does not match
            (QUEUES-MACHINES). Nothing later (sharing, overdue, the fallback) sees them. When the
            bindings cannot be read, the marked runs are dropped and the others kept."""
            if not responses:
                return responses
            envelope = await anyio.to_thread.run_sync(_read_machines)
            self._torca_machines = envelope
            try:
                kept = [
                    r
                    for r in responses
                    if machines.allowed(frozenset(r.flow_run.tags or ()), self.name, envelope)
                ]
            except Exception as exc:  # never take a run that might be bound elsewhere
                log.warning("cannot check which machines a run may use: %s", exc)
                kept = [
                    r
                    for r in responses
                    if machines.BOUND_TAG not in (getattr(r.flow_run, "tags", None) or ())
                ]
            left = len(responses) - len(kept)
            if left:
                log.debug("leaving %d run(s) of queues bound to other machines", left)
            return kept

        def _torca_only(
            self,
            response: Any,  # noqa: ANN401 - Prefect's response
            others: Sequence[spread.Peer],
        ) -> frozenset[str] | None:
            """The peers that may take a run of a bound queue; ``None`` for any."""
            envelope = self._torca_machines
            tags = frozenset(response.flow_run.tags or ())
            if envelope is None or envelope.machines_of(machines.queue_of_tags(tags)) is None:
                return None
            return frozenset(p.name for p in others if machines.allowed(tags, p.name, envelope))

        async def _torca_take(self) -> int | None:
            """How many new runs may start now: none while the host drains, else what the load
            gate allows; ``None`` is no limit (no gate, or it failed)."""
            draining = _draining()
            if draining != self._torca_was_draining:
                self._torca_was_draining = draining
                log.info(
                    "this host drains or fails a check: taking no new run"
                    if draining
                    else "this host takes new runs again"
                )
            if draining:
                return 0
            gate = self._torca_gate
            if gate is None:
                return None
            try:
                busy = await anyio.to_thread.run_sync(gate.measure)
                if busy != self._torca_was_busy:
                    self._torca_was_busy = busy
                    if busy:
                        log.info("this machine is busy (%s): taking no new run", gate.reason)
                    else:
                        log.info("this machine is no longer busy: taking new runs again")
                return gate.allowance(int(self.limiter.borrowed_tokens))
            except Exception as exc:
                log.warning("cannot check this machine's load, taking work as before: %s", exc)
                return None

        async def _torca_fit(self, take: int | None) -> int | None:
            """``take`` cut to the free slots of the effective number (SLOTS-AUTO); unchanged
            with fixed slots or on a failure."""
            slots = self._torca_slots
            if slots is None:
                return take
            try:
                held = int(self.limiter.borrowed_tokens)
                before = self._torca_effective
                effective = await anyio.to_thread.run_sync(slots.update, _monotonic(), held)
                if self._torca_limit is not None:
                    effective = min(effective, self._torca_limit)
                self._torca_effective = effective
                if effective != before:
                    log.info("slots: %d of at most %d", effective, slots.limit)
                free = max(0, effective - held)
                return free if take is None else min(take, free)
            except Exception as exc:
                log.warning("cannot work out the slots, using the limit: %s", exc)
                return take

        def _torca_fallback(self, responses: Responses, take: int | None) -> Responses:
            """Every run, but no more new ones than the load gate allows."""
            if take is None:
                return responses
            try:
                return self._torca_keep(responses, [str(r.flow_run.id) for r in responses], take)
            except Exception:
                return responses

        def _torca_keep(self, responses: Responses, ids: list[str], take: int) -> Responses:
            fresh = [i for i in ids if i not in self._torca_mine]
            self._torca_record(fresh[:take])
            return [r for i, r in zip(ids, responses, strict=True) if i in self._torca_mine]

        def _torca_record(self, chosen: Collection[str]) -> None:
            """``chosen`` runs are passed on to be started now."""
            now = _monotonic()
            new = [i for i in chosen if i not in self._torca_mine]
            for i in new:
                self._torca_mine[i] = now
            if self._torca_gate is not None:
                self._torca_gate.started(len(new))

        async def _torca_share(self, responses: Responses, take: int | None = None) -> Responses:
            now = _monotonic()
            ids = [str(r.flow_run.id) for r in responses]
            self._torca_seen = {i: self._torca_seen.get(i, now) for i in ids}
            self._torca_mine = {i: t for i, t in self._torca_mine.items() if now - t < MINE_TTL_S}
            if not responses:
                return responses
            limit = self._torca_effective if self._torca_slots is not None else self._torca_limit
            if limit is None:
                return responses if take is None else self._torca_keep(responses, ids, take)
            if take == 0:  # draining, busy or full: leave every new run in its queue
                left = sum(1 for i in ids if i not in self._torca_mine)
                if left:
                    log.debug("taking none: leaving %d waiting run(s) in the queue", left)
                return self._torca_keep(responses, ids, 0)
            others, active = await anyio.to_thread.run_sync(_shared_snapshot, self.name)
            load = int(self.limiter.borrowed_tokens)
            if not others:
                free = max(0, limit - load)
                if take is not None:
                    free = min(free, take)
                chosen = set([i for i in ids if i not in self._torca_mine][:free])
            else:
                grace = spread.GRACE_POLLS * float(PREFECT_WORKER_QUERY_SECONDS.value())
                waiting = [
                    spread.Waiting(
                        i,
                        r.flow_run.work_queue_name,
                        overdue=now - self._torca_seen[i] >= grace,
                        only=self._torca_only(r, others),
                    )
                    for i, r in zip(ids, responses, strict=True)
                    if i not in self._torca_mine
                ]
                loads = spread.peer_loads(others, active, self._torca_mine)
                chosen = set(
                    spread.choose(
                        waiting,
                        load=load,
                        limit=limit,
                        others=others,
                        loads=loads,
                        take=take,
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
            self._torca_record(chosen)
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
