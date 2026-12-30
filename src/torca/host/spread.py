"""Which waiting runs a worker takes at one poll, so that free workers share them (SPREAD).

A Prefect worker asks for the Scheduled runs of its queues every few seconds and submits every
run it gets until its own slots are full, so the first worker to ask takes a whole batch. torca's
worker child (:mod:`torca.host.worker_child`) asks the same way but passes the answer through
:func:`choose` first, which keeps only this worker's share:

- **Who else could take a run.** The other hosts with a fresh host report (at most
  :data:`FRESH_S` old) that is ``accepting``, not ``draining`` and not ``busy`` (LOAD-GATE),
  whose routes include the run's route and whose runner for the run's queue is available and
  logged in (:func:`peers`). A host with a stale, missing or unreadable report does not count, so
  this worker takes the run as it did before SPREAD.
- **How busy each one is.** This worker counts its own runs exactly (the runs its Prefect worker
  holds a slot for). Another host's runs are the Running runs that carry its host tag (the job
  flow adds it when it starts) plus its share of the Pending runs that are not this worker's (a
  Pending run has no host tag yet); see :func:`peer_loads`.
- **Levelling.** The waiting runs are taken in the order Prefect returns them (queue priority,
  then scheduled time). Each goes to the least busy worker that could take it and has a free slot,
  this worker on a tie. This worker keeps the runs that go to it and leaves the others.
- **Work conserving.** A run this worker has seen waiting for :data:`GRACE_POLLS` poll intervals
  is **overdue**: whoever is meant for it did not take it (it died, paused, filled up or is an old
  torca), so this worker takes it like before SPREAD, if it has a free slot. That is the longest
  extra wait SPREAD adds: the grace plus one poll.
- **Machines.** A run of a queue bound to machines (QUEUES-MACHINES, :mod:`torca.machines`) that
  this worker does not match never reaches :func:`choose`: the worker child drops it first, so
  the overdue rule cannot take it either. A peer that does not match is not a peer for it.
- **Load gate.** The worker child also asks :mod:`torca.host.load_gate` how many new runs its own
  machine may start now (``take``); :func:`choose` takes no more, overdue runs included, so a busy
  worker takes nothing. A busy peer is not a peer, so no run is held back for it.

Nothing is bound to a host: a run left for another worker stays Scheduled in its queue, and
Prefect's move to Pending still lets only one worker start it.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from torca.contracts.hostreport import HostReport
from torca.prefect_io import RunInfo, StateType, host_tag, parse_queue

__all__ = [
    "FRESH_S",
    "GRACE_POLLS",
    "Peer",
    "Waiting",
    "choose",
    "peer_loads",
    "peers",
]

FRESH_S = 90.0
"""A host report counts while it is at most this old: three report intervals of 30 s, as in
intake (:data:`torca.plan.FRESH_INTERVALS`)."""

GRACE_POLLS = 2.0
"""A run seen waiting for this many poll intervals is overdue: any worker with a free slot takes
it."""


@dataclass(frozen=True, slots=True)
class Peer:
    """Another host that may take runs now, from its host report."""

    name: str
    limit: int
    routes: frozenset[str]
    runners: frozenset[str]
    """Runners that are available and logged in there."""
    used: int = 0
    """Busy slots in the report (up to one report interval old)."""

    def serves(self, queue: str | None) -> bool:
        """Whether this host polls ``queue`` and could run its jobs."""
        if not queue:
            return False
        route, runner = parse_queue(queue)
        return route in self.routes and (runner is None or runner in self.runners)


@dataclass(frozen=True, slots=True)
class Waiting:
    """A Scheduled run returned by this worker's poll."""

    run_id: str
    queue: str | None
    overdue: bool = False
    only: frozenset[str] | None = None
    """The peers that may take it (QUEUES-MACHINES: its queue is bound to machines); ``None``
    is every peer. A peer that does not match is not waited for. This worker takes only runs it
    matches: the worker child drops the others before :func:`choose`."""


@dataclass(slots=True)
class _Load:
    peer: Peer
    runs: int = 0
    free: bool = field(init=False, default=True)

    def add(self) -> None:
        self.runs += 1
        self.free = self.runs < self.peer.limit


def peers(reports: Iterable[HostReport], me: str, now: datetime) -> list[Peer]:
    """The other hosts that may take runs now: a fresh report that is accepting, not draining and
    not busy (LOAD-GATE: a busy host takes no new run, so none is left to it). A report from the
    future by less than :data:`FRESH_S` (clock skew) counts."""
    fresh = timedelta(seconds=FRESH_S)
    found: list[Peer] = []
    for r in reports:
        if r.host == me or not r.accepting or r.draining or r.busy:
            continue
        if abs(now - r.ts) > fresh or r.slots.limit <= 0:
            continue
        runners = frozenset(
            name for name, status in r.runners.items() if status.available and status.authenticated
        )
        found.append(Peer(r.host, r.slots.limit, frozenset(r.routes), runners, used=r.slots.used))
    return found


def _host_of(run: RunInfo) -> str | None:
    """The host a Running run runs on: its only host tag. ``None`` while it is Pending (the tag
    comes when the job flow starts), untagged or tagged by more than one host (an earlier try)."""
    if run.state is None or run.state.type is not StateType.RUNNING:
        return None
    prefix = host_tag("")
    hosts = [t.removeprefix(prefix) for t in run.tags if t.startswith(prefix)]
    return hosts[0] if len(hosts) == 1 else None


def peer_loads(
    others: Sequence[Peer], active: Iterable[RunInfo], mine: Collection[str]
) -> dict[str, int]:
    """Runs each peer has now (Pending or Running).

    A Running run with one host tag counts for that host, if it is a peer. A run whose host is
    not known (Pending, or Running before the job flow tagged it) and that this worker did not
    take (``mine``) counts for the least busy peer that serves its queue: one of them has just
    taken it. A peer has at least the busy slots of its report.
    """
    loads = {p.name: _Load(p) for p in others}
    unknown: list[RunInfo] = []
    for run in active:
        host = _host_of(run)
        if host is None:
            if run.id not in mine:
                unknown.append(run)
        elif host in loads:
            loads[host].add()
    for x in loads.values():
        while x.runs < x.peer.used:
            x.add()
    for run in unknown:
        able = [x for x in loads.values() if x.peer.serves(run.work_queue_name)]
        if able:
            min(able, key=lambda x: x.runs).add()
    return {name: x.runs for name, x in loads.items()}


def choose(
    waiting: Sequence[Waiting],
    *,
    load: int,
    limit: int,
    others: Sequence[Peer],
    loads: Mapping[str, int],
    take: int | None = None,
) -> list[str]:
    """The ids of the runs in ``waiting`` this worker takes now, in order.

    ``load`` and ``limit`` are this worker's runs and slots, ``others`` the peers (:func:`peers`)
    and ``loads`` their runs (:func:`peer_loads`). ``take`` is the most new runs this worker may
    start now (the load gate; ``None`` is no limit): it binds overdue runs too. See the module
    docstring for the rule.
    """
    state = {p.name: _Load(p) for p in others}
    for name, runs in loads.items():
        if name in state:
            for _ in range(runs):
                state[name].add()
    taken: list[str] = []
    own = load
    for run in waiting:
        if own >= limit or (take is not None and len(taken) >= take):
            break
        able = [
            x
            for x in state.values()
            if x.free and x.peer.serves(run.queue) and (run.only is None or x.peer.name in run.only)
        ]
        least = min(able, key=lambda x: x.runs) if able else None
        if run.overdue or least is None or own <= least.runs:
            taken.append(run.run_id)
            own += 1
        else:
            least.add()
    return taken
