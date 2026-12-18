"""Verify commands take turns while the host is busy (VERIFY-TURNS).

No Prefect import. Type checks, linters and builds of several jobs often start together and
overload the machine, so a verify that would take minutes hits its time limit. Before each verify
command a job asks :meth:`VerifyTurns.wait` whether it may start:

- **The turn.** ``<state_dir>/verify-turns/turn.lock`` is an ``flock`` held by the verify command
  that has the turn, for as long as that command runs. When the turn is free and nobody waits, the
  command takes it and starts at once, without measuring anything. A process that dies drops its
  lock, so a killed holder never blocks the others.
- **Busy.** When the turn is taken (or others wait), the host's load is measured
  (:mod:`torca.host.load`, ``[guards] busy_above_pct`` / ``resume_below_pct``). A host that is not
  busy lets the command start without the turn; a busy one makes it wait.
- **Queue.** A waiting command puts an entry in ``<state_dir>/verify-turns/queue/``, named after
  the wall time it started waiting and ``flock``-ed by its process; an entry whose lock is free
  belongs to a dead process and is removed. Only the oldest live entry may take the turn, so the
  longest waiting goes first. Once the host is no longer busy every waiter starts.
- **Upper bound.** The time a job waits is capped (``max_wait_s``, all its verify commands
  together); after it the command starts anyway, without the turn.

At least one verify on the host can thus always go on, and a command that has started is never
paused. While waiting, ``check_cancel`` is called every poll (it raises to stop), ``alive`` about
every :data:`ALIVE_EVERY_S` and ``say`` (the job's log) when the wait starts, about every minute
and when it ends.
"""

from __future__ import annotations

import contextlib
import fcntl
import logging
import os
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from torca.host.load import BusyState, LoadSampler

__all__ = [
    "ALIVE_EVERY_S",
    "DEFAULT_MAX_WAIT_S",
    "POLL_S",
    "HostBusy",
    "Turn",
    "VerifyTurns",
]

log = logging.getLogger(__name__)

DEFAULT_MAX_WAIT_S = 1200.0
"""The longest a job's verify commands wait for a turn in total (``[guards] verify_wait_max_s``)."""
POLL_S = 2.0
"""How often a waiting command checks the turn, the load and a cancel."""
ALIVE_EVERY_S = 30.0
"""How often a waiting command says it is alive."""
SAY_EVERY_S = 60.0
"""How often a waiting command writes to the job's log."""
PRIME_S = 1.0
"""The first CPU measurement of a job process spans this long."""

_DIR = "verify-turns"


class HostBusy:
    """Whether the host is busy now, measured from this process (CPU and memory of the machine).

    Call it to get the reason (such as ``CPU 85 %``) or ``""`` when not busy. The first call waits
    :data:`PRIME_S` so CPU use has a span to be measured over; later calls average over the readings
    kept (about 30 s).
    """

    def __init__(
        self,
        busy_above: float | None,
        resume_below: float,
        *,
        sampler: LoadSampler | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._state = BusyState(busy_above, resume_below)
        self._sampler = sampler
        self._sleep = sleep

    def __call__(self) -> str:
        if self._state.busy_above is None:
            return ""
        if self._sampler is None:
            self._sampler = LoadSampler()
            self._sampler.sample()
            self._sleep(PRIME_S)
        reading = self._sampler.sample()
        self._state.update(reading.cpu_pct, reading.mem_pct)
        return self._state.reason if self._state.busy else ""


@dataclass
class Turn:
    """What :meth:`VerifyTurns.wait` decided for one command. Release it when the command ended."""

    waited_s: float = 0.0
    reason: str = ""
    """Why the command waited (the busy reason), empty if it did not."""
    gave_up: bool = False
    """The upper bound was reached and the command starts anyway."""
    _fd: int | None = None

    @property
    def held(self) -> bool:
        """This command has the turn."""
        return self._fd is not None

    def release(self) -> None:
        """Give the turn back. Calling it twice is harmless."""
        fd, self._fd = self._fd, None
        if fd is None:
            return
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)

    def __enter__(self) -> Turn:
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


def _try_lock(path: Path) -> int | None:
    """An open ``fd`` of ``path`` with an exclusive ``flock``, or None if another holds it."""
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise
    return fd


class VerifyTurns:
    """The verify turns of one host, shared by the job processes through ``state_dir``.

    ``busy`` gives the busy reason or ``""`` (default :class:`HostBusy` off the given limits).
    ``max_wait_s`` caps the waiting of this object (one job) over all its commands.
    """

    def __init__(
        self,
        state_dir: Path,
        *,
        busy: Callable[[], str],
        max_wait_s: float = DEFAULT_MAX_WAIT_S,
        poll_s: float = POLL_S,
        check_cancel: Callable[[], None] = lambda: None,
        alive: Callable[[], None] = lambda: None,
        say: Callable[[str], None] = lambda text: None,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.folder = Path(state_dir) / _DIR
        self.queue = self.folder / "queue"
        with contextlib.suppress(OSError):  # wait() then starts every command without a turn
            self.queue.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.turn_path = self.folder / "turn.lock"
        self._busy = busy
        self.max_wait_s = max_wait_s
        self.waited_s = 0.0
        """Time waited so far by this job, all commands together."""
        self._poll_s = poll_s
        self._check_cancel = check_cancel
        self._alive = alive
        self._say = say
        self._clock = clock
        self._wall = wall
        self._sleep = sleep

    # ------------------------------------------------------------------------------------ queue

    def _live_entries(self) -> list[str]:
        """The names of the live queue entries, oldest first; dead ones are removed."""
        try:
            names = sorted(n for n in os.listdir(self.queue) if not n.startswith("."))
        except FileNotFoundError:
            return []
        live: list[str] = []
        for name in names:
            path = self.queue / name
            try:
                fd = os.open(path, os.O_RDWR)
            except FileNotFoundError:
                continue
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    live.append(name)
                    continue
                # Nobody holds it: its process died while waiting.
                with contextlib.suppress(FileNotFoundError):
                    path.unlink()
            finally:
                os.close(fd)
        return live

    @contextlib.contextmanager
    def _queued(self) -> Iterator[str]:
        """An entry in the queue, held by this process until the block ends."""
        name = f"{int(self._wall() * 1e9):020d}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        tmp = self.queue / f".{name}"
        fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            # Locked before it is visible, so nobody takes it for a dead entry.
            os.replace(tmp, self.queue / name)
            yield name
        finally:
            with contextlib.suppress(FileNotFoundError):
                (self.queue / name).unlink()
            with contextlib.suppress(FileNotFoundError):
                tmp.unlink()
            os.close(fd)

    # ------------------------------------------------------------------------------------- wait

    def wait(self) -> Turn:
        """Wait until this command may start and return its :class:`Turn` (release it after).

        Raises whatever ``check_cancel`` raises. When the turn files cannot be used (a full disk,
        no permission), the command starts without a turn: waiting must never fail good work.
        """
        if self.max_wait_s <= 0:
            return Turn()
        try:
            return self._wait()
        except OSError as exc:
            log.warning("cannot use the verify turns, starting without one: %s", exc)
            return Turn()

    def _wait(self) -> Turn:
        if not self._live_entries():
            fd = _try_lock(self.turn_path)
            if fd is not None:
                return Turn(_fd=fd)
        reason = self._busy()
        if not reason:
            return Turn()
        if self.waited_s >= self.max_wait_s:
            return Turn(reason=reason, gave_up=True)
        return self._wait_busy(reason)

    def _wait_busy(self, reason: str) -> Turn:
        start = self._clock()
        last_alive = last_say = start
        before = self.waited_s
        ahead = len(self._live_entries())
        self._say(
            f"waiting for a verify turn: the host is busy ({reason}); another verify runs"
            + (f", {ahead} waiting before this one" if ahead else "")
        )
        turn: Turn | None = None
        with self._queued() as mine:
            while True:
                self._check_cancel()
                now = self._clock()
                self.waited_s = before + (now - start)
                if self.waited_s >= self.max_wait_s:
                    turn = Turn(reason=reason, gave_up=True)
                    break
                entries = self._live_entries()
                if entries and entries[0] == mine:
                    fd = _try_lock(self.turn_path)
                    if fd is not None:
                        turn = Turn(reason=reason, _fd=fd)
                        break
                if now - last_alive >= ALIVE_EVERY_S:
                    last_alive = now
                    self._alive()
                current = self._busy()
                if not current:
                    turn = Turn(reason=reason)
                    break
                reason = current
                if now - last_say >= SAY_EVERY_S:
                    last_say = now
                    place = entries.index(mine) if mine in entries else 0
                    self._say(
                        f"still waiting for a verify turn after {self.waited_s:.0f} s "
                        f"({reason}; {place} before this one)"
                    )
                self._sleep(self._poll_s)
        turn.waited_s = self.waited_s - before
        if turn.gave_up:
            self._say(
                f"waited {turn.waited_s:.0f} s for a verify turn; the limit of "
                f"{self.max_wait_s:.0f} s is reached, the command starts anyway"
            )
        elif turn.held:
            self._say(f"got the verify turn after {turn.waited_s:.0f} s")
        else:
            self._say(f"the host is no longer busy; starting after {turn.waited_s:.0f} s")
        return turn
