"""VERIFY-TURNS: verify commands take turns while the host is busy."""

from __future__ import annotations

import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import pytest

from torca.config.schema import GuardsConfig
from torca.core.job import run_verify
from torca.host.load import LoadSampler
from torca.host.verify_turns import HostBusy, Turn, VerifyTurns

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="flock"),
    pytest.mark.timeout(60),
]

BUSY = "CPU 95 %"


class Load:
    """A switchable busy verdict, shared by all the turns of a test."""

    def __init__(self, reason: str = BUSY) -> None:
        self.reason = reason
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        return self.reason


def turns(state: Path, load: Callable[[], str], **kw: object) -> VerifyTurns:
    kw.setdefault("poll_s", 0.01)
    return VerifyTurns(state, busy=load, **kw)  # type: ignore[arg-type]


class Waiter(threading.Thread):
    """Waits for a turn in the background and keeps it until told to release it."""

    def __init__(self, vt: VerifyTurns) -> None:
        super().__init__(daemon=True)
        self.vt = vt
        self.turn: Turn | None = None
        self.started_at = 0.0
        self.error: BaseException | None = None
        self.got = threading.Event()

    def run(self) -> None:
        try:
            self.turn = self.vt.wait()
        except BaseException as exc:
            self.error = exc
        self.got.set()


def until(cond: Callable[[], bool], timeout: float = 10.0) -> None:
    end = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < end, "timed out"
        time.sleep(0.01)


def queued(state: Path) -> int:
    return len(
        [p for p in (state / "verify-turns" / "queue").iterdir() if not p.name.startswith(".")]
    )


def start_waiter(state: Path, load: Load, n_queued: int, **kw: object) -> Waiter:
    w = Waiter(turns(state, load, **kw))
    w.start()
    until(lambda: queued(state) == n_queued)
    return w


def test_free_turn_goes_at_once_without_measuring(tmp_path: Path) -> None:
    load = Load()
    with turns(tmp_path, load).wait() as turn:
        assert turn.held
        assert turn.waited_s == 0
        assert not turn.reason
    assert load.calls == 0


def test_not_busy_goes_without_the_turn(tmp_path: Path) -> None:
    load = Load("")
    holder = turns(tmp_path, load).wait()
    assert holder.held
    other = turns(tmp_path, load).wait()
    assert not other.held
    assert not other.reason
    holder.release()


def test_busy_one_runs_others_wait_in_order_then_all_go(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    assert holder.held
    a = start_waiter(tmp_path, load, 1)
    b = start_waiter(tmp_path, load, 2)
    c = start_waiter(tmp_path, load, 3)
    time.sleep(0.2)
    assert not any(w.got.is_set() for w in (a, b, c))

    holder.release()  # the longest waiting goes on, the others keep waiting
    assert a.got.wait(5)
    assert a.turn is not None
    assert a.turn.held
    assert a.turn.reason == BUSY
    assert a.turn.waited_s > 0
    time.sleep(0.2)
    assert not b.got.is_set()
    assert not c.got.is_set()

    a.turn.release()
    assert b.got.wait(5)
    assert b.turn is not None
    assert b.turn.held
    time.sleep(0.2)
    assert not c.got.is_set()

    # The host is free again: everyone left goes on, turn or not.
    load.reason = ""
    assert c.got.wait(5)
    assert c.turn is not None
    assert not c.turn.held
    assert not c.turn.gave_up
    b.turn.release()
    assert queued(tmp_path) == 0


def test_all_waiters_go_once_not_busy(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    waiters = [start_waiter(tmp_path, load, n) for n in (1, 2, 3)]
    load.reason = ""
    for w in waiters:
        assert w.got.wait(5)
        assert w.error is None
    holder.release()


_HOLDER = """
import sys, time
from pathlib import Path
from torca.host.verify_turns import VerifyTurns
turn = VerifyTurns(Path(sys.argv[1]), busy=lambda: "x").wait()
assert turn.held
print("held", flush=True)
time.sleep(600)
"""


def test_killed_holder_lets_the_next_go(tmp_path: Path) -> None:
    proc = subprocess.Popen(  # noqa: S603 - this interpreter, test input only
        [sys.executable, "-c", _HOLDER, str(tmp_path)], stdout=subprocess.PIPE, text=True
    )
    try:
        assert proc.stdout is not None
        assert proc.stdout.readline().strip() == "held"
        load = Load()
        w = start_waiter(tmp_path, load, 1)
        time.sleep(0.2)
        assert not w.got.is_set()
        proc.kill()
        proc.wait(10)
        assert w.got.wait(5)
        assert w.turn is not None
        assert w.turn.held
        w.turn.release()
    finally:
        proc.kill()
        proc.wait(10)


_QUEUED = """
import sys, time
from pathlib import Path
from torca.host.verify_turns import VerifyTurns
vt = VerifyTurns(Path(sys.argv[1]), busy=lambda: "x", poll_s=0.01)
print("waiting", flush=True)
vt.wait()
"""


def test_killed_waiter_does_not_block_the_queue(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    proc = subprocess.Popen(  # noqa: S603 - this interpreter, test input only
        [sys.executable, "-c", _QUEUED, str(tmp_path)], stdout=subprocess.PIPE, text=True
    )
    try:
        until(lambda: queued(tmp_path) == 1)
        w = start_waiter(tmp_path, load, 2)  # behind the other process
        proc.kill()
        proc.wait(10)
        holder.release()
        assert w.got.wait(5)
        assert w.turn is not None
        assert w.turn.held
        w.turn.release()
        assert queued(tmp_path) == 0
    finally:
        proc.kill()
        proc.wait(10)


def test_cancel_while_waiting(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    cancel = threading.Event()

    def check() -> None:
        if cancel.is_set():
            raise RuntimeError("cancelled")

    w = start_waiter(tmp_path, load, 1, check_cancel=check)
    cancel.set()
    assert w.got.wait(5)
    assert isinstance(w.error, RuntimeError)
    assert queued(tmp_path) == 0
    holder.release()


def test_upper_bound_runs_anyway_and_counts_per_job(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    said: list[str] = []
    vt = turns(tmp_path, load, max_wait_s=0.2, say=said.append)
    turn = vt.wait()
    assert turn.gave_up
    assert not turn.held
    assert turn.waited_s >= 0.2
    assert "the command starts anyway" in said[-1]
    assert said[0].startswith("waiting for a verify turn: the host is busy (CPU 95 %)")
    # The bound is used up: the next command of the same job does not wait again.
    again = vt.wait()
    assert again.gave_up
    assert again.waited_s == 0
    holder.release()


def test_unusable_turn_files_never_stop_a_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    blocked = tmp_path / "state"
    blocked.write_text("a file where the state folder should be")
    assert not turns(blocked, Load()).wait().held

    def full(path: Path) -> int | None:
        raise OSError(28, "No space left on device")

    vt = turns(tmp_path / "ok", Load())
    monkeypatch.setattr("torca.host.verify_turns._try_lock", full)
    assert not vt.wait().held


def test_zero_wait_is_off(tmp_path: Path) -> None:
    load = Load()
    turn = turns(tmp_path, load, max_wait_s=0).wait()
    assert (turn.held, turn.reason, load.calls) == (False, "", 0)


def test_alive_and_log_while_waiting(tmp_path: Path) -> None:
    load = Load()
    holder = turns(tmp_path, load).wait()
    now = [0.0]
    alive: list[float] = []
    said: list[str] = []

    def fake_sleep(s: float) -> None:
        now[0] += 10.0
        if now[0] >= 200:
            holder.release()

    vt = turns(
        tmp_path,
        load,
        clock=lambda: now[0],
        sleep=fake_sleep,
        alive=lambda: alive.append(now[0]),
        say=said.append,
    )
    turn = vt.wait()
    assert turn.held
    assert turn.waited_s >= 200
    assert len(alive) >= 5
    assert any(s.startswith("still waiting for a verify turn") for s in said)
    assert said[-1].startswith("got the verify turn after")
    turn.release()


def test_host_busy_uses_the_limits() -> None:
    meminfo = {"text": "MemTotal: 1000 kB\nMemAvailable: 100 kB\n"}
    sampler = LoadSampler(stat=lambda: "cpu 0 0 0 0\n", meminfo=lambda: meminfo["text"])
    busy = HostBusy(70, 60, sampler=sampler)
    assert busy() == "memory 90 %"
    meminfo["text"] = "MemTotal: 1000 kB\nMemAvailable: 350 kB\n"  # 65 %: still busy
    assert busy()
    meminfo["text"] = "MemTotal: 1000 kB\nMemAvailable: 500 kB\n"
    assert busy() == ""
    assert HostBusy(None, 60, sampler=sampler)() == ""


def test_guard_setting() -> None:
    assert GuardsConfig().verify_wait_max_s == 1200
    assert GuardsConfig.model_validate({"verify_wait_max_s": "5m"}).verify_wait_max_s == 300


# ------------------------------------------------------------------------------- run_verify


def _ws(tmp_path: Path) -> SimpleNamespace:
    for name in ("repo", "logs"):
        (tmp_path / "job" / name).mkdir(parents=True, exist_ok=True)
    root = tmp_path / "job"
    return SimpleNamespace(root=root, repo=root / "repo", logs=root / "logs")


def _spec(commands: list[str], timeout_s: int) -> SimpleNamespace:
    return SimpleNamespace(verify=SimpleNamespace(commands=commands, timeout_s=timeout_s))


def test_wait_longer_than_timeout_does_not_fail_verify(tmp_path: Path) -> None:
    load = Load()
    state = tmp_path / "state"
    holder = turns(state, load).wait()
    threading.Timer(1.5, holder.release).start()
    said: list[str] = []
    vt = turns(state, load, say=said.append)
    ws = _ws(tmp_path)
    result = run_verify(
        _spec(["true", "true"], 1),  # type: ignore[arg-type]
        ws,  # type: ignore[arg-type]
        environ={"PATH": "/usr/bin:/bin"},
        turns=vt,
    )
    assert result.passed, result.tail
    assert "for a verify turn (host busy: CPU 95 %); then went on" in result.tail
    assert said
    assert "waiting for a verify turn" in said[0]
    assert queued(state) == 0


def test_verify_command_still_times_out_after_its_wait(tmp_path: Path) -> None:
    load = Load()
    state = tmp_path / "state"
    holder = turns(state, load).wait()
    threading.Timer(0.5, holder.release).start()
    result = run_verify(
        _spec(["sleep 30"], 1),  # type: ignore[arg-type]
        _ws(tmp_path),  # type: ignore[arg-type]
        environ={"PATH": "/usr/bin:/bin"},
        turns=turns(state, load),
    )
    assert not result.passed
    assert "verify timed out after 1 s" in result.tail
