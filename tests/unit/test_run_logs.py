"""Reading a run's log from an offset and its tail (R3-LOGPAGE), in ``prefect_io`` and the fake."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import pytest

from torca import prefect_io
from torca.prefect_io import LogLine
from torca.testing.fake_prefect_io import FakePrefectIO

T0 = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)


class Logs(Protocol):
    def read_run_logs(
        self, run_id: str, offset: int = 0, limit: int | None = None
    ) -> list[LogLine]: ...

    def read_run_log_tail(self, run_id: str, lines: int) -> list[LogLine]: ...


@dataclass
class _Record:
    timestamp: datetime
    level: int
    message: str


class _Client:
    """The part of Prefect's ``SyncPrefectClient`` that ``read_logs`` uses, over a list."""

    def __init__(self, lines: list[LogLine]) -> None:
        self.lines = lines
        self.calls = 0

    def read_logs(self, *, log_filter: Any, limit: int, offset: int, sort: Any) -> list[_Record]:
        self.calls += 1
        ordered = sorted(self.lines, key=lambda line: line.timestamp)
        if str(getattr(sort, "value", sort)).endswith("DESC"):
            ordered.reverse()
        return [_Record(x.timestamp, x.level, x.message) for x in ordered[offset : offset + limit]]


@pytest.fixture(params=["prefect_io", "fake"])
def setup(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Logs, Callable[[LogLine], None], str]]:
    """``(reader, add a line, run id)`` for the real module over a fake client, and the fake."""
    if request.param == "fake":
        fake = FakePrefectIO()
        run = fake.trigger(fake.JOB_DEPLOYMENT)
        yield fake, fake.logs.setdefault(run.id, []).append, run.id
        return
    lines: list[LogLine] = []
    client = _Client(lines)

    @contextlib.contextmanager
    def connect(_target: object, *, timeout_s: float) -> Iterator[_Client]:
        yield client

    monkeypatch.setattr(prefect_io, "_client", connect)
    monkeypatch.setattr(prefect_io, "_LOG_PAGE", 7)  # several pages with few lines
    prefect_io.configure("http://127.0.0.1:4200/api", tmp_path / "prefect")
    try:
        yield prefect_io, lines.append, str(uuid.uuid4())
    finally:
        prefect_io.reset()


def _fill(add: Callable[[LogLine], None], count: int) -> None:
    for i in range(count):
        add(LogLine(T0 + timedelta(seconds=i), 20, f"line {i}"))


def _messages(lines: list[LogLine]) -> list[str]:
    return [line.message for line in lines]


def test_logs_from_offset(setup: tuple[Logs, Callable[[LogLine], None], str]) -> None:
    io, add, run_id = setup
    _fill(add, 30)

    assert _messages(io.read_run_logs(run_id)) == [f"line {i}" for i in range(30)]
    assert _messages(io.read_run_logs(run_id, 25)) == [f"line {i}" for i in range(25, 30)]
    assert _messages(io.read_run_logs(run_id, 3, 10)) == [f"line {i}" for i in range(3, 13)]
    assert _messages(io.read_run_logs(run_id, 28, 10)) == ["line 28", "line 29"]
    assert io.read_run_logs(run_id, 30) == []
    assert io.read_run_logs(run_id, 0, 0) == []
    with pytest.raises(ValueError, match="negative"):
        io.read_run_logs(run_id, -1)


def test_log_tail(setup: tuple[Logs, Callable[[LogLine], None], str]) -> None:
    io, add, run_id = setup
    assert io.read_run_log_tail(run_id, 200) == []
    _fill(add, 30)

    assert _messages(io.read_run_log_tail(run_id, 3)) == ["line 27", "line 28", "line 29"]
    assert _messages(io.read_run_log_tail(run_id, 200)) == [f"line {i}" for i in range(30)]
    assert _messages(io.read_run_log_tail(run_id, 15)) == [f"line {i}" for i in range(15, 30)]
    assert io.read_run_log_tail(run_id, 0) == []


def test_late_line_not_lost(setup: tuple[Logs, Callable[[LogLine], None], str]) -> None:
    """A line that arrives late with an older time lands before lines already read."""
    io, add, run_id = setup
    _fill(add, 20)
    first = io.read_run_logs(run_id)
    add(LogLine(T0 + timedelta(seconds=17.5), 20, "late"))
    add(LogLine(T0 + timedelta(seconds=20), 20, "line 20"))

    # Reading on from the offset alone skips the late line: it is now at 18, before the offset.
    assert "late" not in _messages(io.read_run_logs(run_id, len(first)))

    # Re-reading the documented overlap and dropping what was already read finds it.
    start = max(0, len(first) - prefect_io.LOG_OVERLAP)
    seen = {(x.timestamp, x.message) for x in first}
    again = io.read_run_logs(run_id, start)
    new = [x for x in again if (x.timestamp, x.message) not in seen]
    assert _messages(new) == ["late", "line 20"]
    assert len(first) + len(new) == len(io.read_run_logs(run_id))
