"""``ConsoleForwarder``: console lines into the run log, with a second redaction pass."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from torca.plugins import RunContext
from torca.redact import Redactor
from torca.runners import stream
from torca.runners.stream import (
    CONSOLE_HOLD,
    CONSOLE_IDLE_S,
    CONSOLE_INTERVAL_S,
    ConsoleForwarder,
    StreamEvidence,
)

SECRET = "tk-Zq9-4711-secretvalue-ABCDEF"  # noqa: S105 - fake, for these tests


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class Sink:
    def __init__(self) -> None:
        self.records: list[str] = []

    def __call__(self, text: str) -> None:
        self.records.append(text)

    @property
    def lines(self) -> list[str]:
        return [line for r in self.records for line in r.split("\n")]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def redactor() -> Redactor:
    r = Redactor()
    r.register(SECRET)
    return r


def make(
    tmp_path: Path,
    clock: Clock,
    redactor: Redactor,
    sink: Sink,
    *,
    interval_s: float = CONSOLE_INTERVAL_S,
    idle_s: float = CONSOLE_IDLE_S,
    hold: int = CONSOLE_HOLD,
) -> tuple[ConsoleForwarder, Path]:
    path = tmp_path / "console.log"
    forwarder = ConsoleForwarder(
        path,
        sink,
        redactor=redactor,
        clock=clock,
        interval_s=interval_s,
        idle_s=idle_s,
        hold=hold,
    )
    return forwarder, path


def append(path: Path, text: str) -> None:
    with path.open("a", encoding="utf-8") as f:
        f.write(text)


def test_lines_follow_with_the_tail_held_and_then_released(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=20)
    append(path, "[agent] first line of some length here\n[agent] second one is here too\n")
    fwd.poll()
    assert sink.lines == ["[agent] first line of some length here"]  # the newest 20 chars held
    clock.now += 1.5  # quiet for longer than the idle time
    fwd.poll()
    assert sink.lines == [
        "[agent] first line of some length here",
        "[agent] second one is here too",
    ]


def test_partial_line_waits_for_its_end(tmp_path: Path, clock: Clock, redactor: Redactor) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    append(path, "[out 1] half a li")
    fwd.poll()
    clock.now += 5
    fwd.poll()
    assert sink.records == []
    append(path, "ne\n")
    fwd.poll()
    assert sink.lines == ["[out 1] half a line"]


def test_secret_written_in_two_pieces_is_replaced(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=64)
    filler = "".join(f"[out 1] filler line {i:03d} of the build\n" for i in range(5))
    append(path, filler + "[out 2] key tk-Zq9-4711-\n")
    fwd.poll()
    clock.now += 0.1
    append(path, "secretvalue-ABCDEF done\n[out 3] more\n")
    fwd.poll()
    clock.now += 5
    fwd.poll(final=True)
    text = "\n".join(sink.lines)
    assert SECRET not in text
    assert "tk-Zq9" not in text
    assert "[out 2] key" in text
    assert "[out 3] more" in text


def test_secret_split_over_lines_is_replaced_even_when_released_early(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    append(path, "[out 1] key tk-Zq9-4711-secret\nvalue-ABCDEF end\n")
    fwd.poll()
    clock.now += 5
    fwd.poll(final=True)
    text = "\n".join(sink.lines)
    assert "ABCDEF" not in text
    assert "end" in text


def test_final_releases_everything_including_an_unfinished_line(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink)
    append(path, "[agent] a\n[agent] b with no line break")
    fwd.poll(final=True)
    assert sink.lines == ["[agent] a", "[agent] b with no line break"]


def test_what_an_earlier_attempt_left_is_not_sent(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    path = tmp_path / "console.log"
    path.write_text("[agent] from the first attempt\n", encoding="utf-8")
    fwd = ConsoleForwarder(path, sink, redactor=redactor, clock=clock)
    append(path, "[agent] second attempt\n")
    fwd.poll(final=True)
    assert sink.lines == ["[agent] second attempt"]


def test_symlink_and_foreign_files_are_never_followed(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    secret_file = tmp_path / "elsewhere"
    secret_file.write_text("[agent] not for the log\n", encoding="utf-8")
    fwd, path = make(tmp_path, clock, redactor, sink)
    os.symlink(secret_file, path)
    fwd.poll(final=True)
    assert sink.records == []


def test_send_is_batched_and_bounded(tmp_path: Path, clock: Clock, redactor: Redactor) -> None:
    """A burst is a few records, not a row per line; the budget bounds a long run."""
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    lines = [f"[out {i:06d}] " + "z" * 38 for i in range(40_000)]  # ~2 MiB
    append(path, "\n".join(lines) + "\n")
    for _ in range(20):
        fwd.poll()
        clock.now += 1.1
    fwd.poll(final=True)
    assert sink.lines == lines
    assert len(sink.records) < 60
    assert all(len(r.encode()) <= stream.CONSOLE_RECORD_MAX for r in sink.records)


def test_records_are_limited_by_the_budget(
    tmp_path: Path, clock: Clock, redactor: Redactor, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stream, "CONSOLE_RECORD_BUDGET", 3)
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    for i in range(30):
        append(path, f"[out {i}] small\n")
        fwd.poll()
        clock.now += 1.1
    assert len(sink.records) == 3  # small batches wait for 16 KiB or the end
    fwd.poll(final=True)
    assert len(sink.records) == 4
    assert len(sink.lines) == 30


def test_a_failing_sink_never_raises(tmp_path: Path, clock: Clock, redactor: Redactor) -> None:
    def boom(text: str) -> None:
        raise RuntimeError(text)

    path = tmp_path / "console.log"
    ctx = RunContext(
        process=None,  # type: ignore[arg-type]
        emit=lambda k, d: None,
        cancel_requested=lambda: False,
        log_dir=tmp_path,
        log_sink=boom,
    )
    fwd = ConsoleForwarder(path, ctx.log_lines, redactor=redactor, clock=clock)
    append(path, "[agent] x\n")
    fwd.poll(final=True)  # no exception
    ctx.log_lines("direct")  # no exception


def test_no_sink_is_a_no_op(tmp_path: Path) -> None:
    ctx = RunContext(
        process=None,  # type: ignore[arg-type]
        emit=lambda k, d: None,
        cancel_requested=lambda: False,
        log_dir=tmp_path,
    )
    ctx.log_lines("nothing happens")


def test_stream_runner_sends_the_console_while_the_child_runs(tmp_path: Path) -> None:
    """A line is in the run log long before the child ends (and the whole console after it)."""
    import sys
    import time
    from collections.abc import Sequence
    from typing import ClassVar

    from torca.contracts.parts import Limits
    from torca.host.process import ProcessHost
    from torca.model import Outcome
    from torca.plugins import RunnerRequest, RunnerResult
    from torca.runners.stream import StreamEnd, StreamRunner

    script = (
        "import sys, time\n"
        "f = open(sys.argv[1] + '/console.log', 'a', buffering=1)\n"
        "f.write('[agent] early line\\n'); time.sleep(4)\n"
        "f.write('[agent] late line\\n')\n"
    )

    class Console(StreamRunner[StreamEvidence]):
        provider: ClassVar[str] = "example"
        evidence_model = StreamEvidence
        CONSOLE_FILE: ClassVar[str | None] = "console.log"

        def argv(self, req: RunnerRequest) -> Sequence[str]:
            return [sys.executable, "-I", "-c", script, str(req.log_dir)]

        def env(self, req: RunnerRequest) -> dict[str, str]:
            return {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}

        def map_events(self, events: StreamEvidence | None, end: StreamEnd) -> RunnerResult:
            return RunnerResult(outcome=Outcome.SUCCESS, detail="ok")

    log_dir = tmp_path / "logs"
    (tmp_path / "repo").mkdir()
    seen: list[tuple[float, str]] = []
    t0 = time.monotonic()
    ctx = RunContext(
        process=ProcessHost(term_grace_s=2),
        emit=lambda k, d: None,
        cancel_requested=lambda: False,
        log_dir=log_dir,
        log_sink=lambda text: seen.append((time.monotonic() - t0, text)),
    )
    req = RunnerRequest(
        job_key="inst:tickets:7:r1",
        workspace=tmp_path / "repo",
        prompt="x",
        model="stub",
        limits=Limits(timeout_s=30, max_turns=10),
        options={},
        log_dir=log_dir,
    )
    assert Console().run(req, ctx).outcome is Outcome.SUCCESS
    assert [t for _, t in seen] == ["[agent] early line", "[agent] late line"]
    assert seen[0][0] < 3.5  # on its way within the idle time plus a poll, not at the end


def test_an_early_stop_is_said_in_the_log_and_kept(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    append(path, "[agent] one\n[agent] two\n")
    fwd.poll()
    path.write_text("[x]\n", encoding="utf-8")  # shrank under the forwarder
    fwd.poll()
    append(path, "[agent] never sent\n")
    fwd.poll(final=True)
    assert sink.lines == [
        "[agent] one",
        "[agent] two",
        "[console forwarding stopped] console file shrank",
    ]
    assert fwd.error == "console file shrank"


def test_lines_held_back_when_the_file_shrinks_go_out_before_the_reason(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    # CONSOLE-SHRINK-RACE: a line still held back (hold, not yet idle) when the cut is seen was
    # sent after the stop notice, so the reason was not the last line of the run log.
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink)
    append(path, "[agent] a first line of the session\n")
    fwd.poll()
    assert sink.lines == []  # held back: shorter than the hold, not idle yet
    path.write_text("[x]\n", encoding="utf-8")
    fwd.poll()
    fwd.poll(final=True)
    assert sink.lines == [
        "[agent] a first line of the session",
        "[console forwarding stopped] console file shrank",
    ]
    assert fwd.error == "console file shrank"


def test_a_file_cut_at_the_final_poll_is_reported_last(
    tmp_path: Path, clock: Clock, redactor: Redactor
) -> None:
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink)
    append(path, "[agent] one\n")
    fwd.poll()
    path.write_text("", encoding="utf-8")
    fwd.poll(final=True)
    assert sink.lines == ["[agent] one", "[console forwarding stopped] console file shrank"]


def test_a_failure_inside_the_forwarder_is_said_and_kept(
    tmp_path: Path, clock: Clock, redactor: Redactor, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_args: object) -> tuple[str, int]:
        raise ValueError("bad pattern")

    monkeypatch.setattr(redactor, "redact_prefix", broken)
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    append(path, "[agent] one\n")
    fwd.poll(final=True)
    assert sink.lines == ["[console forwarding stopped] ValueError: bad pattern"]
    assert fwd.error == "ValueError: bad pattern"


def test_a_full_run_log_is_not_an_error(
    tmp_path: Path, clock: Clock, redactor: Redactor, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stream, "CONSOLE_SEND_MAX", 10)
    sink = Sink()
    fwd, path = make(tmp_path, clock, redactor, sink, hold=0)
    append(path, "[agent] a line longer than the cap\n")
    fwd.poll(final=True)
    assert fwd.error is None
    assert sink.lines[-1] == "[console not sent any further: the run log is full]"
    assert not any("forwarding stopped" in line for line in sink.lines)


def test_stream_runner_records_why_forwarding_stopped_in_result_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import sys
    from collections.abc import Sequence
    from typing import ClassVar

    from torca.contracts.parts import Limits
    from torca.host.process import ProcessHost
    from torca.model import Outcome
    from torca.plugins import RunnerRequest, RunnerResult
    from torca.runners.stream import StreamEnd, StreamRunner

    script = (
        "import json, os, sys, time\n"
        "d = sys.argv[1]\n"
        "open(d + '/console.log', 'a').write('[agent] a first line of the session\\n')\n"
        "deadline = time.monotonic() + 20\n"
        "while not os.path.exists(d + '/read') and time.monotonic() < deadline:\n"
        "    time.sleep(0.01)\n"
        "open(d + '/console.log', 'w').write('[x]\\n')\n"
        "json.dump({'ok': True}, open(d + '/result.json', 'w'))\n"
    )

    class Evidence(StreamEvidence):
        ok: bool = False

    mapped: list[Evidence | None] = []

    class Console(StreamRunner[Evidence]):
        provider: ClassVar[str] = "example"
        evidence_model = Evidence
        CONSOLE_FILE: ClassVar[str | None] = "console.log"

        def argv(self, req: RunnerRequest) -> Sequence[str]:
            return [sys.executable, "-I", "-c", script, str(req.log_dir)]

        def env(self, req: RunnerRequest) -> dict[str, str]:
            return {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}

        def map_events(self, events: Evidence | None, end: StreamEnd) -> RunnerResult:
            mapped.append(events)
            return RunnerResult(outcome=Outcome.SUCCESS, detail="ok")

    log_dir = tmp_path / "logs"
    (tmp_path / "repo").mkdir()

    # No sleep lengths: the child cuts its file only once the forwarder has read the first line
    # (which is then usually still held back), so the cut is always seen, whatever the CPU load.
    real_read = ConsoleForwarder._read

    def read(self: ConsoleForwarder) -> str | None:
        reason = real_read(self)
        if self._offset > 0:
            (log_dir / "read").touch()
        return reason

    monkeypatch.setattr(ConsoleForwarder, "_read", read)
    seen: list[str] = []
    ctx = RunContext(
        process=ProcessHost(term_grace_s=2),
        emit=lambda k, d: None,
        cancel_requested=lambda: False,
        log_dir=log_dir,
        log_sink=seen.append,
    )
    req = RunnerRequest(
        job_key="inst:tickets:7:r1",
        workspace=tmp_path / "repo",
        prompt="x",
        model="stub",
        limits=Limits(timeout_s=30, max_turns=10),
        options={},
        log_dir=log_dir,
    )
    assert Console().run(req, ctx).outcome is Outcome.SUCCESS
    assert seen == [
        "[agent] a first line of the session",
        "[console forwarding stopped] console file shrank",
    ]
    evidence = json.loads((log_dir / "result.json").read_text(encoding="utf-8"))
    assert evidence == {"ok": True, "console_forward_error": "console file shrank"}
    assert mapped == [Evidence.model_validate(evidence)]
