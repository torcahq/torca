"""``log:<run key>`` topics and the tails of failed runs, against the fakes (R3-LOGS)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from torca.cloud import loop
from torca.cloud.client import CloudClient
from torca.cloud.state import STATE_FILE, load_state
from torca.cloud.topics.log import TAIL_LINES, LogSource
from torca.contracts.cloud.messages import Limits
from torca.control import pauses
from torca.core.report import FINISHED_EVENT
from torca.prefect_io import KEY_TAG_PREFIX, LogLine, StateInfo, StateType
from torca.redact import get_redactor
from torca.store import Store
from torca.testing.fake_cloud import BASE_URL, FakeCloud, FakeToken
from torca.testing.fake_prefect_io import FakePrefectIO

TOKEN = "torca_c_" + "FAKE" * 10 + "logs"  # fake, made for these tests only
T0 = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
OWN = "torca:inst01:tickets:7:r1"
FOREIGN = "torca:other1:tickets:7:r1"

CONFIG = """\
[bridge]
installation = "inst01"
"""


class Waits:
    """The connector's ``wait``: runs ``between`` after each round and stops after ``rounds``."""

    def __init__(self, rounds: int, between: Callable[[int], None] | None = None) -> None:
        self.rounds = rounds
        self.between = between
        self.count = 0

    def __call__(self, seconds: float) -> bool:
        self.count += 1
        if self.between is not None:
            self.between(self.count)
        return self.count >= self.rounds


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "config"
    folder.mkdir()
    (folder / "torca.toml").write_text(CONFIG, encoding="utf-8")
    monkeypatch.delenv("TORCA_BRIDGE", raising=False)
    monkeypatch.setenv("TORCA_CONFIG", str(folder / "torca.toml"))
    monkeypatch.setenv("TORCA_DATA_DIR", str(tmp_path / "data"))
    return tmp_path


@pytest.fixture
def prefect(home: Path, monkeypatch: pytest.MonkeyPatch) -> FakePrefectIO:
    fake = FakePrefectIO(installation="inst01", clock=lambda: T0)
    monkeypatch.setattr(pauses, "connect", lambda _config: fake)
    return fake


@pytest.fixture
def store(home: Path) -> Store:
    return Store.in_data_dir(str(home / "data"))


def make_cloud(chunk: int | None = None) -> tuple[FakeCloud, FakeToken]:
    fake = FakeCloud(limits=Limits(max_log_chunk_bytes=chunk) if chunk else None)
    return fake, fake.add_token(TOKEN)


def connector(
    fake: FakeCloud, home: Path, store: Store, wait: Waits, *, share: frozenset[str]
) -> loop.Connector:
    settings = loop.Settings(
        url=BASE_URL,
        installation="inst01",
        token_mark="m1",  # noqa: S106 - a mark, not a password
        share=share,
        config_path=str(home / "config" / "torca.toml"),
    )
    return loop.Connector(
        settings,
        client=CloudClient(BASE_URL, TOKEN, transport=fake.transport()),
        store=store,
        state_path=home / "state" / STATE_FILE,
        collectors={},
        wait=wait,
    )


def add_run(prefect: FakePrefectIO, job_key: str) -> str:
    run = prefect.trigger(prefect.JOB_DEPLOYMENT)
    prefect.runs[run.id].tags = ["torca", KEY_TAG_PREFIX + job_key]
    prefect.runs[run.id].history.append(StateInfo(StateType.RUNNING, "Running", None, T0))
    return run.id


def add_lines(prefect: FakePrefectIO, run_id: str, texts: list[str]) -> None:
    lines = prefect.logs.setdefault(run_id, [])
    for text in texts:
        lines.append(LogLine(T0 + timedelta(seconds=len(lines)), 20, text))


def finish(prefect: FakePrefectIO, run_id: str, kind: StateType = StateType.COMPLETED) -> None:
    prefect.runs[run_id].history.append(StateInfo(kind, kind.value.title(), None, T0))


def texts(start: int, end: int) -> list[str]:
    return [f"step {i:03d}: " + "x" * 40 for i in range(start, end)]


def logs_calls(fake: FakeCloud) -> list[dict[str, Any]]:
    return [c.body for c in fake.calls if c.call == "logs" and c.body is not None]


def stored(fake: FakeCloud, job_key: str) -> list[str]:
    return fake.bridge(TOKEN).log_lines(job_key)


# Acceptance tests --------------------------------------------------------------------------------


def test_foreign_run_refused(
    home: Path, prefect: FakePrefectIO, store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, FOREIGN)
    add_lines(prefect, run_id, ["the other Bridge's line"])
    finish(prefect, run_id)
    fake.watch(TOKEN, f"log:{FOREIGN}")
    fake.watch(TOKEN, "log:torca:inst01:tickets:404:r1")  # own shape, but no such run

    reads: list[str] = []
    original = prefect.read_run_logs

    def counted(run: str, offset: int = 0, limit: int | None = None) -> list[LogLine]:
        reads.append(run)
        return original(run, offset, limit)

    prefect.read_run_logs = counted  # type: ignore[method-assign, assignment]
    caplog.set_level(logging.INFO, logger="torca.cloud")
    connector(fake, home, store, Waits(3), share=frozenset({"logs"})).run()

    assert logs_calls(fake) == []
    assert reads == []  # not even read
    refused = [r for r in caplog.records if "refused topic" in r.getMessage()]
    assert len(refused) == 2  # once per topic, not on every sync


def test_resume_from_offset(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    fake, _ = make_cloud(chunk=2000)
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, texts(0, 40))
    fake.watch(TOKEN, f"log:{OWN}")

    def more(round_: int) -> None:
        if round_ == 1:
            add_lines(prefect, run_id, texts(40, 60))

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()
    first = logs_calls(fake)
    assert first[0]["offset"] == 0
    assert first[0]["lines"] == []
    assert sum(1 for b in first if b["lines"] == []) == 1  # the second pass goes on from memory
    have = len(stored(fake, OWN))
    assert have == 60  # a running run's lines are all sent
    assert stored(fake, OWN) == texts(0, have)

    # A new connector (a restart) knows nothing; the service says where to go on.
    add_lines(prefect, run_id, texts(60, 70))
    finish(prefect, run_id)
    fake.calls.clear()
    connector(fake, home, store, Waits(1), share=frozenset({"logs"})).run()
    again = logs_calls(fake)
    assert again[0]["lines"] == []
    assert again[0]["offset"] == 0
    assert again[1]["offset"] == have  # nothing the service had is sent again
    assert all(b["offset"] >= have for b in again[1:])
    assert again[-1]["end"] is True
    assert stored(fake, OWN) == texts(0, 70)
    assert (fake.bridge(TOKEN).epoch, OWN) in fake.bridge(TOKEN).log_ends
    assert all(sum(len(x.encode()) for x in b["lines"]) <= 2000 for b in again)


def test_secret_across_chunks_redacted(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    secret = "s3cr3t-Value-0123456789-abcdef"  # noqa: S105 - fake, for this test
    get_redactor().register(secret)
    shape = "ghp_" + "A1b2C3d4" * 5
    fake, _ = make_cloud(chunk=300)
    run_id = add_run(prefect, OWN)
    # The secret is split across two log lines, and the second arrives in a later sync.
    add_lines(prefect, run_id, [*texts(0, 20), f"token is {secret[:12]}"])
    fake.watch(TOKEN, f"log:{OWN}")

    def more(round_: int) -> None:
        if round_ == 1:
            add_lines(prefect, run_id, [f"{secret[12:]} and {shape}", *texts(20, 30)])
            finish(prefect, run_id, StateType.FAILED)

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()

    calls = logs_calls(fake)
    assert len([b for b in calls if b["lines"]]) > 2  # several chunks
    sent = "\n".join(line for b in calls for line in b["lines"])
    assert secret[:12] not in sent
    assert secret[12:] not in sent
    assert shape not in sent
    assert "token is [REDACTED]\n and [REDACTED]" in sent  # the value keeps its line break
    assert stored(fake, OWN)[-1] == texts(29, 30)[0]


def test_failed_run_tail_sent_once(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    fake, _ = make_cloud()
    failed = add_run(prefect, OWN)
    add_lines(prefect, failed, texts(0, 250))
    finish(prefect, failed, StateType.FAILED)
    good_key = "torca:inst01:tickets:8:r1"
    good = add_run(prefect, good_key)
    add_lines(prefect, good, texts(0, 5))
    finish(prefect, good)
    old_key = "torca:inst01:tickets:6:r1"
    store.append_event(FINISHED_EVENT, job_key=old_key, ticket_id=6, data={"outcome": "timeout"})

    def finished(round_: int) -> None:
        if round_ == 1:  # after the connector started: the failure before it is not sent
            store.append_event(
                FINISHED_EVENT, job_key=OWN, ticket_id=7, data={"outcome": "task_failed"}
            )
            store.append_event(
                FINISHED_EVENT, job_key=good_key, ticket_id=8, data={"outcome": "success"}
            )

    connector(fake, home, store, Waits(3, finished), share=frozenset({"logs"})).run()
    tails = [b for b in logs_calls(fake) if b["tail"]]
    assert len(tails) == 1
    assert tails[0]["run_id"] == OWN
    assert tails[0]["lines"] == texts(250 - TAIL_LINES, 250)
    saved = load_state(home / "state" / STATE_FILE)
    assert saved is not None
    assert saved.tailed == [OWN]

    # A restart reads the state file and does not send it again.
    fake.calls.clear()
    connector(fake, home, store, Waits(2), share=frozenset({"logs"})).run()
    assert [b for b in logs_calls(fake) if b["tail"]] == []


def test_logs_not_sent_when_not_shared(
    home: Path, prefect: FakePrefectIO, store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, texts(0, 10))
    finish(prefect, run_id, StateType.FAILED)
    fake.watch(TOKEN, f"log:{OWN}")

    def finished(round_: int) -> None:
        store.append_event(
            FINISHED_EVENT, job_key=OWN, ticket_id=7, data={"outcome": "task_failed"}
        )

    caplog.set_level(logging.INFO, logger="torca.cloud")
    connector(fake, home, store, Waits(3, finished), share=frozenset({"tickets"})).run()

    assert logs_calls(fake) == []
    ignored = [r for r in caplog.records if "is not shared" in r.getMessage()]
    assert len(ignored) == 1  # logged once
    saved = load_state(home / "state" / STATE_FILE)
    assert saved is not None
    assert saved.tailed == []
    assert saved.tail_mark is None


# More behaviour ----------------------------------------------------------------------------------


def test_stop_ends_a_pass_and_unwatched_runs_send_nothing(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    fake, _ = make_cloud(chunk=200)
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, texts(0, 100))
    finish(prefect, run_id)
    fake.watch(TOKEN, f"log:{OWN}")

    def unwatch(round_: int) -> None:
        fake.unwatch(TOKEN, f"log:{OWN}")

    connector(fake, home, store, Waits(3, unwatch), share=frozenset({"logs"})).run()
    calls = logs_calls(fake)
    assert 1 < len(calls) <= 4  # bounded per pass; nothing once nobody watches


def test_late_line_is_sent(home: Path, prefect: FakePrefectIO, store: Store) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, texts(0, 30))
    fake.watch(TOKEN, f"log:{OWN}")

    def late(round_: int) -> None:
        if round_ == 1:
            lines = prefect.logs[run_id]
            lines.append(LogLine(T0 + timedelta(seconds=28.5), 20, "late line"))
            lines.append(LogLine(T0 + timedelta(seconds=40), 20, "after"))
            finish(prefect, run_id)

    connector(fake, home, store, Waits(2, late), share=frozenset({"logs"})).run()
    got = stored(fake, OWN)
    assert sorted(got) == sorted([*texts(0, 30), "late line", "after"])


def test_long_line_is_cut_to_the_chunk_limit() -> None:
    from torca.cloud.topics.log import _split

    pieces = _split("é" * 300, 101)
    assert "".join(pieces) == "é" * 300
    assert all(len(p.encode()) <= 101 for p in pieces)
    assert LogSource.SHARE == "logs"


def _burst(count: int, width: int = 38) -> list[str]:
    return [f"[out {i:06d}] " + "y" * width for i in range(count)]


def test_two_mebibyte_console_burst_is_sent_whole(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    """The console of a run (2 MiB, tag lines) lands in the log at once: no line is skipped."""
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    lines = _burst(2 * 1024 * 1024 // 52 + 1)  # ~2 MiB; far more than the 50-line overlap
    assert sum(len(x) + 1 for x in lines) >= 2 * 1024 * 1024
    add_lines(prefect, run_id, ["phase agent_running"])
    fake.watch(TOKEN, f"log:{OWN}")

    def burst(round_: int) -> None:
        if round_ == 1:
            add_lines(prefect, run_id, lines)
            finish(prefect, run_id)

    connector(fake, home, store, Waits(60, burst), share=frozenset({"logs"})).run()
    assert stored(fake, OWN) == ["phase agent_running", *lines]


def test_late_burst_larger_than_the_overlap_is_not_skipped(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    """Lines that Prefect sorts before what was read (a batch that came late) all arrive."""
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, texts(0, 200))
    fake.watch(TOKEN, f"log:{OWN}")
    late = _burst(400)

    def arrive(round_: int) -> None:
        if round_ == 1:
            # Older than the last 50 lines read, so they sort in front of the overlap.
            prefect.logs[run_id] += [
                LogLine(T0 + timedelta(seconds=100 + i / 1000), 20, line)
                for i, line in enumerate(late)
            ]
            add_lines(prefect, run_id, texts(200, 210))
            finish(prefect, run_id)

    connector(fake, home, store, Waits(6, arrive), share=frozenset({"logs"})).run()
    got = stored(fake, OWN)
    assert set(late) <= set(got)
    assert len(got) == 200 + 400 + 10


def test_short_running_run_is_sent_before_it_ends(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    lines = [f"line {i}" for i in range(7)]  # 7 lines, far below the old 256-character hold
    add_lines(prefect, run_id, lines)
    fake.watch(TOKEN, f"log:{OWN}")
    seen: list[list[str]] = []

    def check(round_: int) -> None:
        seen.append(stored(fake, OWN))  # the run is still running here

    connector(fake, home, store, Waits(1, check), share=frozenset({"logs"})).run()
    assert seen == [lines]


def test_line_written_while_quiet_is_sent_in_the_next_pass(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, ["first"])
    fake.watch(TOKEN, f"log:{OWN}")
    seen: list[list[str]] = []

    def more(round_: int) -> None:
        seen.append(stored(fake, OWN))
        if round_ == 1:
            add_lines(prefect, run_id, ["second"])

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()
    assert seen == [["first"], ["first", "second"]]


def test_value_split_across_records_is_held_while_running(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    secret = "s3cr3t-Value-0123456789-abcdef"  # noqa: S105 - fake, for this test
    get_redactor().register(secret)
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, ["start", f"token {secret[:9]}"])
    fake.watch(TOKEN, f"log:{OWN}")
    seen: list[list[str]] = []

    def more(round_: int) -> None:
        seen.append(stored(fake, OWN))
        if round_ == 1:
            add_lines(prefect, run_id, [f"{secret[9:]} done"])

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()
    assert seen[0] == ["start"]  # the line that may start a secret is held, nothing leaks
    assert seen[1] == ["start", "token [REDACTED]", " done"]  # the line break in the value stays


def test_private_key_split_across_syncs_is_removed(
    home: Path, prefect: FakePrefectIO, store: Store
) -> None:
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    body = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC"
    add_lines(prefect, run_id, ["before", "-----BEGIN " + "PRIVATE " + "KEY-----", body])
    fake.watch(TOKEN, f"log:{OWN}")
    seen: list[list[str]] = []

    def more(round_: int) -> None:
        seen.append(stored(fake, OWN))
        if round_ == 1:
            add_lines(prefect, run_id, [body[::-1], "-----END " + "PRIVATE " + "KEY-----", "after"])

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()
    assert seen[0] == ["before"]
    everything = "\n".join(seen[1])
    assert body not in everything
    assert "PRIVATE KEY" not in everything
    assert seen[1][0] == "before"
    assert seen[1][-1] == "after"


_WRAPPED = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789"  # a fake registered value


@pytest.mark.parametrize(
    ("held", "rest", "sent"),
    [
        # Wrapped over three records: the second pass ends on a middle piece of the value.
        (["key: AbCdEfGhIjKl", "MnOpQrStUvWx"], "Yz0123456789 end", "key: [REDACTED]\n\n end"),
        (["x A"], f"{_WRAPPED[1:]} end", "x [REDACTED]\n end"),
        (["x Ab"], f"{_WRAPPED[2:]} end", "x [REDACTED]\n end"),
    ],
)
def test_value_split_after_any_piece_never_leaks(
    home: Path, prefect: FakePrefectIO, store: Store, held: list[str], rest: str, sent: str
) -> None:
    get_redactor().register(_WRAPPED)
    fake, _ = make_cloud()
    run_id = add_run(prefect, OWN)
    add_lines(prefect, run_id, ["start", *held])
    fake.watch(TOKEN, f"log:{OWN}")
    seen: list[list[str]] = []

    def more(round_: int) -> None:
        seen.append(stored(fake, OWN))
        if round_ == 1:
            add_lines(prefect, run_id, [rest])

    connector(fake, home, store, Waits(2, more), share=frozenset({"logs"})).run()
    assert seen[0] == ["start"]
    assert seen[1] == ["start", *sent.split("\n")]  # one record per line, as in the log
    everything = "".join("".join(s) for s in seen)
    for piece in (_WRAPPED[2:8], _WRAPPED[12:24], _WRAPPED[24:]):
        assert piece not in everything
