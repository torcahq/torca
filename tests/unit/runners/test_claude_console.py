"""``logs/console.log`` of the ``claude_agent`` child (ticket 2632), over the fake SDK transport."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.unit.runners.test_claude_agent import (
    Harness,
    read_stream,
    write_stream,
)
from torca.redact import Redactor, redact_file
from torca.runners.claude_agent import console as con
from torca.runners.claude_agent.console import ConsoleLog, strip_ansi

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(120),
]


@pytest.fixture
def h(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:
    return Harness(tmp_path, monkeypatch)


SLACK = "xoxb-" + "FAKE" + "1234567890-abcdefghij"
STRIPE = "sk_live_" + "FAKE" + "abcdefghijklmnop"
GOOGLE = "AIza" + "FAKE" + "A" * 31
PEM = "-----BEGIN RSA PRIVATE KEY-----\nMIIFAKEFAKEFAKE\nabcdEFGH\n-----END RSA PRIVATE KEY-----"
URL = "https://deploy:" + "FAKEpassw0rd" + "@git.example.com/x.git"
VALUE = "FAKE" + "-registered-secret-77"
API_KEY = "sk-ant-api03-" + "FAKE" + "x" * 30


def _assistant(*blocks: dict[str, Any], parent: str | None = None) -> dict[str, Any]:
    return {
        "type": "assistant",
        "message": {"role": "assistant", "model": "m", "content": list(blocks)},
        "parent_tool_use_id": parent,
        "session_id": "s",
    }


def _user(*blocks: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "user",
        "message": {"role": "user", "content": list(blocks)},
        "parent_tool_use_id": None,
        "session_id": "s",
    }


def _use(i: str, name: str = "Bash", **inp: Any) -> dict[str, Any]:
    return {"type": "tool_use", "id": i, "name": name, "input": inp}


def _res(i: str, content: Any, *, error: bool = False) -> dict[str, Any]:
    return {"type": "tool_result", "tool_use_id": i, "content": content, "is_error": error}


def _run(h: Harness, middle: list[dict[str, Any]]) -> tuple[list[str], dict[str, Any]]:
    base = read_stream("success")
    head = [m for m in base if m["type"] == "system"]
    tail = [m for m in base if m["type"] == "result"]
    path = write_stream(h.tmp / "s.jsonl", [*head, *middle, *tail])
    h.run(path)
    lines = (h.log_dir / "console.log").read_text().splitlines()
    evidence = json.loads((h.log_dir / "result.json").read_text())
    return lines, evidence


def test_parallel_tools_errors_thinking_and_images(h: Harness) -> None:
    lines, ev = _run(
        h,
        [
            _assistant(
                {"type": "thinking", "thinking": "SECRETPLAN", "signature": "x"},
                {"type": "text", "text": "Let me look."},
                _use("t1", command="ls"),
                _use("t2", "Read", file_path="/a"),
            ),
            _user(
                _res("t2", "file body"),
                _res("t1", [{"type": "text", "text": "a.py"}, {"type": "image", "source": {}}]),
            ),
            _assistant(_use("t3", command="false")),
            _user(_res("t3", "boom\nsecond line", error=True)),
        ],
    )
    assert "[agent] Let me look." in lines
    assert '[tool 1] Bash {"command": "ls"}' in lines
    assert '[tool 2] Read {"file_path": "/a"}' in lines
    assert "[out 2] file body" in lines
    assert "[out 1] a.py" in lines
    assert "[err 3] boom" in lines
    assert "[err 3] second line" in lines
    assert not any("SECRETPLAN" in ln or "image" in ln for ln in lines)
    assert ev["console_bytes_seen"] > 0
    assert 0 < ev["console_bytes_kept"] <= (h.log_dir / "console.log").stat().st_size
    assert oct((h.log_dir / "console.log").stat().st_mode & 0o777) == "0o600"


def test_secret_split_across_output_blocks_and_lines(h: Harness) -> None:
    h.environ["FAKE_ANTHROPIC_KEY"] = API_KEY  # the child registers it with its redactor
    half = len(API_KEY) // 2
    msgs = [
        _assistant(_use("t1", command=f"echo {SLACK} {URL}")),
        _user(
            _res(
                "t1",
                [
                    {"type": "text", "text": API_KEY[:half]},
                    {"type": "text", "text": API_KEY[half:]},
                ],
            )
        ),
        _assistant({"type": "text", "text": f"{STRIPE} {GOOGLE}\n{PEM}"}),
    ]
    base = read_stream("success")
    path = write_stream(
        h.tmp / "s.jsonl",
        [m for m in base if m["type"] == "system"]
        + msgs
        + [m for m in base if m["type"] == "result"],
    )
    h.run(path, h.runner({"credentials": "env:FAKE_ANTHROPIC_KEY"}))
    text = (h.log_dir / "console.log").read_text()
    for s in (SLACK, STRIPE, GOOGLE, API_KEY, "FAKEpassw0rd", "MIIFAKE", "abcdEFGH"):
        assert s not in text
    assert API_KEY[:half] not in text
    assert "deploy:[REDACTED]@git.example.com" in text


def test_secret_straddling_the_cut_and_line_split() -> None:
    r = Redactor()
    r.register(VALUE)
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), r)
        # The secret sits across the 4 KiB head limit and across a 2 KiB line split.
        log.tool_result("a", "x" * (con.OUTPUT_HEAD - 5) + VALUE + "y" * 20000, is_error=False)
        log.tool_result("b", "z" * (con.LINE_MAX - 5) + VALUE, is_error=False)
        log.close()
        text = (Path(d) / "console.log").read_text()
    assert VALUE not in text
    assert VALUE[:6] not in text
    assert "[cut]" in text


def test_caps() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), Redactor())
        log.agent_text("a" * 20000)
        log.tool_use("1", "Bash", {"command": "c" * 20000})
        log.tool_result("1", "H" * 5000 + "M" * 50000 + "T" * 5000, is_error=False)
        log.close()
        lines = (Path(d) / "console.log").read_text().splitlines()
    assert all(len(ln.encode()) <= con.LINE_MAX + 40 for ln in lines)
    agent = [ln for ln in lines if ln.startswith("[agent]")]
    assert sum(len(ln) - 8 for ln in agent if not ln.startswith("[cut]")) == con.TEXT_MAX
    out = "".join(ln[len("[out 1] ") :] for ln in lines if ln.startswith("[out 1]"))
    assert "[cut]" not in out
    assert out.startswith("H" * 4096)
    assert out.endswith("T" * 4096)
    assert "M" not in out
    assert lines.count("[cut] 11808 bytes of agent text not kept") == 1
    assert lines.count("[cut] 11823 bytes of input of tool 1 not kept") == 1
    assert lines.count("[cut] 51808 bytes of output 1 not kept") == 1


def test_forged_tags_and_control_characters_cannot_make_lines() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), Redactor())
        log.tool_result(
            "1", "x\n[tool 9] Bash {}\r[agent] hi\x1b[31m\u2028[err 1] no", is_error=False
        )
        log.close()
        lines = (Path(d) / "console.log").read_text().splitlines()
    assert lines
    assert all(ln.startswith("[out 1]") for ln in lines)
    assert not any("\x1b" in ln for ln in lines)


def test_one_megabyte_output(h: Harness) -> None:
    big = "line of output 0123456789\n" * (1024 * 1024 // 26)
    lines, ev = _run(h, [_assistant(_use("t1", command="cat f")), _user(_res("t1", big))])
    out = [ln for ln in lines if ln.startswith("[out 1]")]
    assert sum(len(ln) for ln in out) < 12000
    assert not any(ln.startswith("[out 1] [cut]") for ln in out)
    assert any(ln.startswith("[cut] ") and "bytes of output 1 not kept" in ln for ln in lines)
    assert ev["console_bytes_seen"] >= len(big)
    assert ev["console_bytes_kept"] < 12000 + 200


def test_run_limit_leaves_headers_only(h: Harness) -> None:
    steps: list[dict[str, Any]] = []
    for i in range(1, 321):
        steps += [_assistant(_use(f"t{i}", command=f"c{i}")), _user(_res(f"t{i}", "o" * 9000))]
    lines, ev = _run(h, steps)
    size = (h.log_dir / "console.log").stat().st_size
    assert con.RUN_MAX <= size < con.FILE_HARD_MAX
    assert ev["console_bytes_seen"] >= 320 * 9000
    assert ev["console_bytes_kept"] == size
    assert sum("run limit reached" in ln for ln in lines) == 1
    assert "[out 320]" in lines
    assert not any(ln.startswith("[out 320] ") for ln in lines)


def test_finished_file_is_redacted_again_with_resolved_secrets(tmp_path: Path) -> None:
    f = tmp_path / "console.log"
    f.write_text(f"[out 1] token {VALUE}\n")
    r = Redactor()
    r.register(VALUE)
    assert redact_file(f, r) is True
    assert VALUE not in f.read_text()
    assert redact_file(tmp_path / "missing.log", r) is False


# --------------------------------------------------------------------------- review fixes (PR 218)

JOB_ONLY = "FAKE" + "-job0nly-pw-31415"
"""A secret only the job process knows (no known shape, not an API key variable)."""


def test_job_only_secret_is_redacted_by_the_child_across_line_split_and_cut(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_redactor = Redactor()
    job_redactor.register(JOB_ONLY)
    monkeypatch.setattr("torca.redact._DEFAULT", job_redactor)
    msgs = [
        _assistant(_use("t1", command="cat a"), _use("t2", command="cat b")),
        _user(
            _res("t1", "z" * (con.LINE_MAX - 5) + JOB_ONLY),
            _res("t2", "x" * (con.OUTPUT_HEAD - 5) + JOB_ONLY + "y" * 20000),
        ),
    ]
    lines, _ = _run(h, msgs)
    text = "\n".join(lines)  # as the child wrote it, before the job's second pass
    assert "[cut]" in text
    assert JOB_ONLY[:6] not in text
    assert JOB_ONLY[-6:] not in text
    assert text.count("[REDA") == 2  # the marker itself may be split or cut


def test_child_request_carries_the_job_redactor_values_but_not_in_repr(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_redactor = Redactor()
    job_redactor.register(JOB_ONLY)
    monkeypatch.setattr("torca.redact._DEFAULT", job_redactor)
    from torca.runners.claude_agent.options import ChildOptions

    opts = ChildOptions.model_validate(h.runner().child_request(h.request()).options)
    assert opts.redact_values == [JOB_ONLY]
    assert JOB_ONLY not in repr(opts)


def test_tool_input_secret_with_json_escaped_characters(tmp_path: Path) -> None:
    secret = "FAKE" + '"pass\\word\n77'
    r = Redactor()
    r.register(secret)
    log = ConsoleLog(tmp_path, r)
    log.tool_use("1", "Bash", {"command": f"psql -p '{secret}'", "env": [secret]})
    log.close()
    text = (tmp_path / "console.log").read_text()
    assert "pass" not in text
    assert "word" not in text
    assert text.count("[REDACTED]") == 2


class _BrokenFile:
    def __init__(self) -> None:
        self.closed = False

    def write(self, data: str) -> int:
        raise OSError(28, "No space left on device")

    def flush(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def test_a_write_failure_stops_the_log_but_never_raises(tmp_path: Path) -> None:
    log = ConsoleLog(tmp_path, Redactor())
    broken = _BrokenFile()
    log._f = broken  # type: ignore[assignment]
    log.agent_text("hello")
    assert log.disabled
    assert broken.closed
    assert log.error is not None
    assert "No space left" in log.error
    log.tool_use("1", "Bash", {"command": "ls"})
    log.tool_result("1", "out", is_error=False)
    log.close()
    assert log.kept == 0


def test_unexpected_exception_in_an_entry_is_contained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = ConsoleLog(tmp_path, Redactor())

    def boom(*_a: object, **_k: object) -> str:
        raise RuntimeError("bug")

    monkeypatch.setattr(con, "_result_text", boom)
    log.tool_result("1", "x", is_error=False)
    assert log.disabled
    assert log.error == "RuntimeError: bug"


def test_console_that_cannot_be_opened_does_not_fail_the_session(h: Harness) -> None:
    h.log_dir.mkdir(parents=True)
    (h.log_dir / "console.log").mkdir()  # open() fails with EISDIR
    lines_dir = h.log_dir / "console.log"
    base = read_stream("success")
    res = h.run(write_stream(h.tmp / "s.jsonl", base))
    ev = json.loads((h.log_dir / "result.json").read_text())
    assert res.outcome.value == "success"
    assert ev["exception"] is None
    assert ev["console_error"]
    assert lines_dir.is_dir()


def test_console_log_does_not_follow_a_symlink(tmp_path: Path) -> None:
    victim = tmp_path / "victim"
    victim.write_text("keep\n")
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "console.log").symlink_to(victim)
    log = ConsoleLog(logs, Redactor())
    log.agent_text("planted")
    log.close()
    assert log.disabled
    assert log.error
    assert victim.read_text() == "keep\n"


def test_cut_marker_sits_between_head_and_tail() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), Redactor())
        log.tool_result("1", "H" * 5000 + "M" * 1000 + "T" * 5000, is_error=False)
        log.close()
        lines = (Path(d) / "console.log").read_text().splitlines()
    i = lines.index("[cut] 2808 bytes of output 1 not kept")
    assert lines[i - 1].startswith("[out 1] H")
    assert lines[i + 1].startswith("[out 1] T")


def test_escape_sequences_are_removed_whole() -> None:
    import tempfile

    raw = "\x1b[32mgreen\x1b[0m \x1b[2K\x1b[1;1Hhome \x1b]0;title\x07done \x1b[?25l!"
    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), Redactor())
        log.tool_result("1", raw, is_error=False)
        log.tool_use("2", "Bash", {"command": "\x1b[31mls\x1b[0m"})
        log.close()
        lines = (Path(d) / "console.log").read_text().splitlines()
    assert lines == ["[out 1] green home done !", '[tool 2] Bash {"command": "ls"}']


def test_secret_split_by_a_colour_code_is_redacted() -> None:
    import tempfile

    secret = "hunter2-very-secret"  # noqa: S105
    split = "hunter2-\x1b[31mvery\x1b[0m-secret"
    r = Redactor()
    r.register(secret)
    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), r)
        log.tool_result("1", f"pw={split}", is_error=False)
        log.tool_use("2", "Bash", {"command": f"echo {split}"})
        log.close()
        text = (Path(d) / "console.log").read_text()
    assert "very" not in text
    assert "\x1b" not in text
    assert "?[3" not in text


def test_secret_is_not_rebuilt_by_nested_escape_sequences() -> None:
    import tempfile

    secret = "hunter2-secret"  # noqa: S105
    r = Redactor()
    r.register(secret)
    with tempfile.TemporaryDirectory() as d:
        log = ConsoleLog(Path(d), r)
        for i, inner in enumerate(("\x1b\x1b[31m[32m", "\x9b\x1b[0m31m", "\x1b\x1b\x1b[1m[2m[3m")):
            split = f"hun{inner}ter2-secret"
            assert strip_ansi(strip_ansi(split)) == strip_ansi(split)
            log.agent_text(split)
            log.tool_result(str(i), f"pw={split}", is_error=False)
            log.tool_use(f"u{i}", "Bash", {"command": f"echo {split}"})
        log.close()
        text = (Path(d) / "console.log").read_text()
    assert secret not in text
    assert "\x1b" not in text
    assert "\x9b" not in text


def test_unterminated_osc_hides_nothing_after_it() -> None:
    assert strip_ansi("a\x1b]0;t\nline2\nline3") == "a0;t\nline2\nline3"
    assert strip_ansi("a\x1b]0;t\nline2\x07b") == "a0;t\nline2\x07b"
    assert strip_ansi("a\x1b]0;rest of the line") == "a0;rest of the line"
    assert strip_ansi("a\x1b]0;title\x07b\x1b]8;;x\x1b\\c") == "abc"
