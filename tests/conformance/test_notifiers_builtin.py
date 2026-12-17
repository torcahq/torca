"""The notifier conformance suite, run against the shipped channels."""

import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from torca.notifiers.command import CommandNotifier
from torca.notifiers.stdout import StdoutNotifier
from torca.testing.conformance.notifier import NotifierConformance
from torca.testing.fake_notifier import FakeNotifier


class _BrokenStream(io.StringIO):
    def __init__(self, error: type[OSError]) -> None:
        super().__init__()
        self._error = error

    def write(self, s: str) -> int:
        raise self._error("FAKE stream failure")


class TestStdoutNotifier(NotifierConformance):
    """The endpoint is the stream."""

    @pytest.fixture(autouse=True)
    def _stream(self) -> None:
        self.stream = io.StringIO()

    def make_notifier(self) -> StdoutNotifier:
        return StdoutNotifier(self.stream)

    def make_failing_notifier(self) -> StdoutNotifier:
        errors = {"refused": ConnectionRefusedError, "http_500": OSError, "timeout": TimeoutError}
        return StdoutNotifier(_BrokenStream(errors[self.failure]))

    def delivered(self) -> list[dict[str, Any]]:
        text = self.stream.getvalue()
        return [{"text": text}] if text else []


_RECEIVE = """
import json, os, sys
message = {"title": os.environ["TORCA_NOTIFY_TITLE"], "body": sys.stdin.read()}
with open(sys.argv[1], "a") as out:
    out.write(json.dumps(message) + "\\n")
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups")
class TestCommandNotifier(NotifierConformance):
    """The endpoint is a script that records its title variable and standard input."""

    @pytest.fixture(autouse=True)
    def _record(self, tmp_path: Path) -> None:
        self.record = tmp_path / "received.jsonl"

    def make_notifier(self) -> CommandNotifier:
        return CommandNotifier([sys.executable, "-c", _RECEIVE, str(self.record)])

    def make_failing_notifier(self) -> CommandNotifier:
        argv = {
            "refused": ["/nonexistent/FAKE-notify"],
            "http_500": [sys.executable, "-c", "raise SystemExit(1)"],
            "timeout": [sys.executable, "-c", "import time; time.sleep(60)"],
        }[self.failure]
        # The default timeout (30 s) is above the suite's limit.
        return CommandNotifier(argv, timeout_s=2)

    def delivered(self) -> list[dict[str, Any]]:
        if not self.record.exists():
            return []
        return [json.loads(line) for line in self.record.read_text().splitlines()]


class TestFakeNotifier(NotifierConformance):
    """The endpoint is the notifier's JSON file; it has one way to fail."""

    @pytest.fixture(autouse=True)
    def _files(self, tmp_path: Path) -> None:
        self.dir = tmp_path

    def make_notifier(self) -> FakeNotifier:
        return FakeNotifier(self.dir / "sent.json")

    def make_failing_notifier(self) -> FakeNotifier:
        return FakeNotifier(self.dir / "failing.json", fail=True)

    def delivered(self) -> list[dict[str, Any]]:
        return [n.model_dump(mode="json") for n in FakeNotifier(self.dir / "sent.json").sent()]
