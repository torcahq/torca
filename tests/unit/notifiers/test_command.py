import json
import sys
import time
from pathlib import Path

import pytest

from torca.notifiers.command import CommandNotifier
from torca.plugins import Notification

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups"),
    pytest.mark.timeout(60),
]

SCRIPT = """
import json, os, sys
out = {"argv": sys.argv[1:], "stdin": sys.stdin.read(),
       "env": {k: v for k, v in os.environ.items() if k.startswith("TORCA_NOTIFY_")}}
json.dump(out, open(sys.argv[1], "w"))
sys.exit(int(os.environ.get("EXIT", "0")))
"""


def mk() -> Notification:
    return Notification(
        kind="host_offline",
        severity="warning",
        title="Host {x} down",
        body_md="line one\nline two",
        dedup_key="k",
    )


def test_command_notifier(tmp_path: Path) -> None:
    rec = tmp_path / "rec.json"
    script = tmp_path / "s.py"
    script.write_text(SCRIPT)
    c = CommandNotifier([sys.executable, str(script), str(rec), "-s", "{title}", "[{severity}]"])
    assert c.send(mk()) is True
    got = json.loads(rec.read_text())
    assert got["argv"] == [str(rec), "-s", "Host {x} down", "[warning]"]
    assert got["stdin"] == "line one\nline two"
    assert got["env"] == {
        "TORCA_NOTIFY_TITLE": "Host {x} down",
        "TORCA_NOTIFY_SEVERITY": "warning",
        "TORCA_NOTIFY_KIND": "host_offline",
    }


def test_command_notifier_no_shell(tmp_path: Path) -> None:
    marker = tmp_path / "pwned"
    n = mk().model_copy(update={"title": f"; touch {marker}"})
    assert CommandNotifier([sys.executable, "-c", "pass", "{title}"]).send(n) is True
    assert not marker.exists()


def test_command_nonzero_exit_is_false(tmp_path: Path) -> None:
    assert CommandNotifier([sys.executable, "-c", "raise SystemExit(3)"]).send(mk()) is False


def test_command_missing_binary_is_false() -> None:
    assert CommandNotifier(["/nonexistent/FAKE-notify"]).send(mk()) is False


def test_command_timeout_returns_false() -> None:
    c = CommandNotifier([sys.executable, "-c", "import time; time.sleep(60)"], timeout_s=0.5)
    start = time.monotonic()
    assert c.send(mk()) is False
    assert time.monotonic() - start < 20


def test_command_needs_argv() -> None:
    with pytest.raises(ValueError, match="argv"):
        CommandNotifier([])
