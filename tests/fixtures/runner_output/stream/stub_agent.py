"""A stub stream agent: replays a fixture of steps into the files a ``StreamRunner`` reads.

Usage: ``stub_agent.py FIXTURE LOG_DIR`` or ``stub_agent.py --sleeper LOG_DIR`` (a grandchild that
waits in the same process group). One step per fixture line:

- ``{"progress": {...}}`` / ``{"quota_warning": {...}}``: append a line to ``progress.jsonl``
- ``{"result": {...}}``: write ``result.json``
- ``{"sleep": s}``: wait ``s`` seconds
- ``{"stderr": "text"}``: print a line to stderr
- ``{"spawn": true}``: start a sleeper grandchild, wait until it runs, write ``grandchild.pid``
- ``{"hang": true}``: wait until a signal arrives
- ``{"exit": n}``: exit with code ``n``

On SIGTERM each process writes ``term.<pid>`` into ``LOG_DIR`` and exits.
"""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def on_term(log_dir: Path) -> None:
    def handler(_sig: int, _frame: object) -> None:
        (log_dir / f"term.{os.getpid()}").write_text("TERM")
        sys.exit(143)

    signal.signal(signal.SIGTERM, handler)


def main() -> int:
    if sys.argv[1] == "--sleeper":
        log_dir = Path(sys.argv[2])
        on_term(log_dir)
        (log_dir / f"ready.{os.getpid()}").write_text("ready")
        while True:
            time.sleep(1)
    fixture, log_dir = Path(sys.argv[1]), Path(sys.argv[2])
    on_term(log_dir)
    progress = log_dir / "progress.jsonl"
    for raw in fixture.read_text(encoding="utf-8").splitlines():
        if not raw.strip():
            continue
        step = json.loads(raw)
        if "progress" in step or "quota_warning" in step:
            kind = "progress" if "progress" in step else "quota.warning"
            line = {"kind": kind, **(step.get("progress") or step.get("quota_warning"))}
            with progress.open("a", encoding="utf-8") as f:
                f.write(json.dumps(line) + "\n")
        elif "result" in step:
            (log_dir / "result.json").write_text(json.dumps(step["result"]), encoding="utf-8")
        elif "sleep" in step:
            time.sleep(step["sleep"])
        elif "stderr" in step:
            print(step["stderr"], file=sys.stderr, flush=True)
        elif "spawn" in step:
            sleeper = [sys.executable, "-I", __file__, "--sleeper", str(log_dir)]
            child = subprocess.Popen(sleeper)  # noqa: S603 - this script itself, no shell
            while not (log_dir / f"ready.{child.pid}").exists():
                time.sleep(0.05)
            (log_dir / "grandchild.pid").write_text(str(child.pid))
        elif "hang" in step:
            while True:
                time.sleep(1)
        elif "exit" in step:
            return int(step["exit"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
