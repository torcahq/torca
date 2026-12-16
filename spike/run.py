"""Run M0 spike scripts: ``uv run python spike/run.py V1 V2 ...``.

``V<n>`` maps to the single file ``spike/v<nn>_*.py`` (found by name, no registration list). Each
script runs in its own subprocess with a 600 s timeout; this prints ``V<n>: <last stdout line>``.
The exit code is 0 whatever the verdicts are; it is non-zero only for usage errors.
"""

from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

SPIKE_DIR = Path(__file__).resolve().parent
TIMEOUT_S = 600  # V4 runs four cases in sequence and takes about 5 min on a busy machine
USAGE = "usage: python spike/run.py V<n> [V<n> ...]   (for example: V1 V2 V4)"


def resolve(arg: str) -> tuple[str, Path]:
    match = re.fullmatch(r"[Vv](\d{1,2})", arg)
    if not match:
        raise ValueError(f"not a spike id: {arg!r}")
    n = int(match.group(1))
    found = sorted(SPIKE_DIR.glob(f"v{n:02d}_*.py"))
    if len(found) != 1:
        names = ", ".join(p.name for p in found) or "none"
        raise ValueError(f"V{n}: expected exactly one spike/v{n:02d}_*.py, found {names}")
    return f"V{n}", found[0]


def run_one(script: Path) -> tuple[str, float]:
    start = time.monotonic()
    proc = subprocess.Popen(
        [sys.executable, str(script)],
        stdout=subprocess.PIPE,
        stderr=None,  # stderr goes straight to the terminal
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=TIMEOUT_S)
    except subprocess.TimeoutExpired:
        # SIGTERM lets the script's context managers stop its server and workers.
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            out, _ = proc.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            out, _ = proc.communicate()
        return f"FAILED: timeout after {TIMEOUT_S} s", time.monotonic() - start
    lines = [line for line in out.splitlines() if line.strip()]
    last = lines[-1].strip() if lines else ""
    if not last:
        last = f"FAILED: no output (exit code {proc.returncode})"
    elif proc.returncode != 0 and not last.startswith(("CONFIRMED", "FAILED")):
        last = f"FAILED: exit code {proc.returncode}: {last}"
    return last, time.monotonic() - start


def main(argv: list[str]) -> int:
    if not argv or argv[0] in {"-h", "--help"}:
        print(USAGE, file=sys.stderr)
        return 2
    try:
        targets = [resolve(arg) for arg in argv]
    except ValueError as exc:
        print(f"error: {exc}\n{USAGE}", file=sys.stderr)
        return 2
    for vid, script in targets:
        print(f"--- {vid}: {script.name}", file=sys.stderr, flush=True)
        last, took = run_one(script)
        print(f"--- {vid} took {took:.0f} s", file=sys.stderr, flush=True)
        print(f"{vid}: {last}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
