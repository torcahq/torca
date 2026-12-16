"""Check F5-2: N concurrent Agent SDK sessions on one login (default 10).

    spike/sdk/.venv/bin/python spike/sdk/concurrent.py --out spike/sdk/out/w2/concurrent -n 10

Starts N ``run_case.py --case success`` children at the same moment (each a ~1-turn task on the
cheapest model), waits for all, then reports per session: wall time, time to first message,
result subtype, ``is_error``, cost, rate-limit events seen (status, window, utilisation), any
exception, and stderr lines mentioning a token refresh or an auth error. It also records the
credential file's mtime and sha256 (never its content) before and after the batch.

The report is written to ``<out>/concurrent-<stamp>.json``.
"""

# ruff: noqa: E402

from __future__ import annotations

import sys
from pathlib import Path

# This folder holds `concurrent.py` (the name the story asks for), which shadows the stdlib package
# `concurrent` (needed by asyncio) while the folder is on sys.path. Drop it before other imports.
_HERE = Path(__file__).resolve().parent
sys.path[:] = [p for p in sys.path if Path(p or ".").resolve() != _HERE]

import argparse
import hashlib
import json
import subprocess
import tempfile
import time
from typing import Any

HERE = Path(__file__).resolve().parent
CRED = Path.home() / ".claude" / ".credentials.json"


def cred() -> dict[str, Any]:
    if not CRED.exists():
        return {"exists": False}
    return {"mtime": CRED.stat().st_mtime, "sha256": hashlib.sha256(CRED.read_bytes()).hexdigest()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("-n", type=int, default=10)
    ap.add_argument("--model", default="haiku")
    ap.add_argument("--label", default="")
    args = ap.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)

    before = cred()
    t0 = time.monotonic()
    procs = []
    for i in range(args.n):
        cwd = tempfile.mkdtemp(prefix=f"torca-spike-c{i}-")
        procs.append(
            subprocess.Popen(
                [
                    sys.executable,
                    str(HERE / "run_case.py"),
                    "--case",
                    "success",
                    "--tag",
                    f"c{i}",
                    "--model",
                    args.model,
                    "--out",
                    str(out),
                    "--cwd",
                    cwd,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
    sessions = []
    for i, p in enumerate(procs):
        so, se = p.communicate(timeout=900)
        line: dict[str, Any] = {}
        try:
            line = json.loads(so.strip().splitlines()[-1])
        except (IndexError, ValueError):
            line = {"unparsed_stdout": so[-500:]}
        summ: dict[str, Any] = {}
        if "dir" in line:
            summ = json.loads((Path(line["dir"]) / "summary.json").read_text())
            stderr_txt = (Path(line["dir"]) / "stderr.txt").read_text()
        else:
            stderr_txt = se
        rl = [
            {
                "status": m["rate_limit_info"]["status"],
                "type": m["rate_limit_info"]["rate_limit_type"],
                "windows": {
                    k: v.get("utilization")
                    for k, v in (m["rate_limit_info"]["raw"].get("unifiedWindows") or {}).items()
                },
            }
            for m in summ.get("messages", [])
            if m["class"] == "RateLimitEvent"
        ]
        sessions.append(
            {
                "i": i,
                "exit": p.returncode,
                "subtype": line.get("subtype"),
                "is_error": line.get("is_error"),
                "cost": line.get("cost"),
                "duration_s": line.get("duration_s"),
                "first_message_s": summ.get("first_message_s"),
                "exception": line.get("exception"),
                "rate_limit_events": rl,
                "auth_or_refresh_stderr": [
                    s
                    for s in stderr_txt.splitlines()
                    if any(w in s.lower() for w in ("refresh", "401", "oauth", "auth"))
                ][:5],
            }
        )
    wall = round(time.monotonic() - t0, 2)
    report = {
        "label": args.label,
        "n": args.n,
        "model": args.model,
        "wall_s": wall,
        "all_success": all(s["subtype"] == "success" and not s["is_error"] for s in sessions),
        "durations_s": sorted(s["duration_s"] or 0 for s in sessions),
        "total_cost_usd_estimate": round(sum(s["cost"] or 0 for s in sessions), 5),
        "rate_limit_statuses": sorted(
            {e["status"] for s in sessions for e in s["rate_limit_events"]}
        ),
        "cred_before": before,
        "cred_after": cred(),
        "sessions": sessions,
    }
    report["cred_changed"] = before != report["cred_after"]
    dest = out / f"concurrent-{time.strftime('%Y%m%dT%H%M%S')}.json"
    dest.write_text(json.dumps(report, indent=2))
    print(json.dumps({k: v for k, v in report.items() if k != "sessions"}, indent=2))
    return 0 if report["all_success"] else 1


if __name__ == "__main__":
    sys.exit(main())
