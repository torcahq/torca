"""V6: do Prefect Variables accept JSON values of 4, 16 and 64 kB? And how big is a realistic
Release 1 host report (SPEC §4.4)?

Each size is written three ways: ``Variable.set`` (the SDK call torca would use), the client's
``create_variable`` and a raw ``POST /variables/`` (to see whether the server itself enforces a
limit or only the client does). Then the exact limit is bracketed, and sample host reports are
measured.
"""

from __future__ import annotations

import json
import traceback
from typing import Any

import httpx
from _server import Recorder, Server, one_line, prefect_server, table, write_result

VID = "V6"
SIZES = {"4 kB": 4096, "16 kB": 16384, "64 kB": 65536}
EDGES = [4990, 4999, 5000, 5001]


def encoded_len(value: Any) -> int:
    """Length of the compact UTF-8 JSON encoding, which is what Prefect measures."""
    return len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode())


def padded(size: int) -> dict[str, Any]:
    """A JSON object whose compact encoding is exactly ``size`` bytes."""
    return {"pad": "x" * (size - encoded_len({"pad": ""}))}


def host_report(running: int, guard_detail: str, runner_detail: str) -> dict[str, Any]:
    """A Release 1 host report (SPEC §4.4 with the R31 cut: one runner, routes as queues)."""
    return {
        "schema": "torca.hostreport/1",
        "name": "host-a",
        "version": "0.1.0",
        "ts": "2026-12-16T12:00:00.000000+00:00",
        "capabilities": [
            "os:linux",
            "arch:x86_64",
            "cpu:24",
            "ram_gb:125",
            "gpu",
            "gpu:nvidia",
            "wsl",
            "large-ram",
            "fast-scratch",
        ],
        "runners": {
            "claude": {
                "type": "claude_agent",
                "provider": "anthropic",
                "available": True,
                "version": "0.1.99",
                "authenticated": True,
                "account": "main",
                "capabilities": ["repo_settings", "progress", "usage"],
                "auth_failed_at": None,
                "detail": runner_detail,
            }
        },
        "queues": ["default", "gpu", "large"],
        "limit": 4,
        "running": [f"myproject:tickets/T-{1000 + i}:r{i % 3 + 1}" for i in range(running)],
        "slots": [
            {"index": i, "job_key": f"myproject:tickets/T-{1000 + i}:r1"} for i in range(running)
        ],
        "guards": [
            {"name": n, "ok": True, "detail": guard_detail}
            for n in (
                "stop_file",
                "pause",
                "disk_free",
                "memory_free",
                "load",
                "runner_auth",
                "capabilities",
                "scratch_writable",
            )
        ],
        "scratch": {
            "path": "/home/torca/.local/share/torca/scratch",
            "free_gb": 812.4,
            "total_gb": 1863.0,
        },
        "accepting": True,
        "draining": False,
    }


def scenario(server: Server, rec: Recorder) -> dict[str, Any]:
    from prefect import get_client
    from prefect.client.schemas.actions import VariableCreate
    from prefect.variables import Variable

    res: dict[str, Any] = {"sizes": {}, "edges": {}, "reports": {}}

    def try_sdk(name: str, value: Any) -> str:
        try:
            Variable.set(name, value, overwrite=True)
            back = Variable.get(name)
            return "ok" if back == value else "stored but read back differently"
        except Exception as exc:
            return f"rejected: {type(exc).__name__}: {one_line(str(exc), 160)}"

    def try_client(name: str, value: Any) -> str:
        try:
            with get_client(sync_client=True) as client:
                client.create_variable(VariableCreate(name=name, value=value))
            return "ok"
        except Exception as exc:
            return f"rejected: {type(exc).__name__}: {one_line(str(exc), 160)}"

    def try_http(name: str, value: Any) -> str:
        r = httpx.post(
            f"{server.api_url}/variables/", json={"name": name, "value": value}, timeout=10
        )
        if r.status_code in (200, 201):
            return "ok"
        return f"HTTP {r.status_code}: {one_line(r.text, 160)}"

    for label, size in SIZES.items():
        value = padded(size)
        assert encoded_len(value) == size
        slug = label.replace(" ", "").lower()
        row = {
            "Variable.set": try_sdk(f"torca_sdk_{slug}", value),
            "client.create_variable": try_client(f"torca_client_{slug}", value),
            "POST /variables/": try_http(f"torca_http_{slug}", value),
        }
        res["sizes"][label] = row
        rec(f"{label} ({size} bytes):", row)
    for size in EDGES:
        res["edges"][size] = try_http(f"torca_edge_{size}", padded(size))
        rec(f"edge {size} bytes (raw POST):", res["edges"][size])

    samples = {
        "typical (2 running, short details)": host_report(2, "ok", "logged in"),
        "busy (4 running, 80-char details)": host_report(4, "d" * 80, "r" * 80),
        "worst (8 running, 200-char details)": host_report(8, "d" * 200, "r" * 200),
        "worst, details trimmed": host_report(8, "", ""),
    }
    for label, report in samples.items():
        size = encoded_len(report)
        fits = try_sdk(f"torca_host_{len(res['reports'])}", report)
        res["reports"][label] = (size, fits)
        rec(f"host report {label}: {size} bytes, Variable.set -> {fits}")
    return res


def main() -> None:
    rec = Recorder()
    res: dict[str, Any] = {}
    try:
        with prefect_server() as server:
            res = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())
    sizes = res.get("sizes", {})
    ok = bool(sizes) and all(v == "ok" for row in sizes.values() for v in row.values())
    four_ok = bool(sizes) and all(v == "ok" for v in sizes.get("4 kB", {}).values())
    reports = res.get("reports", {})
    reports_fit = bool(reports) and all(fit == "ok" for _, fit in reports.values())
    size_tbl = table(
        [
            "Value size (compact JSON bytes)",
            "`Variable.set`",
            "`client.create_variable`",
            "raw `POST /variables/`",
        ],
        [[label, *row.values()] for label, row in sizes.items()],
    )
    edge_tbl = table(
        ["Compact JSON bytes", "raw `POST /variables/`"],
        [[k, v] for k, v in res.get("edges", {}).items()],
    )
    rep_tbl = table(
        ["Sample host report", "Compact JSON bytes", "`Variable.set`"],
        [[k, s, f] for k, (s, f) in reports.items()],
    )
    observed = f"""
{size_tbl}

Exact limit (raw POSTs, so this is the server's own check, not only the client's):

{edge_tbl}

Prefect 3.9.8 defines `prefect.types.MAX_VARIABLE_VALUE_LENGTH = 5000` and checks the length of
the value's compact JSON encoding (`pydantic_core.to_json`, no spaces) against it in both the
client and the server schemas: **at most 5000 bytes of compact JSON**. 4 kB fits; 16 kB and
64 kB do not. Variable names may only hold lowercase letters, digits, `-` and `_` (the first try
of this script used `4kB` in a name and every write was refused for the name, not the size).

Release 1 host reports (SPEC §4.4 fields with the R31 cut: one runner, routes as queues, a
`running` list and per-slot entries):

{rep_tbl}

{"Every sample fits." if reports_fit else "Not every sample fits: see the table."}
"""
    write_result(
        VID,
        "Variable value size",
        "CONFIRMED" if ok else ("PARTLY CONFIRMED" if four_ok else "FAILED"),
        assumption="Variables accept JSON values of ≥ 4 kB (SPEC §4.4: host report ≤ 4 kB; the "
        "story also asks for 16 and 64 kB).",
        what_was_run="""
Temporary server. JSON objects whose encoding is exactly 4096, 16384 and 65536 bytes (compact) are
written with `Variable.set`, with `client.create_variable` and with a raw HTTP POST, and read back.
The limit is bracketed with raw POSTs at 4990 to 5001 bytes. Four sample Release 1 host reports
are measured and written.
""",
        calls="""
```python
from prefect.variables import Variable

Variable.set("torca_host_<name>", report_dict, overwrite=True)  # sync; JSON value
report = Variable.get("torca_host_<name>")  # -> dict, or None
# Before writing: len(json.dumps(report, separators=(",", ":")).encode()) <= 5000
# (prefect.types.MAX_VARIABLE_VALUE_LENGTH); a larger value raises pydantic ValidationError
# in the client, and the server answers 422.
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=None
        if ok
        else "4 kB fits, 16 kB and 64 kB do not (limit: 5000 bytes of compact JSON). "
        "The host report "
        "is checked against the limit before every write: optional fields (guard and runner "
        "`detail` strings) are trimmed first; only if that is not enough, the report is split "
        "into two variables (`torca_host_<name>` and `torca_host_<name>_2`). A realistic "
        "Release 1 report needs neither (see the table)."
        if four_ok
        else "Trim optional host-report fields to fit; if that is not enough, split the report "
        "into two variables.",
    )
    if ok:
        print("CONFIRMED")
    else:
        biggest = max((size for size, _ in reports.values()), default=0)
        print(
            "FAILED: "
            + one_line(
                f"4 kB {'accepted' if four_ok else 'refused'}; 16 kB and 64 kB refused; limit is "
                f"5000 bytes of compact JSON; largest sample host report {biggest} bytes "
                f"({'fits' if reports_fit else 'does not fit'})"
            )
        )


if __name__ == "__main__":
    main()
