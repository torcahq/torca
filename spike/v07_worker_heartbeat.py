"""V7: does the worker list API expose ``last_heartbeat_time`` and status per worker? What is the
heartbeat interval, and how long after a SIGKILL does the worker show OFFLINE?

Heartbeat and foreman settings stay at their 3.9.8 defaults, so the timings are the real ones.
"""

from __future__ import annotations

import itertools
import os
import signal
import time
import traceback
from datetime import UTC, datetime
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result

VID = "V7"
POOL = "spike-v7"
WORKER = "host-a"


def scenario(server: Server, rec: Recorder) -> dict[str, Any]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate

    facts: dict[str, Any] = {}
    with get_client(sync_client=True) as client:
        client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        proc = server.start_worker(POOL, WORKER)

        def worker() -> Any:
            ws = [w for w in client.read_workers_for_work_pool(POOL) if w.name == WORKER]
            return ws[0] if ws else None

        w = wait_until(
            lambda: (lambda x: x if x and x.status.value == "ONLINE" else None)(worker()),
            90,
            what="worker ONLINE",
        )
        dump = w.model_dump(mode="json")
        rec("worker record fields:", sorted(dump))
        rec(
            "worker record:",
            {
                k: dump[k]
                for k in ("name", "status", "last_heartbeat_time", "heartbeat_interval_seconds")
            },
        )
        facts["fields"] = sorted(dump)
        facts["has_fields"] = bool(w.last_heartbeat_time) and w.status is not None
        facts["reported_interval"] = w.heartbeat_interval_seconds
        pool = client.read_work_pool(POOL)
        rec("pool status while the worker is online:", pool.status.value if pool.status else None)
        facts["pool_online"] = pool.status.value if pool.status else None

        # Measure the heartbeat interval: wait for two changes of last_heartbeat_time.
        beats: list[datetime] = [w.last_heartbeat_time]
        deadline = time.monotonic() + 80
        while len(beats) < 3 and time.monotonic() < deadline:
            cur = worker().last_heartbeat_time
            if cur != beats[-1]:
                beats.append(cur)
                rec("heartbeat at", cur.isoformat())
            time.sleep(0.5)
        gaps = [(b - a).total_seconds() for a, b in itertools.pairwise(beats[1:])]
        facts["measured_interval"] = round(gaps[0], 1) if gaps else None
        rec("measured heartbeat interval:", facts["measured_interval"])

        # SIGKILL the whole worker process group and time the switch to OFFLINE.
        last_beat = worker().last_heartbeat_time
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
        t_kill = datetime.now(UTC)
        rec("SIGKILL worker at", t_kill.isoformat(), "| last heartbeat", last_beat.isoformat())

        def offline() -> Any:
            x = worker()
            return x if x and x.status.value == "OFFLINE" else None

        off = wait_until(offline, 200, interval=1.0, what="worker OFFLINE")
        t_off = datetime.now(UTC)
        pool = client.read_work_pool(POOL)
        facts["kill_to_offline"] = round((t_off - t_kill).total_seconds(), 1)
        facts["beat_to_offline"] = round((t_off - last_beat).total_seconds(), 1)
        facts["pool_after"] = pool.status.value if pool.status else None
        rec(
            "OFFLINE seen at",
            t_off.isoformat(),
            "| record:",
            off.status.value,
            off.last_heartbeat_time.isoformat(),
        )
        rec("pool status after the only worker went OFFLINE:", facts["pool_after"])
    rec("facts:", facts)
    return facts


def main() -> None:
    rec = Recorder()
    facts: dict[str, Any] = {}
    try:
        with prefect_server() as server:
            facts = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())
    ok = bool(facts.get("has_fields")) and facts.get("kill_to_offline") is not None
    tbl = table(
        ["Measure", "Value"],
        [
            ["Worker record exposes `status` and `last_heartbeat_time`", facts.get("has_fields")],
            ["`heartbeat_interval_seconds` on the worker record", facts.get("reported_interval")],
            ["Measured heartbeat interval (s)", facts.get("measured_interval")],
            ["SIGKILL → status OFFLINE (s)", f"**{facts.get('kill_to_offline')}**"],
            ["Last heartbeat → OFFLINE seen (s)", facts.get("beat_to_offline")],
            [
                "Pool status: one worker ONLINE / after it went OFFLINE",
                f"{facts.get('pool_online')} / {facts.get('pool_after')}",
            ],
        ],
    )
    observed = f"""
{tbl}

Fields of a worker record (`read_workers_for_work_pool`): `{", ".join(facts.get("fields", []))}`.

The server's foreman service marks a worker OFFLINE when its last heartbeat is older than
`heartbeat_interval_seconds * 3` (`PREFECT_SERVER_SERVICES_FOREMAN_INACTIVITY_HEARTBEAT_MULTIPLE`)
and checks on a loop (`PREFECT_SERVER_SERVICES_FOREMAN_LOOP_SECONDS`), so with defaults OFFLINE
comes 90 s to about 2 minutes after the last heartbeat. A worker killed with SIGKILL stays ONLINE
until then. The reconciler's `lease_timeout_s` must be larger than this, and it should read
`last_heartbeat_time` itself rather than wait for the status.
"""
    write_result(
        VID,
        "Worker heartbeat and status in the worker list",
        "CONFIRMED" if ok else "FAILED",
        assumption="The worker list API exposes `last_heartbeat_time` and status per worker "
        "(SPEC §8.5 liveness).",
        what_was_run=f"""
Temporary server, `process` pool `{POOL}`, one worker `{WORKER}` with the default heartbeat.
The worker list is polled every 0.5 s until two heartbeats have been seen, then the worker's
process group gets SIGKILL and the list is polled every second until the worker is OFFLINE.
""",
        calls="""
```python
from prefect import get_client

with get_client(sync_client=True) as client:
    workers = client.read_workers_for_work_pool("torca")
    for w in workers:
        w.name, w.status.value, w.last_heartbeat_time, w.heartbeat_interval_seconds
        # status: "ONLINE" | "OFFLINE"; last_heartbeat_time: aware datetime (UTC)
    client.read_work_pool("torca").status  # READY | NOT_READY | PAUSED
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=None if ok else "Rely on the host report `ts` alone.",
    )
    if ok:
        print("CONFIRMED")
    else:
        print("FAILED: " + one_line(str(facts or (rec.lines[-1] if rec.lines else "no output"))))


if __name__ == "__main__":
    main()
