"""V11: does the process worker report Crashed when the flow-run subprocess is killed?

Case A: SIGKILL only the flow-run subprocess (the worker lives on). Case B: SIGKILL the whole
worker (its process group and the flow-run subprocess at once, as when a host dies). The final
run state and the time to reach it are recorded for each case.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result
from prefect import flow

VID = "V11"
POOL = "spike-v11"
OBSERVE_B_S = 120


@flow(name="spike-v11-hang", persist_result=False)
def hang(out: str) -> None:
    Path(out).write_text(
        json.dumps({"pid": os.getpid(), "pgid": os.getpgid(0), "ppid": os.getppid()})
    )
    time.sleep(600)


def scenario(server: Server, rec: Recorder) -> dict[str, Any]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate

    facts: dict[str, Any] = {}
    with get_client(sync_client=True) as client:
        client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        flow_id = client.create_flow_from_name("spike-v11-hang")
        dep_id = client.create_deployment(
            flow_id=flow_id,
            name="pool",
            entrypoint="v11_crash_report:hang",
            work_pool_name=POOL,
            pull_steps=[],
        )

        def start_run(label: str) -> tuple[Any, dict[str, Any]]:
            out = server.home / f"pid-{label}.json"
            fr = client.create_flow_run_from_deployment(
                dep_id, parameters={"out": str(out)}, name=f"v11-{label}"
            )
            info = wait_until(
                lambda: out.exists() and out.read_text() and json.loads(out.read_text()),
                90,
                what=f"{label}: flow started",
            )
            wait_until(
                lambda: client.read_flow_run(fr.id).state.is_running(), 30, what=f"{label}: Running"
            )
            return fr, info

        def history(fr: Any, label: str) -> None:
            for s in sorted(client.read_flow_run_states(fr.id), key=lambda s: s.timestamp):
                rec(
                    f"[{label}] history:",
                    s.timestamp.strftime("%H:%M:%S.%f")[:-3],
                    s.type.value,
                    s.name,
                    one_line(s.message or "", 160),
                )

        # Case A: kill only the flow-run subprocess.
        w1 = server.start_worker(POOL, "host-a")
        fr, info = start_run("A")
        rec("[A] flow-run process:", info, "| worker pid/pgid:", w1.pid, os.getpgid(w1.pid))
        facts["flow_in_worker_group"] = info["pgid"] == os.getpgid(w1.pid)
        facts["flow_parent_is_worker"] = info["ppid"] == w1.pid
        t0 = time.monotonic()
        os.kill(info["pid"], signal.SIGKILL)
        rec("[A] SIGKILL flow-run process", info["pid"])

        def final_a() -> Any:
            r = client.read_flow_run(fr.id)
            return r if r.state and r.state.is_final() else None

        try:
            done = wait_until(final_a, 90, what="A: final state")
            facts["A_state"] = f"{done.state.type.value}/{done.state.name}"
            facts["A_seconds"] = round(time.monotonic() - t0, 1)
        except TimeoutError:
            r = client.read_flow_run(fr.id)
            facts["A_state"] = f"{r.state.type.value}/{r.state.name} after 90 s (not final)"
            facts["A_seconds"] = None
        rec("[A] result:", facts["A_state"], "after", facts["A_seconds"], "s")
        history(fr, "A")

        # Case B: kill the whole worker (process group + the flow-run process).
        fr, info = start_run("B")
        rec("[B] flow-run process:", info)
        t_kill = datetime.now(UTC)
        os.killpg(w1.pid, signal.SIGKILL)
        with contextlib.suppress(ProcessLookupError):
            os.kill(info["pid"], signal.SIGKILL)
        w1.wait(timeout=10)
        rec("[B] SIGKILL worker group and flow-run process at", t_kill.isoformat())
        seen: list[str] = []
        t0 = time.monotonic()
        while time.monotonic() - t0 < OBSERVE_B_S:
            r = client.read_flow_run(fr.id)
            name = f"{r.state.type.value}/{r.state.name}"
            if not seen or seen[-1] != name:
                seen.append(name)
                rec(f"[B] +{time.monotonic() - t0:.0f} s: {name}")
            if r.state.is_final():
                facts["B_seconds"] = round(time.monotonic() - t0, 1)
                break
            time.sleep(1)
        facts["B_state"] = seen[-1]
        facts["B_observed_s"] = OBSERVE_B_S
        workers = {w.name: w.status.value for w in client.read_workers_for_work_pool(POOL)}
        rec(f"[B] after {OBSERVE_B_S} s: run {seen[-1]}; workers {workers}")
        history(fr, "B")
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
    a_ok = str(facts.get("A_state", "")).startswith("CRASHED")
    b_ok = str(facts.get("B_state", "")).startswith("CRASHED")
    ok = a_ok
    tbl = table(
        ["Case", "Final state", "Time after SIGKILL"],
        [
            [
                "A: SIGKILL the flow-run subprocess only",
                f"`{facts.get('A_state')}`",
                f"{facts.get('A_seconds')} s",
            ],
            [
                "B: SIGKILL the whole worker (group + flow-run process)",
                f"`{facts.get('B_state')}`",
                f"{facts.get('B_seconds')} s"
                if facts.get("B_seconds")
                else f"not final after {facts.get('B_observed_s')} s",
            ],
        ],
    )
    observed = f"""
{tbl}

- The flow-run subprocess is {"" if facts.get("flow_parent_is_worker") else "**not** "}a direct
  child of the worker process and is {"" if facts.get("flow_in_worker_group") else "**not** "}in
  the worker's process group.
- Case A {"is reported Crashed by the worker" if a_ok else "is **not** reported Crashed"}.
- Case B {
        "is reported Crashed"
        if b_ok
        else "stays as it was: nobody is left to report the "
        "crash, so the run stays Running until torca's reconciler acts (lease check on the worker "
        "heartbeat and the host report, SPEC §9.2; plan M1-E7-S7 repair (a)). This is expected and "
        "is not what V11's fallback is for"
    }.
"""
    fallback = (
        None
        if ok
        else "The reconciler marks a Running run Crashed when its live host's report has not "
        "listed it for more than 2 intervals (plan M1-E7-S7 repair (b))."
    )
    notes = (
        "Case B (host lost) is covered by the reconciler's lease repair (a) in every case: a run "
        "whose host has a stale worker heartbeat **and** a stale host report `ts` is forced to "
        "Crashed. V11's fallback (repair (b)) is only for case A and is "
        + ("not needed." if ok else "needed.")
    )
    write_result(
        VID,
        "Crash reporting when the flow-run process is killed",
        "CONFIRMED" if ok else "FAILED",
        assumption="The process worker reports Crashed when the flow-run subprocess is killed "
        "(SPEC §8.9 V11).",
        what_was_run=f"""
Temporary server, `process` pool `{POOL}`, deployment `spike-v11-hang/pool` whose flow writes
its pid and sleeps 600 s, one worker `host-a` (default settings). Case A: SIGKILL the flow-run
process; wait up to 90 s for a final state. Case B: a new run on the same worker; SIGKILL the
worker's process group and the flow-run process; observe the run for {OBSERVE_B_S} s.
""",
        calls="""
```python
from prefect import get_client

with get_client(sync_client=True) as client:
    run = client.read_flow_run(run_id)
    run.state.type.value, run.state.name  # e.g. "CRASHED", "Crashed"
    client.read_flow_run_states(run_id)  # full history with timestamps and messages
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=fallback,
        notes=notes,
    )
    if ok:
        print("CONFIRMED")
    else:
        print("FAILED: " + one_line(str(facts or (rec.lines[-1] if rec.lines else "no output"))))


if __name__ == "__main__":
    main()
