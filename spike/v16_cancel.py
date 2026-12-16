"""V16: cancelling a Running run. Which signal reaches the flow-run process, how long before
SIGKILL, and does a ``finally`` block have time to kill a child process group and submit a report
run?

The flow starts a child ``sleep 600`` in its own session (standing in for the agent's process
group), records events with wall-clock times in a file, and wraps the SIGTERM/SIGINT handlers it
finds so the arriving signal is recorded before the original handler runs.

- Case ``report``: the ``finally`` block kills the child's process group and submits a report run
  (``run_deployment`` with an idempotency key, ``timeout=0``).
- Case ``catch``: like ``report``, but the flow catches ``TerminationSignal`` and returns
  ``Cancelled(...)`` instead of letting the signal end the run.
- Case ``slow``: the ``finally`` block does not kill the child; it writes a tick every 0.25 s until
  the process is killed, which measures the grace before SIGKILL, and shows whether anything else
  kills the child group.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result
from prefect import flow

VID = "V16"
POOL = "spike-v16"


def _event(out: str, **kw: Any) -> None:
    with Path(out).open("a") as fh:
        fh.write(json.dumps({"t": time.time(), **kw}) + "\n")
        fh.flush()


def _read(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


@flow(name="spike-v16-report", persist_result=False)
def report_sink(job: str, out: str) -> str:
    _event(out, event="report_ran", job=job)
    return job


@flow(name="spike-v16-cancellable", persist_result=False)
def cancellable(out: str, mode: str) -> Any:
    from prefect.context import get_run_context
    from prefect.exceptions import TerminationSignal
    from prefect.states import Cancelled

    run_id = str(get_run_context().flow_run.id)  # type: ignore[union-attr]
    for signum in (signal.SIGTERM, signal.SIGINT):
        prev = signal.getsignal(signum)

        def handler(sig: int, frame: Any, prev: Any = prev) -> None:
            _event(
                out,
                event="signal",
                signal=signal.Signals(sig).name,
                prev=getattr(prev, "__qualname__", str(prev)),
            )
            if callable(prev):
                prev(sig, frame)
            elif prev == signal.SIG_DFL:
                signal.signal(sig, signal.SIG_DFL)
                os.kill(os.getpid(), sig)

        with contextlib.suppress(ValueError):  # only possible in the main thread
            signal.signal(signum, handler)
    child = subprocess.Popen(["sleep", "600"], start_new_session=True)
    _event(
        out,
        event="started",
        pid=os.getpid(),
        pgid=os.getpgid(0),
        child=child.pid,
        child_pgid=os.getpgid(child.pid),
        main_thread=True,
    )
    try:
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            time.sleep(0.2)
    except BaseException as exc:
        _event(
            out,
            event="exception",
            type=f"{type(exc).__module__}.{type(exc).__qualname__}",
            msg=one_line(str(exc), 200),
        )
        if not (mode == "catch" and isinstance(exc, TerminationSignal)):
            raise
    finally:
        _event(out, event="finally_enter")
        if mode in ("report", "catch"):
            with contextlib.suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            _event(out, event="child_group_killed")
            from prefect.deployments import run_deployment

            r = run_deployment(
                name="spike-v16-report/pool",
                parameters={"job": run_id, "out": out},
                idempotency_key=f"report:{run_id}",
                timeout=0,
                as_subflow=False,
            )
            _event(out, event="report_submitted", report_run=str(r.id))
        else:
            while True:
                _event(out, event="tick")
                time.sleep(0.25)
    # Only reached in case ``catch`` after the termination signal was swallowed.
    _event(out, event="return_cancelled")
    return Cancelled(message="cancelled (spike)")


def run_case(
    client: Any, server: Server, dep_id: Any, mode: str, rec: Recorder, children: list[int]
) -> dict[str, Any]:
    from prefect.states import Cancelling

    out = server.home / f"events-{mode}.jsonl"
    fr = client.create_flow_run_from_deployment(
        dep_id, parameters={"out": str(out), "mode": mode}, name=f"v16-{mode}"
    )
    started = wait_until(
        lambda: next((e for e in _read(out) if e["event"] == "started"), None),
        90,
        what=f"{mode}: started",
    )
    children.append(started["child"])
    wait_until(lambda: client.read_flow_run(fr.id).state.is_running(), 30, what="Running")
    time.sleep(1)
    rec(f"[{mode}] started:", started)
    t_cancel = time.time()
    res = client.set_flow_run_state(fr.id, Cancelling(), force=False)
    rec(f"[{mode}] set Cancelling:", res.status.value)

    def final() -> Any:
        r = client.read_flow_run(fr.id)
        return r if r.state and r.state.is_final() else None

    done = wait_until(final, 150, what=f"{mode}: final state")
    t_final = time.time()
    time.sleep(2)
    events = _read(out)
    for e in events:
        if e["event"] != "tick":
            rec(f"[{mode}] +{e['t'] - t_cancel:6.2f} s", {k: v for k, v in e.items() if k != "t"})
    ticks = [e["t"] for e in events if e["event"] == "tick"]
    if ticks:
        rec(
            f"[{mode}] ticks: {len(ticks)}, first +{ticks[0] - t_cancel:.2f} s, "
            f"last +{ticks[-1] - t_cancel:.2f} s"
        )
    flow_alive = _alive(started["pid"])
    child_alive = _alive(started["child"])
    rec(
        f"[{mode}] final {done.state.type.value}/{done.state.name} at +{t_final - t_cancel:.1f} s; "
        f"flow process alive: {flow_alive}; child alive: {child_alive}"
    )
    for s in sorted(client.read_flow_run_states(fr.id), key=lambda s: s.timestamp):
        rec(
            f"[{mode}] history:",
            s.timestamp.strftime("%H:%M:%S.%f")[:-3],
            s.type.value,
            s.name,
            one_line(s.message or "", 140),
        )

    def first(name: str) -> float | None:
        e = next((e for e in events if e["event"] == name), None)
        return round(e["t"] - t_cancel, 2) if e else None

    sig = next((e for e in events if e["event"] == "signal"), None)
    exc = next((e for e in events if e["event"] == "exception"), None)
    report_run = next((e["report_run"] for e in events if e["event"] == "report_submitted"), None)
    report_state = None
    if report_run:

        def report_final() -> Any:
            r = client.read_flow_run(report_run)
            return r if r.state and r.state.is_final() else None

        with contextlib.suppress(TimeoutError):
            rr = wait_until(report_final, 60, what="report run")
            report_state = f"{rr.state.type.value}/{rr.state.name}"
        rec(f"[{mode}] report run {report_run[:8]}: {report_state}")
    return {
        "final": f"{done.state.type.value}/{done.state.name}",
        "final_s": round(t_final - t_cancel, 1),
        "signal": sig["signal"] if sig else None,
        "signal_s": first("signal"),
        "signal_handler": sig["prev"] if sig else None,
        "exception": exc["type"] if exc else None,
        "finally_s": first("finally_enter"),
        "child_killed_s": first("child_group_killed"),
        "report_submitted_s": first("report_submitted"),
        "report_state": report_state,
        "last_tick_s": round(ticks[-1] - t_cancel, 2) if ticks else None,
        "grace_s": round(ticks[-1] - (sig["t"] if sig else t_cancel), 1) if ticks else None,
        "child_alive_after": child_alive,
        "flow_alive_after": flow_alive,
    }


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    with contextlib.suppress(OSError):
        if Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z":
            return False
    return True


def scenario(server: Server, rec: Recorder) -> dict[str, dict[str, Any]]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate

    results: dict[str, dict[str, Any]] = {}
    children: list[int] = []
    try:
        with get_client(sync_client=True) as client:
            client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
            ids = {}
            for name, fn in (
                ("spike-v16-cancellable", "cancellable"),
                ("spike-v16-report", "report_sink"),
            ):
                flow_id = client.create_flow_from_name(name)
                ids[fn] = client.create_deployment(
                    flow_id=flow_id,
                    name="pool",
                    entrypoint=f"v16_cancel:{fn}",
                    work_pool_name=POOL,
                    pull_steps=[],
                )
            server.start_worker(POOL, "host-a")
            for mode in ("report", "catch", "slow"):
                try:
                    results[mode] = run_case(
                        client, server, ids["cancellable"], mode, rec, children
                    )
                except Exception:
                    rec(f"[{mode}] error:", traceback.format_exc())
                rec(f"[{mode}] result:", results.get(mode))
    finally:
        for pid in children:  # never leave a `sleep 600` behind
            with contextlib.suppress(OSError):
                os.killpg(pid, signal.SIGKILL)
    return results


def main() -> None:
    rec = Recorder()
    r: dict[str, dict[str, Any]] = {}
    try:
        with prefect_server() as server:
            r = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())
    rep, catch, slow = r.get("report", {}), r.get("catch", {}), r.get("slow", {})
    finally_ok = bool(
        rep.get("child_killed_s") is not None
        and rep.get("report_submitted_s") is not None
        and not rep.get("child_alive_after")
    )
    ok = finally_ok and str(rep.get("report_state", "")).startswith("COMPLETED")
    cases = (rep, catch, slow)

    def cell(d: dict[str, Any], k: str, unit: str = "") -> str:
        v = d.get(k)
        return "—" if v is None else f"{v}{unit}"

    def row(label: str, k: str, unit: str = "") -> list[str]:
        return [label, *(cell(d, k, unit) for d in cases)]

    rows = [
        row("Final run state", "final"),
        row("Cancelling → final state", "final_s", " s"),
        row("Signal that reached the flow-run process", "signal"),
        row("Cancelling → signal", "signal_s", " s"),
        row("Handler installed for it by Prefect", "signal_handler"),
        row("Exception seen by the flow body", "exception"),
        row("Cancelling → `finally` entered", "finally_s", " s"),
        row("Cancelling → child group killed by `finally`", "child_killed_s", " s"),
        row("Cancelling → report run submitted from `finally`", "report_submitted_s", " s"),
        row("Report run final state", "report_state"),
        row("Last tick of the `finally` loop (→ SIGKILL)", "last_tick_s", " s"),
        row("**Grace from signal to SIGKILL**", "grace_s", " s"),
        row("Child (own session) still alive afterwards", "child_alive_after"),
    ]
    tbl = table(["Measure", "Case `report`", "Case `catch`", "Case `slow`"], rows)
    finals = {
        name: d.get("final") for name, d in zip(("report", "catch", "slow"), cases, strict=True)
    }
    observed = f"""
{tbl}

- The worker sends **SIGTERM** to the flow-run process within about 0.1 s of `Cancelling`.
  Prefect's own handler turns it into `prefect.exceptions.TerminationSignal` (a
  `BaseException`) in the flow body, so `except Exception` does not see it but `finally` runs.
- {
        "A `finally` block **has time** to kill the child process group and submit a report run."
        if finally_ok
        else "The `finally` block did **not** manage to kill the child group and submit "
        "a report run: see the table."
    } The worker sends SIGKILL about {cell(slow, "grace_s", " s")} after SIGTERM if the process
  is still alive (case `slow`).
- **The final state depends on how fast the flow exits** ({finals}): when the flow lets the
  signal end the run quickly, the engine reports `Crashed` ("Execution was aborted by a
  termination signal") before the worker writes `Cancelled`; when the process is still alive at
  SIGKILL, the worker writes `Cancelled`. Catching `TerminationSignal` and returning
  `Cancelled(...)` (case `catch`) gives `{catch.get("final")}`.
- A child started in its own session is {"**not** " if slow.get("child_alive_after") else ""}killed
  by the cancellation when the flow does not kill it: {
        "the agent process group survives a cancel unless torca kills it"
        if slow.get("child_alive_after")
        else "it died with the flow"
    }.
"""
    fallback = (
        None
        if ok
        else "The Watchkeeper kills the job's recorded `pgid` when the run turns Cancelling."
    )
    write_result(
        VID,
        "Cancelling a Running run",
        "CONFIRMED" if ok else "FAILED",
        assumption="Cancelling a Running run delivers a signal to the flow-run process with time "
        "before SIGKILL for a `finally` block to kill the agent's process group and submit a "
        "report run (SPEC §8.9 V16).",
        what_was_run=f"""
Temporary server, `process` pool `{POOL}`, deployments `spike-v16-cancellable/pool` and
`spike-v16-report/pool`, one worker `host-a` (default settings). For each case one run is started;
once Running (and its child `sleep 600` started in its own session), the script sets the run to
`Cancelling` the way the UI and `prefect flow-run cancel` do, then reads the event file the flow
wrote and the run's state history.
""",
        calls="""
```python
# Bridge side (`torca ticket cancel`):
from prefect.states import Cancelling

client.set_flow_run_state(run_id, Cancelling(), force=False)

# Job flow side (case `catch`):
from prefect.exceptions import TerminationSignal
from prefect.states import Cancelled

cancelled = False
try:
    ...  # agent child started with start_new_session=True; pgid recorded in meta.json
except TerminationSignal:  # a BaseException: SIGTERM from the worker
    cancelled = True
finally:
    os.killpg(agent_pgid, signal.SIGKILL)  # or SIGTERM, short wait, SIGKILL
    run_deployment(
        name="report/control",
        parameters={...},
        idempotency_key=f"report:{job_key}",
        timeout=0,
        as_subflow=False,
    )
if cancelled:
    return Cancelled(message="cancelled")  # outcome `cancelled`
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=fallback,
        notes="Even when the `finally` path works, keep the Watchkeeper's orphan kill of "
        "recorded `pgid`s at start (SPEC §8.5): a SIGKILL of the flow-run process skips `finally`.",
    )
    if ok:
        print("CONFIRMED")
    else:
        print("FAILED: " + one_line(str(r or (rec.lines[-1] if rec.lines else "no output"))))


if __name__ == "__main__":
    sys.exit(main())
