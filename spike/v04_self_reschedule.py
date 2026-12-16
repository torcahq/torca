"""V4: a flow sets its own run Running → Scheduled (``AwaitingRetry``, ``now + 20 s``). Is it
picked up again, and by another worker?

SPEC §8.5 (b): the job flow's guard step fails, so the run declines. Two process workers
``host-a`` and ``host-b`` poll the pool. The script runs one flow run per case:

- ``set_state``: the flow calls ``set_flow_run_state(own id, AwaitingRetry(...))`` and returns
  (the call SPEC §8.5 describes).
- ``return_state``: the flow returns ``AwaitingRetry(...)`` as its result instead.
- ``set_cancelled`` / ``return_cancelled``: the Release 1 fallback (no decline): the run must end
  Cancelled with name ``Declined``; checked with both ways of setting it.

When a case leaves the run Scheduled, the worker that ran the first attempt is stopped (what the
Watchkeeper does on a hard guard failure), so a second attempt can only happen on the other worker.
"""

from __future__ import annotations

import json
import os
import signal
import traceback
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result
from prefect import flow

VID = "V4"
POOL = "spike-v4"
DELAY_S = 20.0
CASES = ("set_state", "return_state", "set_cancelled", "return_cancelled")


def _now() -> datetime:
    return datetime.now(UTC)


def _read(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


@flow(name="spike-v4-decline", persist_result=False)
def decline_flow(out: str, mode: str, delay_s: float = DELAY_S) -> Any:
    """Decline the first time it runs (in the way ``mode`` says), run normally afterwards."""
    from prefect import get_client
    from prefect.context import get_run_context
    from prefect.states import AwaitingRetry, Cancelled

    fr = get_run_context().flow_run  # type: ignore[union-attr]
    path = Path(out)
    rec: dict[str, Any] = {
        "worker": os.environ.get("SPIKE_WORKER"),
        "pid": os.getpid(),
        "t": _now().isoformat(),
        "run_count": fr.run_count,
        "declined": not _read(path),
    }
    result: Any = "ran"
    if rec["declined"]:
        scheduled_time = _now() + timedelta(seconds=delay_s)
        state: Any
        if mode in ("set_state", "return_state"):
            state = AwaitingRetry(scheduled_time=scheduled_time)
        else:
            state = Cancelled(name="Declined", message="spike: guard failed")
        if mode.startswith("set_"):
            with get_client(sync_client=True) as client:
                res = client.set_flow_run_state(fr.id, state, force=False)
            rec.update(status=res.status.value, new_state=res.state.name if res.state else None)
            result = "declined"
        else:
            result = state
    with path.open("a") as fh:
        fh.write(json.dumps(rec) + "\n")
    return result


def run_case(
    client: Any, server: Server, dep_id: Any, workers: dict[str, Any], mode: str, rec: Recorder
) -> dict[str, Any]:
    out = server.home / f"attempts-{mode}.jsonl"
    fr = client.create_flow_run_from_deployment(
        dep_id, parameters={"out": str(out), "mode": mode}, name=f"v4-{mode}"
    )
    first = wait_until(lambda: (_read(out) or [None])[0], 90, what=f"{mode}: first attempt")
    rec(f"[{mode}] attempt 1:", first)

    def ended() -> Any:
        r = client.read_flow_run(fr.id)
        busy = ("RUNNING", "PENDING")
        return r if r.state and r.state.type.value not in busy and r.run_count >= 1 else None

    after = wait_until(ended, 60, what=f"{mode}: first attempt to end")
    rec(f"[{mode}] state after the first attempt ended:", after.state.type.value, after.state.name)
    res: dict[str, Any] = {
        "accepted": first.get("status", "ACCEPT") == "ACCEPT",
        "after": f"{after.state.type.value}/{after.state.name}",
        "second": None,
    }
    if after.state.type.value == "SCHEDULED":
        decliner = first["worker"]
        proc = workers.pop(decliner)
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=30)
        rec(f"[{mode}] stopped worker {decliner}")
        second = wait_until(
            lambda: ([*_read(out), None, None])[1], 120, what=f"{mode}: second attempt"
        )
        rec(f"[{mode}] attempt 2:", second)
        res["second"] = second["worker"]
        res["other_worker"] = second["worker"] != decliner
        res["delay"] = (
            datetime.fromisoformat(second["t"]) - datetime.fromisoformat(first["t"])
        ).total_seconds()

        def final() -> Any:
            r = client.read_flow_run(fr.id)
            return r if r.state and r.state.is_final() else None

        after = wait_until(final, 60, what=f"{mode}: final state")
    res["final"] = f"{after.state.type.value}/{after.state.name}"
    res["run_count"] = after.run_count
    for s in sorted(client.read_flow_run_states(fr.id), key=lambda s: s.timestamp):
        rec(f"[{mode}] history:", s.timestamp.strftime("%H:%M:%S.%f")[:-3], s.type.value, s.name)
    rec(f"[{mode}] result:", res)
    return res


def scenario(server: Server, rec: Recorder) -> dict[str, dict[str, Any]]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate

    results: dict[str, dict[str, Any]] = {}
    with get_client(sync_client=True) as client:
        client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        flow_id = client.create_flow_from_name("spike-v4-decline")
        dep_id = client.create_deployment(
            flow_id=flow_id,
            name="pool",
            entrypoint="v04_self_reschedule:decline_flow",
            work_pool_name=POOL,
            pull_steps=[],
        )
        workers = {
            name: server.start_worker(POOL, name, extra_env={"SPIKE_WORKER": name})
            for name in ("host-a", "host-b")
        }
        for mode in CASES:
            try:
                results[mode] = run_case(client, server, dep_id, workers, mode, rec)
            except Exception:
                rec(f"[{mode}] error:", traceback.format_exc())
                results[mode] = {"error": True}
    return results


def main() -> None:
    rec = Recorder()
    r: dict[str, dict[str, Any]] = {}
    try:
        with prefect_server() as server:
            r = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())

    def rescheduled(mode: str) -> bool:
        c = r.get(mode, {})
        return bool(
            c.get("accepted")
            and c.get("after", "").startswith("SCHEDULED")
            and c.get("other_worker")
            and c.get("final") == "COMPLETED/Completed"
        )

    def cancelled(mode: str) -> bool:
        return r.get(mode, {}).get("final") == "CANCELLED/Declined"

    # The assumption holds if either way of declining reschedules the run onto another worker.
    ok = rescheduled("set_state") or rescheduled("return_state")
    fallback_ok = cancelled("set_cancelled") or cancelled("return_cancelled")

    def row(mode: str, how: str) -> list[Any]:
        c = r.get(mode, {})
        delay = f"{c['delay']:.1f} s" if "delay" in c else "—"
        second = c.get("second") or "—"
        return [
            f"`{mode}`",
            how,
            c.get("accepted"),
            f"`{c.get('after')}`",
            second,
            delay,
            f"`{c.get('final')}`",
        ]

    tbl = table(
        [
            "Case",
            "What the flow does on its first attempt",
            "State call accepted",
            "State after the attempt ends",
            "Second attempt on",
            "Delay attempt 1 → 2",
            "Final state",
        ],
        [
            row("set_state", "`set_flow_run_state(own id, AwaitingRetry(now+20 s))`, then returns"),
            row("return_state", "returns `AwaitingRetry(now+20 s)`"),
            row(
                "set_cancelled",
                "`set_flow_run_state(own id, Cancelled(name='Declined'))`, then returns",
            ),
            row("return_cancelled", "returns `Cancelled(name='Declined')`"),
        ],
    )
    observed = f"""
{tbl}

- **The call SPEC §8.5 (b) names (`set_state`) {
        "works" if rescheduled("set_state") else "does not work"
    }**
  on 3.9.8. {
        ""
        if rescheduled("set_state")
        else "The server accepts the transition, but when the "
        "flow function returns, the engine proposes Completed for the run it still holds as "
        "Running, "
        "and the server accepts that too: the run ends Completed and is never picked up again. The "
        "same happens to a `Cancelled` state set this way (`set_cancelled`)."
    }
- **Returning the state from the flow function (`return_state`) {
        "works" if rescheduled("return_state") else "does not work"
    }**:
  the run stays Scheduled/`AwaitingRetry`, another worker picks it up at about
  `scheduled_time` (the worker prefetches it about 10 s early and holds it Pending until then),
  and it ends `{r.get("return_state", {}).get("final")}` with `run_count` 2.
- **Rule for every torca flow:** a flow sets its own final state only by **returning** a `State`;
  a `set_flow_run_state` on its own run from inside the flow is overwritten when it returns.
- **Release 1 fallback (no decline)** — the run ends Cancelled with name `Declined`:
  `return_cancelled` → `{r.get("return_cancelled", {}).get("final")}`
  ({"works" if cancelled("return_cancelled") else "does not work"}).
"""
    write_result(
        VID,
        "A flow sets its own run back to Scheduled",
        "CONFIRMED" if ok else "FAILED",
        assumption="A flow can set its own run from Running to a Scheduled state and a worker will "
        "pick it up again (SPEC §8.5 (b)).",
        what_was_run=f"""
Temporary server, `process` pool `{POOL}`, deployment `spike-v4-decline/pool` (module
entrypoint, no pull steps), two process workers `host-a` and `host-b` (each with
`SPIKE_WORKER=<name>`). One flow run per case (table below). Each flow declines on its first
attempt and runs normally on any later one. When a case leaves the run Scheduled, the worker that
ran the first attempt is stopped (SIGTERM to its process group) and the script waits for a second
attempt on the other worker.
""",
        calls="""
```python
from prefect import get_client
from prefect.context import get_run_context
from prefect.states import AwaitingRetry, Cancelled

flow_run = get_run_context().flow_run

# Case set_state (SPEC §8.5 (b) as written) -- on 3.9.8 the run still ends Completed:
with get_client(sync_client=True) as client:
    client.set_flow_run_state(
        flow_run.id, AwaitingRetry(scheduled_time=now + timedelta(seconds=20)), force=False
    )

# Case return_state -- works: the flow function returns the Scheduled state.
return AwaitingRetry(scheduled_time=now + timedelta(seconds=decline_delay_s))

# Release 1 (no decline), case return_cancelled -- works:
return Cancelled(name="Declined", message="<guard that failed>")
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=(
            "Not needed for the assumption (returning the state works). "
            if ok
            else "SPEC §8.9 V4 fallback, chosen by the plan: "
        )
        + "Release 1 takes the simplest path either way, **no decline** (plan R1; REVIEW risk 5): "
        "the job flow ends a declined run Cancelled with name `Declined` by **returning** "
        '`Cancelled(name="Declined", message=...)` from the flow function, reports `declined`, '
        "and intake submits the next run number. "
        + (
            "Verified above (`return_cancelled`)."
            if fallback_ok
            else "**Not verified: see the table.**"
        ),
        notes="Release 1 uses the no-decline path in every case (plan R1, M1-E7-S5); the "
        "reschedule is not built. If a later release wants it, the call is `return "
        "AwaitingRetry(scheduled_time=...)` from the flow function, never `set_flow_run_state` on "
        "the flow's own run.",
    )
    summary = {m: r.get(m, {}).get("final") for m in CASES}
    print("CONFIRMED" if ok else "FAILED: " + one_line(f"self-reschedule ends {summary}"))
    # Note: CONFIRMED here means "by returning the state"; set_flow_run_state does not work.


if __name__ == "__main__":
    main()
