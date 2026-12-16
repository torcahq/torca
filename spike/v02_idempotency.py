"""V2 (terminal-run case): a second ``run_deployment`` with the same ``idempotency_key`` after the
first run is Completed, and after it is Failed. Does it return the existing run?

The non-terminal case (second call while the first run is Scheduled or Running) is already proven
in production by the agentflow prototype on 3.9.8, so it is not repeated here.

Also answers the reviewer's question: is a replayed report submission (``report:<job_key>``) after
the report run has completed a no-op?
"""

from __future__ import annotations

import json
import time
import traceback
from pathlib import Path
from typing import Any

from _server import Recorder, Server, one_line, prefect_server, table, wait_until, write_result
from prefect import flow

VID = "V2"
POOL = "spike-v2"


@flow(name="spike-v2-job", persist_result=False)
def job(n: int, fail: bool, out: str) -> int:
    """Append one line per execution to ``out``; raise when ``fail`` (→ Failed)."""
    with Path(out).open("a") as fh:
        fh.write(json.dumps({"flow": "job", "n": n}) + "\n")
    if fail:
        raise RuntimeError("spike: job failed on purpose")
    return n


@flow(name="spike-v2-report", persist_result=False)
def report(job_key: str, out: str) -> str:
    with Path(out).open("a") as fh:
        fh.write(json.dumps({"flow": "report", "job_key": job_key}) + "\n")
    return job_key


def submit(name: str, key: str, params: dict[str, Any], queue: str, tags: list[str]) -> Any:
    """The call torca makes (SPEC §8.3), sync form."""
    from prefect.deployments import run_deployment

    return run_deployment(
        name=name,
        parameters=params,
        idempotency_key=key,
        work_queue_name=queue,
        flow_run_name=f"spike:{key}:{params.get('n', 'report')}",
        tags=["torca", f"torca-key:{key}", *tags],
        timeout=0,
        as_subflow=False,
    )


def describe(fr: Any) -> dict[str, Any]:
    return {
        "id": str(fr.id)[:8],
        "name": fr.name,
        "queue": fr.work_queue_name,
        "state": f"{fr.state.type.value}/{fr.state.name}" if fr.state else None,
        "params": {k: v for k, v in fr.parameters.items() if k != "out"},
        "tags": sorted(fr.tags),
        "run_count": fr.run_count,
    }


def scenario(server: Server, rec: Recorder) -> dict[str, bool]:
    from prefect import get_client
    from prefect.client.schemas.actions import WorkPoolCreate
    from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterTags

    out = server.home / "executions.jsonl"
    facts: dict[str, bool] = {}

    def executions() -> list[dict[str, Any]]:
        if not out.exists():
            return []
        return [json.loads(line) for line in out.read_text().splitlines() if line]

    with get_client(sync_client=True) as client:
        client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        for queue in ("route-a", "route-b"):
            client.create_work_queue(name=queue, work_pool_name=POOL)
        for flow_name, fn in (("spike-v2-job", "job"), ("spike-v2-report", "report")):
            flow_id = client.create_flow_from_name(flow_name)
            client.create_deployment(
                flow_id=flow_id,
                name="pool",
                entrypoint=f"v02_idempotency:{fn}",
                work_pool_name=POOL,
                pull_steps=[],
            )
        server.start_worker(POOL, "w1")

        def final(run_id: Any) -> Any:
            fr = client.read_flow_run(run_id)
            return fr if fr.state and fr.state.is_final() else None

        def runs_with_tag(tag: str) -> int:
            return len(
                client.read_flow_runs(
                    flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=[tag]))
                )
            )

        for label, fail in (("completed", False), ("failed", True)):
            key = f"proj:T-{label}:r1"
            first = submit(
                "spike-v2-job/pool",
                key,
                {"n": 1, "fail": fail, "out": str(out)},
                "route-a",
                ["first"],
            )
            done = wait_until(lambda rid=first.id: final(rid), 120, what=f"{label} run")
            rec(f"[{label}] first run final:", describe(done))
            n_exec = len([e for e in executions() if e["flow"] == "job"])
            again = submit(
                "spike-v2-job/pool",
                key,
                {"n": 2, "fail": False, "out": str(out)},
                "route-b",
                ["second"],
            )
            rec(f"[{label}] second call, same key, other queue/params/tags:", describe(again))
            # Give the worker time to run anything new (it polls every 2 s).

            time.sleep(8)
            after = client.read_flow_run(first.id)
            n_exec_after = len([e for e in executions() if e["flow"] == "job"])
            count = runs_with_tag(f"torca-key:{key}")
            rec(
                f"[{label}] runs tagged torca-key:{key}: {count}; executions before/after the "
                f"second call: {n_exec}/{n_exec_after}; first run now: {describe(after)}"
            )
            expected = "COMPLETED" if not fail else "FAILED"
            facts[f"same_run_after_{label}"] = (
                again.id == first.id and done.state.type.value == expected
            )
            facts[f"no_new_run_after_{label}"] = count == 1 and n_exec_after == n_exec
            facts[f"second_call_ignored_after_{label}"] = (
                after.state.type.value == expected
                and after.work_queue_name == "route-a"
                and after.parameters.get("n") == 1
                and "second" not in after.tags
            )

        # Report replay: the job is finished and its report run completed; the report is
        # submitted again with the same key (a Bridge restart replaying a report).
        job_key = "proj:T-completed:r1"
        rkey = f"report:{job_key}"
        r1 = submit(
            "spike-v2-report/pool", rkey, {"job_key": job_key, "out": str(out)}, "route-a", []
        )
        r1_done = wait_until(lambda: final(r1.id), 120, what="report run")
        reports_before = len([e for e in executions() if e["flow"] == "report"])
        r2 = submit(
            "spike-v2-report/pool", rkey, {"job_key": job_key, "out": str(out)}, "route-a", []
        )

        time.sleep(8)
        reports_after = len([e for e in executions() if e["flow"] == "report"])
        rec("[report] first report run:", describe(r1_done))
        rec(
            "[report] replayed submission returned:",
            describe(r2),
            f"| report executions before/after replay: {reports_before}/{reports_after}",
        )
        facts["report_replay_is_noop"] = (
            r2.id == r1.id and reports_before == reports_after == 1 and r1_done.state.is_completed()
        )
    rec("facts:", facts)
    return facts


def main() -> None:
    rec = Recorder()
    facts: dict[str, bool] = {}
    try:
        with prefect_server() as server:
            facts = scenario(server, rec)
    except Exception:
        rec("error:", traceback.format_exc())
    keys = [
        "same_run_after_completed",
        "no_new_run_after_completed",
        "second_call_ignored_after_completed",
        "same_run_after_failed",
        "no_new_run_after_failed",
        "second_call_ignored_after_failed",
        "report_replay_is_noop",
    ]
    ok = bool(facts) and all(facts.get(k) for k in keys)

    def yn(key: str) -> str:
        value = facts.get(key)
        return "unknown" if value is None else ("yes" if value else "**no**")

    tbl = table(
        ["Question", "Completed", "Failed"],
        [
            [
                "Second `run_deployment` with the same key returns the existing run (same id)?",
                yn("same_run_after_completed"),
                yn("same_run_after_failed"),
            ],
            [
                "No new run is created and the flow is not executed again?",
                yn("no_new_run_after_completed"),
                yn("no_new_run_after_failed"),
            ],
            [
                "The existing run is left unchanged (state, queue, parameters, tags of the 2nd "
                "call ignored)?",
                yn("second_call_ignored_after_completed"),
                yn("second_call_ignored_after_failed"),
            ],
        ],
    )
    observed = f"""
{tbl}

**Replayed report after the job's completion:** a second submission of the report deployment
with key `report:<job_key>` after the first report run is Completed returns that run and does not
execute the report flow again: {yn("report_replay_is_noop")}.

`run_deployment` does not raise on a repeated key: it returns the existing flow run whatever its
state. A terminal run (Completed or Failed) keeps its key for as long as the run exists, so **a
key is used up once a run exists**: a retry must use a new key. torca's keys already carry the
run number (`<project>:<item>:r<n>`) and the report key is `report:<job_key>`, so every attempt
has fresh keys and every replay is a no-op.
"""
    write_result(
        VID,
        "Idempotent submission after the run is terminal",
        "CONFIRMED" if ok else "FAILED",
        assumption="`run_deployment(work_queue_name=…, idempotency_key=…)` returns the existing "
        "run on a repeated key (SPEC §8.3, D3). Only the terminal-run case is checked here; the "
        "non-terminal case is proven in production by the agentflow prototype on 3.9.8.",
        what_was_run="""
Temporary server, `process` pool `spike-v2` with queues `route-a` and `route-b`, deployments
`spike-v2-job/pool` and `spike-v2-report/pool` (module entrypoints, no pull steps), one worker.
Each flow appends a line to a file per execution, so re-executions are visible.

1. Key `proj:T-completed:r1`: run to Completed, then `run_deployment` again with the same key but
   another queue, other parameters and other tags; wait 8 s; count runs and executions.
2. Key `proj:T-failed:r1`: the flow raises (Failed), then the same second call.
3. Report: `report:proj:T-completed:r1` runs to Completed, then is submitted again.
""",
        calls="""
```python
from prefect.deployments import run_deployment

run = run_deployment(  # sync call, as torca's prefect_io makes it
    name="spike-v2-job/pool",  # torca: "job/pool"
    parameters={...},
    idempotency_key=job_key,  # report run: f"report:{job_key}"
    work_queue_name=queue,
    flow_run_name=...,
    tags=["torca", f"torca-key:{job_key}", ...],
    timeout=0,
    as_subflow=False,
)
# Repeated key -> the same FlowRun (run.id equal), whatever its state; no exception.

from prefect import get_client
from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterTags

with get_client(sync_client=True) as client:
    client.read_flow_runs(
        flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=[f"torca-key:{job_key}"]))
    )
```
""",
        observed=observed,
        evidence=rec.text,
        fallback=None
        if ok
        else "Before submit, query runs by tag `torca-key:<key>` "
        "(`read_flow_runs(flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=[...])))`) "
        "and reuse an existing run.",
    )
    print(
        "CONFIRMED"
        if ok
        else "FAILED: " + one_line(str(facts or (rec.lines[-1] if rec.lines else "no output")))
    )


if __name__ == "__main__":
    main()
