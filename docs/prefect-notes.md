# Prefect notes

What torca relies on in Prefect, checked against a real server by the M0 spike (`spike/`), and
what torca does where Prefect behaves differently from the design. Later stories set their
constants and client calls from this page; `tests/integration/test_prefect_contract.py`
(M1-E3-S1) keeps it true when Prefect changes.

- **Prefect range:** `prefect>=3.9.8,<3.10` (`pyproject.toml`). Every row below was run on
  **3.9.8** (server and client, SQLite, `process` work pool) on Linux. A new minor version is
  allowed only after the spike and the integration suite pass on it.
- **Full results:** `spike/results/V<n>.md` (verdict, what was run, exact calls, output excerpt).

## Release 1 rows

| Row | Assumption | Verdict | Release 1 decision (fallback chosen) | Story |
|---|---|---|---|---|
| V1 | Module entrypoint `pkg.mod:flow`, no pull steps, on a `process` pool | **Confirmed** | Deployment `job/pool` with `entrypoint="torca.flows.job:job"`, `pull_steps=[]`; no shim directory | M1-E3-S2 |
| V2 | Repeated `idempotency_key` returns the existing run (terminal-run case) | **Confirmed** for Completed and Failed | No pre-submit query. A key is used up once a run exists, so every attempt needs a new key (`…:r<n>`, `report:<job_key>`). **A replayed report after the job's completion is a no-op**: the same report run comes back and the report flow does not run again | M1-E3-S1 |
| V4 | A flow sets its own run back to Scheduled and a worker picks it up again | **Confirmed only by returning the state**; `set_flow_run_state` on the own run is overwritten with Completed | **No decline** (plan's simplest path): the job flow ends a declined run by **returning** `Cancelled(name="Declined")`, reports `declined`, intake submits the next run number | M1-E7-S5 |
| V5 | `update_flow_run(tags=…)` on a running run | **Confirmed** | The job flow adds `torca-host:<name>` to its own run at start | M1-E7-S5 (call in M1-E3-S1) |
| V6 | Variables accept JSON values ≥ 4 kB (story: 4, 16, 64 kB) | **Partly**: 4 kB yes, 16 and 64 kB no; the limit is **5000 bytes of compact JSON** | Host report as one variable; checked against the limit before each write; trim guard and runner `detail` strings first; split into two variables only if still too big. A realistic Release 1 report is 1.2–3.5 kB | M1-E4-S4 (call in M1-E3-S1) |
| V7 | Worker list exposes `last_heartbeat_time` and status | **Confirmed** | Reconciler reads `last_heartbeat_time` itself (not the status) together with the host report `ts` | M1-E7-S7 (call in M1-E3-S1) |
| V11 | Process worker reports Crashed when the flow-run process is killed | **Confirmed** (0.5 s). A killed *worker* leaves its run Running | Repair (b) is **not** built. A lost host is handled by the lease repair (a) | M1-E7-S7 |
| V16 | Cancel: signal, grace before SIGKILL, `finally` clean-up | **Confirmed**: SIGTERM after ~0.1 s, SIGKILL ~30 s later; `finally` kills the agent group and submits the report in < 0.1 s | The job flow catches `TerminationSignal`, kills the agent's process group, submits the report, and **returns** `Cancelled(...)`. The Watchkeeper `pgid` fallback is not needed for cancel (the orphan kill at start stays) | M1-E7-S5, M1-E4-S4 |

## Measured timings (3.9.8 defaults)

| What | Value | Where it matters |
|---|---|---|
| Worker heartbeat interval (`PREFECT_WORKER_HEARTBEAT_SECONDS`) | 30 s (measured 30.0 s) | M1-E7-S7 lease |
| SIGKILL of a worker → its status OFFLINE | 103.7–103.8 s over two runs (3 × 30 s plus the server's foreman loop) | `lease_timeout_s` (300 s) must stay well above it |
| Pool status with no ONLINE worker | `NOT_READY` (`READY` with one) | `torca status` |
| SIGKILL of the flow-run process → run Crashed | 0.5 s (worker sees exit code −9) | M1-E7-S7 |
| SIGKILL of the whole worker → run state | stays Running (observed 120 s) | lease repair (a) |
| `Cancelling` → SIGTERM in the flow-run process | 0.13–0.16 s | M1-E7-S5 |
| SIGTERM → SIGKILL (cancel grace) | 29.8 s (runner's fixed 30 s) | the `finally` budget |
| `finally`: kill agent group + submit report run | < 0.1 s | M1-E7-S5 |
| Reschedule by returning `AwaitingRetry`: requested → observed delay | 20 s → 19.8–20.3 s over two runs (prefetched ~10 s early, held Pending) | not used in Release 1 |

## Exact client calls

All sync, from `prefect_io` (M1-E3-S1) with torca's own `PREFECT_API_URL` and `PREFECT_HOME`.

**V1, deployment (M1-E3-S2):**

```python
flow_id = client.create_flow_from_name("job")  # must equal @flow(name=...)
client.create_deployment(
    flow_id=flow_id,
    name="pool",
    entrypoint="torca.flows.job:job",
    work_pool_name="torca",
    pull_steps=[],
)
```

**V2, submit (M1-E3-S1):**

```python
run = run_deployment(
    name="job/pool",
    parameters={"spec": ...},
    idempotency_key=job_key,
    work_queue_name=queue,
    flow_run_name=...,
    tags=[..., f"torca-key:{job_key}"],
    timeout=0,
    as_subflow=False,
)
# Same key again -> the same FlowRun (same id), whatever its state; parameters, queue, tags and
# name of the repeated call are ignored. Keys are unique per flow.
```

**V4, decline (M1-E7-S5):** inside the job flow, return the state; never set it on the own run.

```python
return Cancelled(name="Declined", message=reason)  # works
# client.set_flow_run_state(own_id, ...) then return -> overwritten with Completed (do not use)
```

**V5, host tag (M1-E7-S5):**

```python
current = client.read_flow_run(run_id)
client.update_flow_run(run_id, tags=sorted({*current.tags, f"torca-host:{host}"}))  # full list
client.read_flow_runs(flow_run_filter=FlowRunFilter(tags=FlowRunFilterTags(all_=[tag])))
```

**V6, host report (M1-E4-S4):**

```python
from prefect.variables import Variable

# len(json.dumps(report, separators=(",", ":")).encode()) must be <= 5000
Variable.set(f"torca_host_{name}", report, overwrite=True)  # name: [a-z0-9_-] only
Variable.get(f"torca_host_{name}")
```

**V7, worker liveness (M1-E7-S7):**

```python
for w in client.read_workers_for_work_pool("torca"):
    w.name, w.status.value, w.last_heartbeat_time, w.heartbeat_interval_seconds
```

**V11, run state (M1-E7-S7):** `client.read_flow_run(run_id).state` and
`client.read_flow_run_states(run_id)`.

**V16, cancel (`torca ticket cancel`; job flow M1-E7-S5):**

```python
client.set_flow_run_state(run_id, Cancelling(), force=False)  # Bridge side

cancelled = False  # job flow side
try:
    ...  # agent in its own session
except TerminationSignal:  # prefect.exceptions; BaseException
    cancelled = True
finally:
    os.killpg(agent_pgid, signal.SIGKILL)
    submit_report(result)  # run_deployment, timeout=0
if cancelled:
    return Cancelled(message="cancelled")
```

## Things later stories must know

- **A flow sets its own final state only by returning a `State`.** A `set_flow_run_state` call
  on the flow's own run is accepted by the server but overwritten when the flow function returns
  (V4). This holds for `Declined`, `Deferred`, `NoChanges` and `TimedOut` in SPEC §8.7.
- **A cancelled run can end `Crashed`.** If the flow lets `TerminationSignal` propagate and exits
  quickly, the engine reports Crashed ("Execution was aborted by a termination signal") before the
  worker writes Cancelled. The job flow must catch it and return `Cancelled`; the reconciler should
  also read a run whose history contains `Cancelling` followed by `Crashed` as cancelled (V16).
- **Not every `Cancelling` is a cancel.** The engine sets its own `Cancelling` ("Flow run was
  cancelled.") on some SIGTERMs, for example when a restarted Watchkeeper kills the processes its
  dead predecessor's worker left (chaos C1). So torca's `cancel_run` starts its state message with
  `[torca cancel]`, and only a history with that mark reads as cancelled; a SIGTERM in the job flow
  is a cancel only if the run's history has it. Anything else is an `infra_failure` (lost run).
- **The flow-run process is in its own process group** (a child of the worker, not in the
  worker's group, V11). Killing the worker's process group does not kill its running flow-run
  processes, so the Watchkeeper cannot rely on a group kill of the worker child; it keeps the
  kill of surviving agent groups from `meta.json` at start (SPEC §8.5). What a SIGTERM to the
  worker does to its running flows is V15 (Release 1.1).
- **The agent's process group survives a cancel** unless the flow kills it (V16, case `slow`).
- **Variable names** may only hold lowercase letters, digits, `-` and `_` (V6).

## The embedded server (`torca.prefect_server`)

`torca.prefect_server` starts, checks and stops a Prefect server that belongs to torca, for the coming `torca up`
(V14 is not measured yet; the external server unit stays the documented set-up until then). It runs
`prefect server start` from torca's own environment as a child in a new session, with:

- `PREFECT_HOME` = `<data dir>/prefect` (SQLite `prefect.db`, `server.log`, `server.pid` in it);
- every inherited `PREFECT_*` variable removed, then torca's own set, so the user's profile or `PREFECT_API_URL`
  never reaches it;
- analytics off, host and port from `--bind` (default `127.0.0.1:4210`) and `PREFECT_UI_API_URL` from
  `[prefect].ui_url` plus `/api` (default `http://<bind>/api`).

Start refuses a busy port and waits up to 60 s for `GET /api/health`. Stop sends SIGTERM to the server's process group,
then SIGKILL after 20 s. A pid file whose process is gone, is not `prefect server start` or has another
`PREFECT_HOME` is removed and that process is never signalled. A bind address that is not loopback logs a warning:
the API has no authentication (V13).

## Not in Release 1

| Row | Why not |
|---|---|
| V3 | Deployment concurrency limit with collision strategy: proven in production by the agentflow prototype on 3.9.8 |
| V8 | Lease-based global concurrency slots: not used; pauses are written under a file lock on the Bridge |
| V9 | Flow-run heartbeat events and proactive automations: Release 2 |
| V10 | Pausing a work pool: not used (scope-`all` pause is enforced by intake and the `pause` guard) |
| V13 | API auth string for remote workers: Release 1 keeps a private bind address, as today |
| V14 | `prefect server start` as an embedded child: no embedded server in Release 1 (external server unit) |
| V15 | Stopping a worker with a running and a pending run: only matters for one worker child per runner (Release 1.1) |
| V17 | Queue names with `@` and many `--work-queue` flags: only for one worker child per runner (Release 1.1) |
| V18 | Host report with per-runner queues: only for one worker child per runner (Release 1.1); V6 covers the Release 1 report |

## How to re-run the spike

```bash
uv sync
uv run python spike/run.py V1 V2 V4 V5 V6 V7 V11 V16    # about ten minutes
```

Each row starts its own temporary server on `127.0.0.1` and a free port, with its own
`PREFECT_HOME` and no inherited `PREFECT_*` settings, so it never touches another Prefect server
on the machine. `run.py` prints `V<n>: CONFIRMED` or `V<n>: FAILED: <evidence>` per row and
rewrites `spike/results/V<n>.md`; it exits 0 whatever the verdicts. Compare the new results with
this page before widening the Prefect range. See `spike/README.md` for details.

## Widening the range

CI runs the integration and chaos tests on the floor (the lower bound in `pyproject.toml`) and on the version in
`uv.lock`. The weekly `prefect-drift` workflow runs the integration tests, with the contract tests, on the newest
stable Prefect on PyPI, also outside the range; a failure opens an issue labelled `prefect-drift` or comments on the
open one. To allow a newer Prefect:

- [ ] **Drift green:** run `prefect-drift` (**Actions → prefect-drift → Run workflow**) and check that it passed on
      the version you want to allow. It does not run the chaos tests.
- [ ] Re-run the spike (below) on that version and compare the results with this page.
- [ ] **Change the bound** in `pyproject.toml`, then run `uv lock --upgrade-package prefect`, so that the `latest`
      jobs test the new version. Update the range where the docs name it (this page and `operations.md`).
- [ ] **Floor and latest jobs green:** label the pull request `full-ci` and check `integration` and `chaos` for both.
- [ ] **Changelog:** add a fragment in `changes/` that names the new range.
- [ ] Close the open `prefect-drift` issue, if there is one.
