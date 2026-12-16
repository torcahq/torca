# M0 Prefect spike

Throw-away scripts that check, against a real Prefect server, the Prefect behaviours Release 1
relies on. Nothing here is shipped or imported by `torca`. The conclusions, and the exact client
calls torca uses, are in [`docs/prefect-notes.md`](../docs/prefect-notes.md); the full result of
each row is in [`results/`](results/).

## Run

```bash
uv sync
uv run python spike/run.py V1 V2 V4 V5 V6 V7 V11 V16
```

`run.py` maps `V<n>` to the single file `spike/v<nn>_*.py`, runs each script in its own
subprocess with a 600 s timeout (V4 alone takes about 5 minutes on a busy machine), and prints `V<n>: <last line>`, where the last line is
`CONFIRMED` or `FAILED: <evidence>`. It exits 0 whatever the verdicts (2 only for a usage error).
Each script also rewrites `spike/results/V<n>.md`. A full run takes about ten minutes; V7 and V11
wait for real timeouts (worker OFFLINE, crash detection).

Set `SPIKE_KEEP_HOME=<dir>` to keep the server and worker logs of a run (copied there on exit).

## Rows

| Row | Script | Question |
|---|---|---|
| V1 | `v01_module_entrypoint.py` | Module entrypoint `pkg.mod:flow`, no pull steps, on a `process` pool |
| V2 | `v02_idempotency.py` | Repeated `idempotency_key` after the first run is Completed or Failed |
| V4 | `v04_self_reschedule.py` | A flow sets its own run back to Scheduled; picked up again, by another worker? |
| V5 | `v05_update_tags.py` | A running flow adds a tag to its own run |
| V6 | `v06_variable_size.py` | JSON variables of 4, 16 and 64 kB; size of a real host report |
| V7 | `v07_worker_heartbeat.py` | Worker list fields, heartbeat interval, SIGKILL → OFFLINE |
| V11 | `v11_crash_report.py` | Final state after SIGKILL of the flow-run process, and of the whole worker |
| V16 | `v16_cancel.py` | Cancel a Running run: signal, grace before SIGKILL, `finally` clean-up |

## Isolation

`_server.py` provides `prefect_server()`, a context manager that:

- creates a temporary `PREFECT_HOME` (SQLite) and starts `prefect server start --host 127.0.0.1`
  on a free port picked by binding port 0 (never 4200, 4210 or 4300);
- waits for `/api/health`;
- gives every child an environment with all inherited `PREFECT_*` variables removed and its own
  `PREFECT_API_URL`, `PREFECT_HOME` and `PREFECT_PROFILES_PATH`, so no user profile or other
  server is ever used; the script's own process is pointed at the server the same way;
- starts process workers with `Server.start_worker(pool, name)`, each in its own process group,
  logging to `<home>/worker-<name>.log`;
- on exit stops every process it started (process-group kill) and removes the temporary home.

Only `PREFECT_WORKER_QUERY_SECONDS` is shortened (to 2 s) to make pick-up faster; heartbeat,
foreman and cancellation settings stay at their defaults, so the measured timings are the real
ones.
