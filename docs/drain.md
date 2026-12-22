# Drain a host

Before maintenance or an upgrade, take the host out of service:

```sh
torca worker drain            # no new jobs; running jobs finish
torca worker drain --wait     # the same, and return when they have finished (--timeout 2h)
torca worker drain --undrain  # take jobs again
```

Run it on the host, as the worker's user. It writes `drain` (who and when) into the state folder; `torca worker run`
reads that file, so it works without the Bridge and stays in effect across restarts until `--undrain`.

While the host drains:

- Its report says `draining` and has no free slot, so intake counts nothing for it and `torca status` shows
  `draining`.
- The Prefect worker is stopped once no job is unfinished and the Bridge has no pending, running or cancelling flow
  run of this host, nor one on its queues that this worker may be starting (no host tag yet, still pending, or
  started again). This is checked every 30 s, so the worker stops within that time. If the Bridge cannot be reached,
  the worker stays until it can.
- A stopped worker is not started again. After `--undrain` it starts within seconds, if the host checks pass.

`--wait` watches the job folders only, so the worker may stop a moment after it returns. When the timeout is over it
exits with code 7 and the host keeps draining.

Until the last job has finished, the Prefect worker keeps polling, but it takes no new run: a run that is queued on
one of its routes waits for another host of that route, or for `--undrain`. Only a run that the worker had already
taken when the drain began still starts, within a few seconds; the drain waits for it too. If no other host takes the
route, its runs wait in the queue.

Drain or pause? Drain for maintenance on the host itself: it is set on the host, survives a restart and stops the
worker once it is empty. Pause (`torca pause host:<name>`, [operations.md](operations.md)) to keep a host from new work
for a while from the Bridge or the web app: no new run starts either, and the host takes work again within one check
(30 s) after `torca resume`, without a restart while jobs still run.

## Why the worker is not stopped at once

Measured with Prefect's process worker on Linux, with the deployment settings torca uses (`stream_output` on):

| Way of stopping the worker | Running flow runs |
|---|---|
| `SIGTERM` to its process group (what the Watchkeeper does) | killed at once; the run stays `RUNNING` |
| `SIGKILL` to its process group | die on their next output (broken pipe to the worker) |
| `SIGKILL`, deployment with `stream_output = false` | finish and report `COMPLETED` |

A restart with `--limit 0` needs one of these stops first, so it does not help.
