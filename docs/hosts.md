# Worker hosts

## Load and clock guards

A worker declines a job when its host fails a guard. Besides disk, memory, login and pause checks:

- **load**: the 5-minute load average divided by the CPU count is above `[guards] max_load_per_cpu` (default `2.0`;
  `"off"` turns the check off).
- **clock**: the host's clock differs from the Prefect server's by more than `[guards] max_clock_skew_s` (default
  `120`). A wrong clock breaks leases. The server time comes from the `Date` header of `[bridge] api_url` and is
  cached for 10 minutes, so a corrected clock can take that long to pass. If the server cannot be asked, or does
  not answer within 1 second, the check passes and says so.

Both are set in `host.toml`. They run before each job; `torca worker check` and the host report do not include them.

## Verify turns

Type checks, linters and builds of several jobs often start at the same moment. Together they can overload the
machine, so a verify that would take minutes hits `verify.timeout_s` and good work is reported as failed. So verify
commands take turns while the host is busy:

- Before each verify command a job looks whether another verify on this host holds the turn. If none does and no one
  waits, the command takes the turn and starts. Otherwise it measures the machine: when CPU or memory use is above
  `[guards] busy_above_pct` (and until both are below `resume_below_pct`), it waits.
- One verify may always go on, so jobs never all wait for each other. The turn is a lock in the state folder
  (`verify-turns/turn.lock`); the system releases it when its process dies, so a killed job never blocks the others.
- Waiting commands go on one after another, the one waiting longest first. Once the machine is no longer busy, all of
  them go on.
- The waiting time does not count towards `verify.timeout_s`. A job waits at most `[guards] verify_wait_max_s`
  (default `20m`) for all its verify commands together; after that the command runs anyway.
- While waiting, the job stays alive (its `meta.json` is refreshed every 30 s), stops on a cancel within a few seconds,
  and `logs/verify.log` and the worker log say that it waits and why. The verify tail in the pull request says how
  long it waited.
- A command that has started is never paused.

`busy_above_pct = "off"` or `verify_wait_max_s = 0` turns the waiting off.

Installs and builds that the agent runs itself are not held back: torca does not see them as separate steps and
cannot pause them. Starting jobs gradually, and none on a busy host, covers them
([queues.md](queues.md#a-busy-machine-takes-no-new-job)).

## Forgetting a host

A host that left for good is forgotten on its own after `[reconcile] host_forget_after_s` (default `7d`, set in
`torca.toml` on the Bridge) without a worker heartbeat or host report, with one `host_forgotten` notice.

To forget it sooner, run on the Bridge:

```sh
torca hosts forget worker-1
```

This deletes the host's report and its worker record in the pool. A host seen within `[reconcile] lease_timeout_s` is
refused; `--force` forgets it anyway. A worker that is still running reports again and reappears, so stop it first.
Forgetting a host does not revoke its gateway tokens (`torca hosts token revoke worker-1`).
