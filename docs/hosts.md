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

## How many jobs at once

`limit` in `host.toml` is the most jobs a worker ever runs. With `slots = "auto"` (the default) it runs fewer when
they would not fit; `slots = "fixed"` always offers `limit`. The worker works the number out at every poll:

- Every job counts with its **expected peak** memory: the 80th percentile of the peaks of the last 20 jobs of its
  project on this host (at least 3), or 4 GB without that history. A new job also needs about 300 MB for its own torca
  process, which the recorded peaks leave out. The project of the next job is not known, so a new job counts with the
  largest expected peak among the projects that ran on this host in the last 7 days or run now (a heavy project
  that ran once, long ago, does not lower the number for good).
- Available memory (the ZFS cache that ZFS gives back counts as available) already lacks what running jobs use now,
  so each running job reserves only the part of its peak it does not use yet. Where its present use is unknown it
  reserves its whole peak: fewer jobs, never more.
- New jobs: `(available - [guards] min_free_ram_gb - reserve) / new job`, rounded down, plus the jobs running. At most
  one job per CPU, at most `limit`, never fewer than one. When memory or the usage records cannot be read, `limit`.
- The number falls at once but rises only after the higher number has held for 2 minutes, so it does not move up and
  down at every poll. When it falls below the jobs running, nothing is stopped; no new job starts until the running
  ones are below it.

Example: 64 GB, 16 CPUs, `limit = 12`, `min_free_ram_gb = 4`. Four jobs of a project whose jobs peaked at 5 GB run
and use 2 GB each now; other programs use 6 GB, so 50 GB is available. Reserve: 4 × (5 − 2) = 12 GB. Left for new
jobs: 50 − 4 − 12 = 34 GB, at 5.3 GB each 6 jobs. The host reports `slots.limit = 10` (4 running + 6) and
`slots.max = 12`.

The host report's `slots.limit` is this effective number, so intake, fair share, metrics and the even sharing of runs
between workers use it; `slots.max` is the configured `limit`. The Watchkeeper (which reports) and the worker child
(which takes runs) work it out with the same rule. Prefect's own `--limit` stays `limit`, so the worker is never
restarted when the number changes.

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

## Why a worker takes no job

A worker can be up and still take no new job. `torca status` says why, one host per line:

```text
Hosts:
  HOST      ACCEPTING  CPU  MEM  SLOTS U/E/M  SCRATCH FREE  MEM FREE  REPORT AGE  AUTH         STATE
  worker-1  yes        31%  40%  2/6/8        120.5G        9.5G      12s         claude:ok    free
  worker-2  yes        72%  55%  3/5/8        80.0G         6.1G      8s          claude:ok    busy: CPU 72 %
  worker-3  no         12%  20%  0/8/8        200.0G        28.0G     20s         claude:ok    paused (host:worker-3): manual
  worker-4  draining   40%  35%  2/2/8        150.0G        12.0G     5s          claude:ok    draining
  worker-5  yes        -    -    1/4/-        90.0G         7.0G      15s         claude:ok    free
```

- **CPU** and **MEM**: use of the whole machine, other programs included (CPU averaged over about 30 s).
- **SLOTS U/E/M**: jobs running, the effective number of slots (what fits now, see above) and `limit`.
- **STATE**: `free`, or why no new job starts. A report older than three report intervals (90 s) shows
  `stale: no report for 10m`, whatever it said, as intake no longer counts that host. Otherwise, checked in this
  order: `draining` (`torca worker drain`), `paused` (a pause of `all` or of this host), `broken: <guard>: <detail>`
  (not accepting for another reason: a failed guard, a worker child that does not run), `busy: CPU 72 %` (or `memory 91 %`), and `full: 4 of 4 slots used`.
- A worker older than these facts shows `-` for CPU, MEM and the maximum of slots; it is never shown as busy.

`torca status --json` has the same facts per host: `state`, `reason`, `cpu_pct`, `mem_pct`, `busy`, `busy_reason`,
`slots_used`, `slots_limit` (effective) and `slots_max` (`null` when the worker does not report it). `torca metrics`
has `torca_host_state`, `torca_host_busy`, `torca_host_cpu_percent`, `torca_host_memory_percent` and
`torca_host_slots` ([metrics.md](metrics.md)), and the cloud `host` record carries `cpu_pct`, `mem_pct`, `busy`,
`busy_reason` and `slots_max`.

Each worker also reports its settings, read-only, in `settings` (in `torca status --json` per host and in the
cloud `host` record): `limit`, `slots_mode` (`auto` or `fixed`), `busy_above_pct`, `resume_below_pct`,
`min_free_disk_gb`, `min_free_ram_gb`, `start_step`, `start_settle_s` (`null` where a setting is off),
`capabilities` (only those declared in `host.toml`; the detected ones are in the report's own `capabilities`),
`allowed_repos` and `from_file`, the names of the settings that `host.toml` sets (every other one is the default).
`settings` is `null` for a worker older than 1.4, and is left out of a report that would not fit otherwise.
It never holds a secret: `allowed_repos` shows each entry reduced to its id (such as `https:github.com/acme/api`;
no user, password, token, query or fragment), a local path only as `file:`, and leaves out entries that allow nothing.

Four mechanisms hold a worker back on purpose. Each one is set in `host.toml` and can be turned off on its own:

| Mechanism | What it does | Settings | Turn it off |
|---|---|---|---|
| Automatic slots | runs only as many jobs as fit in memory and CPUs ([above](#how-many-jobs-at-once)) | `slots`, `limit`, `[guards] min_free_ram_gb` | `slots = "fixed"`: always `limit` |
| Busy limit | takes no new job while CPU or memory use is above `busy_above_pct` (default 70), until both are below `resume_below_pct` (default 60); a worker with no job still takes one ([queues.md](queues.md#a-busy-machine-takes-no-new-job)) | `[guards] busy_above_pct`, `resume_below_pct` | `busy_above_pct = "off"` (also turns off gradual starts and verify turns) |
| Gradual starts | starts at most `start_step` new jobs (default 2), then waits `start_settle_s` (default `60`) before the next step | `[guards] start_step`, `start_settle_s` | `start_step` as large as `limit` and `start_settle_s = 1`; or `busy_above_pct = "off"` |
| Verify turns | verify commands wait for their turn while the host is busy ([above](#verify-turns)) | `[guards] verify_wait_max_s` (default `20m`) | `verify_wait_max_s = 0` |

The worker child gets these settings when it starts, so a change takes effect once the worker child starts again
(restart `torca worker run` or its service); `verify_wait_max_s` applies to the jobs that start after that. None of them declines a job: a run that
waits stays Scheduled in its queue for any worker, and waiting is not an attempt and not a failure.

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
