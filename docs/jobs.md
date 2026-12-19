# Job runs

A ticket is the work; a job run is one attempt at it, identified by its job key
(`torca:<installation>:<tracker>:<ticket>:r<run>`). `torca jobs` shows where each run is and lets you stop it.
The commands run on the Bridge; from a workstation use [`--on`](remote-cli.md). Each takes `--json`.

```sh
torca jobs list --state running --project app
torca jobs list --since 2026-01-31T12:00:00Z
torca jobs show torca:inst:tickets:7:r2
torca jobs logs torca:inst:tickets:7:r2
torca jobs cancel torca:inst:tickets:7:r2 --release
```

## `jobs list`

Lists the runs of the configured projects, newest first: job key, run id, ticket, project, host, state, start time,
duration and the run's page in the Prefect UI (under `[prefect].ui_url` when set).

- `--state` takes a Prefect state type (`scheduled`, `pending`, `running`, `completed`, `failed`, `cancelled`,
  `crashed`, `paused`, `cancelling`) and can be repeated.
- `--since` keeps the runs that were due to start at or after the time (UTC if no zone is given).
- `--project` keeps one project.

At most the 200 newest runs of each project are read; a warning says when older ones were left out. Runs of a
project that is no longer configured are not listed, but `show` and `logs` still find them by job key.

## `jobs show`

Takes a job key or a flow run id and adds the result: outcome, detail, cost and branch. These are empty until the
run has been reported.

## `jobs cancel`

Cancels the run's ticket, as `torca ticket cancel` does. With `--release` the ticket is then re-queued, so it is
`ready` again and can be picked up at once, possibly while the old run is still shutting down. Its attempt and
failure counts are kept. Only the newest run of a ticket can be cancelled this way, and the ticket must be in a
state that `torca ticket cancel` accepts.

## `jobs logs`

Prints the run's Prefect logs, then the host and the folder of the job's log files on that host. torca does not copy
those files: read them on the host. The path comes from the job's result, or for a run that has none yet from the
scratch folder in the host's report; it shows `-` when neither is known.

## Exit codes

`6` means the job (or `--project`) is unknown, `3` that Prefect cannot be reached and `1` that the command was
refused.

## Following a run

```sh
torca logs 7 --follow                       # the newest run of ticket 7
torca jobs logs torca:inst:tickets:7:r2 -f  # a given run
```

`--follow` prints the run's log as it grows and ends when the run has ended and everything was printed (Ctrl-C
stops it earlier). It asks Prefect every 2 seconds and shows a late line, however many came with it, once. Once
the run has ended it waits 4 s more and reads a last time, because the run's last records (the end of a failed
run's console, say) can still be in Prefect's 2 s log batch when the run's final state is set. It cannot be
combined with `--json`. Without `--follow`, `torca logs` prints the log once, like `jobs logs`; both take a
ticket number (its newest run) or a job key.

While a `claude_agent` job runs, the lines of its console file (`logs/console.log`: what the agent said and did)
are written to the run log, so you see them here, in the Prefect UI and, with `logs` shared, on the web. No job
events are made for them. They go through a second redaction pass first ([security](security.md)). If
forwarding stops early for any reason other than the run log being full (the console file shrank or was
replaced by something that is not a regular file of the worker user, or the pass failed), the run log gets a
`[console forwarding stopped] <reason>` line and the reason is kept as `console_forward_error` in the job's
`logs/result.json`. The job itself goes on.

### How fast a line arrives

The job reads the console every 0.25 s and sends what is new at most once a second. The newest 512 characters
are kept back until more text comes; a quiet agent's last lines are released after 1 s. Prefect's own client then
batches log records for up to 2 s (`PREFECT_LOGGING_TO_API_BATCH_INTERVAL`), so a line is in Prefect about 3 to
4 s after it was written, and `torca logs --follow` shows it within 2 s after that. On the web it adds the
service's sync interval while someone watches, which the service sets and torca does not control. These
figures come from the settings, not from a timed run through a real service.

### Database growth

The run log lives in Prefect's SQLite database (`prefect.db`) and torca deletes nothing from it. One run adds
at most about **6 MB**: the console is capped at 2 MiB of text plus tag lines (2.5 MiB at the hard limit), many
lines go into one record (up to 64 KiB, at most one a second; after 1,000 records only batches of 16 KiB or more),
so a run adds about 1,200 records at most. Measured on Prefect's own SQLite: 1,205 records of 2.49 MB in total grew
the database by 5.9 MB. Every other log line a run writes comes on top (a few hundred bytes each). A host that
runs 100 jobs a day can add up to 600 MB a day; clean old runs in Prefect (`prefect flow-run delete`) or
the UI, or delete the database when the Bridge is stopped and nothing needs its history.
