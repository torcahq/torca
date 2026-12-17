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
