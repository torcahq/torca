# Upgrading the Bridge

`torca bridge upgrade` moves the Bridge's data to the version of torca that is installed. It does not install
anything. To upgrade the workers too, follow [Upgrade](operations.md#upgrade), which drains the jobs first.

```sh
systemctl --user stop torca-bridge.service     # or stop `torca bridge run`
uv tool install --force --python 3.12 'torca @ git+https://github.com/torcahq/torca@<ref>'
torca bridge upgrade --dry-run                 # lists the steps, changes nothing
torca bridge upgrade
systemctl --user start torca-bridge.service
```

The command refuses to run while `torca bridge run` holds the Bridge lock, and holds that lock itself until it is
done. It then:

1. backs up to `<data dir>/backups/`, as [`torca backup`](operations.md#backup) does (which keeps the newest 14);
2. opens the store, which runs the migrations;
3. runs `torca bridge apply` (the Prefect server must be reachable);
4. prints the backup path, the store's schema version and the Prefect objects.

If a step fails, the later ones do not run. The backup path is printed as soon as the backup is written. After
fixing the cause, run the command again. To go back, install the previous `<ref>` and use
[`torca restore`](operations.md#restore) with that path.

## Exporting the history

`torca events export` prints the `events` and `ticket_events` tables as JSON lines, merged and ordered by time.
Secrets were redacted when the rows were written.

```sh
torca events export --since 7d
torca events export --since 2026-01-31T12:00:00Z --ticket 12 --kind state
torca events export --actor cli:               # every command-line user
```

Each line has `ts`, `table`, `id`, `kind` (the event type or the ticket event kind), `ticket_id`, `job_key`,
`source`, `created_by`, `body` and `data`. The filters combine.

`--actor` matches `source` or `created_by`, exactly, or as a prefix when it ends in `:`. Read the result with these
limits in mind:

- `created_by` is who added the ticket (for example `cli:<user>@<host>` or `github:<login>`). A match on it returns
  the ticket's whole history, including what others and the Bridge did.
- `source` is who did the action of that row. Only some rows record it (today the `item.promoted` event); approvals,
  cancels and other changes do not say who made them.
