# Upgrading the Bridge

`torca bridge upgrade` moves the Bridge's data to the version of torca that is installed. It does not install
anything. To upgrade the workers too, follow [Upgrade](operations.md#upgrade), which drains the jobs first.

```sh
systemctl --user stop torca-bridge.service     # or stop `torca bridge run`
uv tool install --force --python 3.12 'torca-cli @ git+https://github.com/torcahq/torca@<ref>'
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

## Moving to 1.10

From 1.10 the PyPI package is called **`torca-cli`**. The command is still `torca`, and so is the import package; the
packages of `plugins/` keep their names and depend on `torca-cli`. Versions before 1.10 are the package `torca`.

An installation of the old package cannot upgrade itself to the new name: `torca worker upgrade` stops and prints these
commands, with your extras, `--python` and `--with` packages filled in. Do it once, on each host, as the user that
installed torca. With the Bridge and the worker service stopped (or the host [drained](drain.md)):

```sh
# 1. Install the new package. Both packages own the command `torca`, so --force takes it over.
uv tool install --force --python 3.12 'torca-cli[claude]'
# 2. Remove the old tool. This also removes the command `torca`.
uv tool uninstall torca
# 3. The same command as step 1 again: it puts the command `torca` back.
uv tool install --force --python 3.12 'torca-cli[claude]'
torca --version
```

Keep the extras and `--with` packages that the old installation had (`uv tool list --show-extras --show-with` shows
them); a package of `plugins/` comes from the repository ([runner-plugins.md](runner-plugins.md)). To move from git,
use `'torca-cli[claude] @ git+https://github.com/torcahq/torca@<ref>'` with a `<ref>` of 1.10 or later. Run step 3
before anything else: between steps 2 and 3 there is no `torca` command. If step 1 fails, nothing changed.

After that, `torca worker upgrade` works as before. It cannot go back to a version before 1.10, which is the other
package: replace it by hand, in the same three steps with
`'torca @ git+https://github.com/torcahq/torca@v<version>'` (never `torca` alone, which is somebody else's on PyPI) and `uv tool uninstall torca-cli`.

## Version compatibility

An installation is upgraded without a pause: the Bridge first, while jobs run, then the workers one at a time
([Upgrade](operations.md#upgrade)). Until the last worker is done, a new Bridge works with older workers. What
torca promises for that time:

- **The Bridge is upgraded first.** A Bridge works with workers of the previous minor release and of every patch
  release since; for example a `1.6.x` Bridge with `1.5.0` to `1.6.x` workers. Older workers are not covered, and a
  worker newer than its Bridge is not either.
- **A job that is running while the Bridge is upgraded finishes**, and its result is recorded once, by the new
  Bridge. Jobs that the old Bridge submitted and no worker has started yet run as submitted.
- **Older workers report as usual:** `torca status` on the new Bridge shows them, accepting.
- **A worker that is too old takes no job and says why.** When the Bridge needs a newer worker than the previous
  minor release (its [`min_worker_version`](operations.md#minimum-worker-version)), such a worker stops taking jobs;
  `torca status` shows it as ``too old: 1.5.1 < 1.6.0; run `torca worker upgrade` `` (its version and the
  minimum), and `torca worker check` on it fails with the same advice.

A release that breaks any of this says so in its release notes (its `CHANGELOG.md` entry and the GitHub release),
with what to do instead.

The integration test `tests/integration/test_version_compat.py` holds each change to the promise: it installs the
newest release tag in its own virtual environment, runs a job across a Bridge upgrade with that release's worker
and the Bridge of the change, and then a new ticket. It runs in the CI job `load`.

### What can be rolled back without a backup

- **Workers**, to any version the Bridge still accepts: they keep no state that an upgrade changes. `torca worker
  upgrade --version <version>` installs the older one (it also rolls back by itself when the new version fails its
  checks, see [worker-upgrade.md](worker-upgrade.md)).
- **The Bridge**, only when the newer release did not migrate `torca.db`: compare the schema version that
  `torca bridge upgrade` printed with the old release's. An older Bridge refuses a store with a newer schema, so
  otherwise go back with [`torca restore`](operations.md#restore) and the backup the upgrade printed, which loses what
  happened since (read [R5](operations.md#r5-restore-the-bridge)). Then run `torca bridge apply` with the old
  version, so that `min_worker_version` drops again.
- The Prefect server and its data are not touched by a torca upgrade, so they need no rollback.

## The merger left torca

The merger moved to the repository `torca-merger` ([merger.md](merger.md)). What this means for an upgrade:

- Upgrade the Bridge and the workers one after the other as usual. A file with `[merger]` or
  `[repos.<name>.merger]` still loads on both: each table is a warning ("no longer part of torca, ignored") from
  `torca config validate` and at start-up, never an error. Take them out when you like.
- The tables of the merger (`merger_*`) stay in `torca.db` and in `torca backup`; no migration drops a table.
  `merger.*` events already in the store stay readable in `torca events`.
- `torca merger ...` commands, the `torca_merger_*` metrics, the `merger:` rows of `torca doctor`, the merger lines
  of `torca status` and the web records `merge_lane`, `merge_entry`, `merge_run` and `merge_cause` are gone from
  torca; the Bridge no longer sends the records. The published web contract keeps them as optional.
- The `merge` runner (`type = "merge"`) stays: the rebuild after a conflict
  start jobs with it. Work queues named `<route>@merge` that an older merger made are not removed: delete
  them by hand only after every worker runs this version.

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
