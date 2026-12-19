# The host janitor

A finished job leaves its folder `<scratch>/jobs/<job>/` on the worker, with `meta.json`, `logs/` and `out/`. The
janitor deletes the whole folder once the job is old enough. (The kept `repo/` clone goes earlier, after the
project's `keep_failed_h`.)

```toml
# host.toml
[janitor]
job_keep_days = 14     # days, counted from updated_at in meta.json
console_keep_days = 7  # days for logs/console.log, counted the same way
interval_s = 3600      # how often the worker looks
```

## What is kept where, and for how long

| What | Where | Kept |
|---|---|---|
| `logs/console.log` (console text) | job folder | `console_keep_days` (7); never in the archive |
| `meta.json`, other `logs/` files, `out/` | job folder | `job_keep_days` (14) |
| `repo/` checkout | job folder | the project's `keep_failed_h` |
| `meta.json`, other `logs/` files, `out/` | archive | `archive_keep_days` (30) |

The console log is deleted by the same pass as the folders, once the job has been finished for more than
`console_keep_days`; the rest of the folder stays. Low disk space (below) still removes whole folders early. The
archive never contains `logs/console.log`, also for a folder evicted early. If `console_keep_days` is larger than
`job_keep_days`, the log goes with the folder.

`torca worker run` does this by itself, at most once per `interval_s`, also across restarts.

To run one pass by hand:

```sh
torca janitor --dry-run    # list the folders, delete nothing
torca janitor              # delete them
torca janitor --json
```

`torca janitor` takes the worker's lock, so it is refused (exit 5) while `torca worker run` runs on the host.
`--dry-run` works at any time.

The janitor never deletes the folder of an unfinished job, or a folder without a readable `meta.json`. It does not
follow links: a linked job folder, or a linked `<scratch>/jobs`, is left alone.

## Archive and low disk space

Before the janitor deletes a job folder, it writes `meta.json`, `logs/` (not `logs/console.log`) and `out/` (not the `repo/` checkout) to
`<archive_dir>/<host>/<yyyy-mm>/<job>.tar.gz`, reads the archive back to check it, and only then deletes the folder.
If the archive cannot be written, the folder stays and is tried again on the next pass. A folder that already has an
archive (its delete failed after a good archive) is not archived again; only the delete is retried. The month is when
the archive was written. Archives older than `archive_keep_days` are deleted.

```toml
# host.toml
[janitor]
archive = true             # false: delete without an archive
archive_dir = "/srv/torca-archive"   # default: <state dir>/archive
archive_keep_days = 30
evict_mirrors = ["/srv/scratch/mirrors/app.git"]   # optional, see below
```

To look at an archived job: `tar -xzf <job>.tar.gz`.

When free space on scratch drops below `[guards] min_free_disk_gb` (the disk guard's value), the worker does not
wait for `job_keep_days`: on its next check (every 30 s) it deletes finished job folders, oldest first and archived
as above (if the archive cannot be written, for example because the disk is full, the folder is deleted without
one: free space comes first), until free space is above `min_free_disk_gb` plus 10 %. If that is not enough, it then deletes the folders
listed in `evict_mirrors`; a mirror only speeds up clones, and the next job clones without it. It never deletes the
folder of a running job, and never anything outside scratch: a mirror path that is not inside scratch, or a link
that leads out of it, is left alone.

The host report says `disk_pressure: true` while the disk guard fails or scratch has less than twice
`min_free_disk_gb` free. The Bridge then sends one `disk_pressure` notice per host and day.

Deleted logs and results cannot be restored once their archive is gone. Copy what you want to keep, or raise
`job_keep_days` or `archive_keep_days`.
