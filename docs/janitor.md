# The host janitor

A finished job leaves its folder `<scratch>/jobs/<job>/` on the worker, with `meta.json`, `logs/` and `out/`. The
janitor deletes the whole folder once the job is old enough. (The kept `repo/` clone goes earlier, after the
project's `keep_failed_h`.)

```toml
# host.toml
[janitor]
job_keep_days = 14     # days, counted from updated_at in meta.json
interval_s = 3600      # how often the worker looks
```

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

Deleted logs and results cannot be restored. Copy what you want to keep, or raise `job_keep_days`.
