# Metrics

`torca metrics` prints the state of one installation in the Prometheus text format (0.0.4). torca opens no port for
it: run it on the Bridge and hand the text to your monitoring, for example through the node_exporter textfile
collector.

```sh
torca metrics                                  # to standard output
torca metrics --textfile /path/to/torca.prom   # writes torca.prom.tmp, then renames it
```

The file is readable by everyone (mode `0644`), because node_exporter usually runs as another user. It holds no
secrets, but it does name your projects, routes, hosts and runner accounts.

## Metrics and labels

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `torca_info` | gauge | `version`, `installation` | always 1 |
| `torca_up` | gauge | `component` | 1 if the component answered; the only component is `prefect` |
| `torca_tickets` | gauge | `state`, `project` | tickets in the store |
| `torca_quota_utilization` | gauge | `account`, `window` | last seen use of a quota window, 1 is all of it |
| `torca_jobs_finished_total` | counter | `project`, `outcome` | finished job runs, by the outcome of the run |
| `torca_cost_usd_total` | counter | `project` | cost of finished job runs in US dollars |
| `torca_runs_unfinished` | gauge | `route`, `state` | job runs that are scheduled, pending, running, paused or cancelling |
| `torca_hosts` | gauge | `state` | hosts with a `fresh` or `stale` report |
| `torca_host_free_slots` | gauge | `host` | free job slots; 0 while the host is draining or not accepting |
| `torca_pauses_active` | gauge | `scope_kind` | pauses in force: `all`, `project`, `host`, `runner` |

Notes:

- **Prefect outage:** `torca_up{component="prefect"}` is 0 and `torca_runs_unfinished`, `torca_hosts`,
  `torca_host_free_slots` and `torca_pauses_active` are left out. The others, which come from the store, are still
  printed, and the command exits with code 0. It can take a while, because torca retries the server first.
- A series exists only while there is something to count, except `torca_hosts` and `torca_pauses_active`, which
  also show 0.
- `torca_runs_unfinished` counts at most 200 runs per state (one page of the Prefect API).
- A host whose report is stale has no `torca_host_free_slots` series.
- A quota window whose reset time has passed is left out until a run reports it again. The `account` is the runner
  name in the configuration.

## systemd timer for the textfile collector

This writes the file every 60 seconds. Point node_exporter at the directory with
`--collector.textfile.directory`, and make that directory writable for the user that runs torca. The example uses
user units on the Bridge and `/var/lib/node_exporter/textfile_collector`; adjust the paths to your system.

`~/.config/systemd/user/torca-metrics.service`:

```ini
[Unit]
Description=Write torca metrics for node_exporter

[Service]
Type=oneshot
ExecStart=%h/.local/bin/torca metrics --textfile /var/lib/node_exporter/textfile_collector/torca.prom
```

`~/.config/systemd/user/torca-metrics.timer`:

```ini
[Unit]
Description=Write torca metrics every 60 seconds

[Timer]
OnBootSec=60
OnUnitActiveSec=60
AccuracySec=1

[Install]
WantedBy=timers.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now torca-metrics.timer
loginctl enable-linger   # keep user units running after you log out
```

If the command fails, the old file stays. Alert on its age with node_exporter's
`node_textfile_mtime_seconds`.
