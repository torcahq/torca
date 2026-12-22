# Metrics

`torca metrics` prints the state of one installation in the Prometheus text format (0.0.4). torca opens no extra port
for it: either scrape the [gateway](#scraping-the-gateway), or run the command on the Bridge and hand the text to your
monitoring, for example through the node_exporter textfile collector.

```sh
torca metrics                                  # to standard output
torca metrics --textfile /path/to/torca.prom   # writes torca.prom.tmp, then renames it
```

The file is readable by everyone (mode `0644`), because node_exporter usually runs as another user. It holds no
secrets, but it does name your projects, routes, hosts and runner accounts.

## Scraping the gateway

`torca gateway run` serves the same text at `/metrics`. It needs a gateway token
([gateway](gateway.md#tokens)); give each scraper its own, named `scraper-<name>`, on the Bridge:

```sh
torca hosts token add scraper-prometheus
```

Put the printed token in a file that only Prometheus can read, and scrape the gateway through the TLS
endpoint in front of it:

```yaml
scrape_configs:
  - job_name: torca
    scheme: https
    metrics_path: /metrics
    scrape_interval: 60s
    scrape_timeout: 60s
    authorization:
      credentials_file: /etc/prometheus/torca.token
    static_configs:
      - targets: ["torca.example.org"]
```

- There is no separate scraper token type: any host token reads `/metrics`, and a scraper's token also
  opens the Prefect API through the gateway. Keep it as safe as a worker's, and revoke it with
  `torca hosts token revoke scraper-prometheus`.
- The text is cached for 15 seconds.
- Metrics that come from Prefect are read from `[prefect] api_url`, as `torca metrics` does.
- While the Prefect server is down, a collection can take over 30 seconds because torca retries it
  first, so keep `scrape_timeout` well above that, or the scrape fails instead of showing `torca_up` 0.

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
| `torca_host_slots` | gauge | `host`, `kind` | job slots: `used`, `effective` (what fits now, [hosts.md](hosts.md#how-many-jobs-at-once)) and `max` (`host.toml` `limit`) |
| `torca_host_cpu_percent` | gauge | `host` | CPU use of the whole host, other programs included |
| `torca_host_memory_percent` | gauge | `host` | memory use of the whole host |
| `torca_host_busy` | gauge | `host` | 1 while the host is busy and takes no new job, else 0 |
| `torca_host_state` | gauge | `host`, `state` | 1 for the state the host is in (`free`, `full`, `busy`, `paused`, `draining`, `broken`), 0 for the others; as `torca status` shows it |
| `torca_pauses_active` | gauge | `scope_kind` | pauses in force: `all`, `project`, `host`, `runner`, `account` |
| `torca_merger_entries` | gauge | `project`, `state` | pull requests the merger follows, by state ([merger.md](merger.md)); only with the merger on |
| `torca_merger_oldest_ready_seconds` | gauge | `project` | age of the oldest `ready` pull request, 0 when none |
| `torca_merger_lane_state` | gauge | `project`, `state` | 1 for the state the lane is in, 0 for the others |
| `torca_merger_red_seconds_total` | counter | `project` | seconds the base branch was red (red, bisecting or fixing) |
| `torca_merger_runs_total` | counter | `project`, `kind`, `result` | finished test runs of the merger |
| `torca_merger_merges_total` | counter | `project` | pull requests merged into the base branch |
| `torca_merger_api_remaining` | gauge | `project` | GitHub calls left in the window, as the last pass saw it |

Notes:

- **Prefect outage:** `torca_up{component="prefect"}` is 0 and `torca_runs_unfinished`, `torca_hosts`,
  the `torca_host_*` metrics and `torca_pauses_active` are left out. The others, which come from the store, are still
  printed, and the command exits with code 0. It can take a while, because torca retries the server first.
- A series exists only while there is something to count, except `torca_hosts` and `torca_pauses_active`, which
  also show 0.
- `torca_runs_unfinished` counts at most 200 runs per state (one page of the Prefect API).
- A host whose report is stale has no `torca_host_*` series. An older worker that does not report its load has no
  `torca_host_cpu_percent`, `torca_host_memory_percent`, `torca_host_busy` or `kind="max"` series; neither has a host
  whose load could not be measured (`torca_host_busy` is also left out when `busy_above_pct = "off"`).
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
