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
