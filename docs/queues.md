# Work queues

A job run waits in a Prefect work queue until a worker takes it. torca names its queues `<route>@<runner>`, for
example `default@claude` or `gpu@codex`, so that a ticket for one agent only reaches machines that have that agent.

## What `torca bridge apply` creates

One queue per route and per configured runner (`[routes.*]` × `[runners.*]`). Each queue gets the route's
`priority` and the description `{"torca_route": {"requires": [...]}}`, which workers with `routes = "auto"` read to
choose their routes. With routes `default` and `gpu` and runners `claude` and `codex`, the pool has:

| Queue | Taken by a worker that has… |
|---|---|
| `default@claude` | the `claude` runner |
| `default@codex` | the `codex` runner |
| `gpu@claude` | the `gpu` route's capabilities and the `claude` runner |
| `gpu@codex` | the `gpu` route's capabilities and the `codex` runner |

A job is submitted to `<its route>@<its runner>`. The job deployment's default queue is `[defaults] route` @
`[defaults] runner`; it only serves a run created without a queue.

A queue whose route or runner is no longer configured is reported as `removed` and kept: delete it by hand once it
is empty.

## Which queues a worker polls

The Watchkeeper polls `<route>@<runner>` for every route it takes and every runner that is configured and available
on the machine (the runner's probe, cached for `[guards] probe_ttl_s`). A runner whose login failed stays in the list:
the auth guard declines its jobs, as before, until you log in again.

When a runner is installed or removed, the Watchkeeper notices at its next check and restarts its Prefect worker on
the new list of queues. It waits until no job is running on the machine, so a job is never cut short by the restart.

With no runner available the worker does not start, and the host report says it is not accepting.

## Tools a route needs

A ticket never names a machine: any worker that matches the route's `requires` takes it. So every such worker needs
the same commands. List them once, on the route:

```toml
[routes.web]
requires = ["os:linux", "web"]
tools = ["node", "bun", "psql"]
```

`torca bridge apply` adds the list to the queues' description. Each worker on the route looks for the commands on the
`PATH` its jobs get and shows the result as the check `tools` in its host report, for example
`missing: bun, psql (route web)`. This is a warning: the worker keeps taking work. Install the command and the warning
goes at the next check. A changed list reaches a worker when it next starts its Prefect worker. Commands only: Docker images and
libraries are not checked.

## Upgrading from a release with bare `<route>` queues

Earlier releases used one queue per route, named after the route. After the upgrade:

- `torca bridge apply` creates the new queues. It keeps a bare `<route>` queue while it still has Scheduled or Pending
  runs and prints `kept … (queue <route> kept: N runs left (old workers))`. Once the queue is empty, the next
  `bridge apply` retires it: the queue stays, but its route description is cleared (a pool's `default` queue gets
  Prefect's own description back), so it is no longer a route queue. It is not deleted: Prefect refuses a worker's
  whole poll when one of its queues is missing, so a worker still polling a deleted queue would silently take no runs.
- An upgraded worker also polls the bare `<route>` queue while it is still a route queue (it reads the queue list from
  Prefect each time its Prefect worker starts), so runs submitted before the upgrade still run. After the queue is
  retired, a running worker keeps polling the empty queue, which does no harm, and drops it at its next start.
- A worker that was not upgraded keeps polling the bare queues only. They get no new runs, and the Bridge's
  minimum worker version (`min_worker_version` in `torca_install`) makes such a worker stop its Prefect worker.

Run `torca bridge apply` again after the old runs have drained to retire the bare queues. Delete them by hand only
once every worker has restarted.

Route names cannot contain `@`: it separates the route from the runner in a queue name.
