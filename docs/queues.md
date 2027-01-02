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
the new list of queues. Until no job is running on the machine the worker keeps taking work on its old queues, for
at most 15 minutes; then it takes nothing new until its jobs end. A run it may be starting at that moment (Pending,
no job folder yet) is waited for too, so neither a job nor a run being started is cut short by the restart.

With no runner available the worker does not start, and the host report says it is not accepting.

## How many runs intake submits

Each pass, intake counts the free slots (`limit - used`) of the hosts whose host report is fresh and that are
`accepting` and not `draining`. A run can use a host that lists its route and has its runner logged in. Each host's
slots are counted once, whatever routes it serves: two routes on the same machines share those machines' free slots,
they do not get them twice.

The slots are handed out in the order intake already uses (urgent tickets first, then the [ticket queues](ticket-queues.md#how-tickets-start)), so when routes compete for a
machine the queues decide, not the route's `priority`. A ticket is
submitted only if every run then fits on some host: runs already submitted but not started (Scheduled or Pending)
hold a slot on the hosts they can run on, also against the other routes there, and the runs chosen earlier in the
pass hold theirs. An earlier run may be counted on another of its hosts to make room, so a free slot is never left
unused. Host A serves routes `x` and `y`, host B only `x`, one slot free on each: one ticket of `x` and one of `y`
are both submitted, whichever comes first. This is only a count: nothing about a host is written to the job, and
the workers still take the runs as described below.

`[intake] lookahead` adds that many runs beyond the free slots, once for each group of routes that share hosts.
With 3 free slots on two hosts that both serve `x` and `y` and `lookahead = 2`, a pass leaves at most 5 runs
waiting for those hosts, not 5 for each route. A route on machines of its own keeps its own look-ahead.

A ticket that does not fit waits with `look-ahead full`, or with `no free machine for runner <r> on route <x>` when
a host of the route has room but not with that runner logged in.

## How waiting jobs are shared

A ticket never names a machine, and no run is given to a host in advance: a run waits in its queue until a worker
asks for it. Every worker asks for the Scheduled runs of its queues about every 10 s (Prefect's poll
interval, with some jitter). A plain Prefect worker then takes every run it gets until its slots are full, so the first worker to
ask took a whole batch. torca's worker takes only its share:

- **Who counts.** The workers that could take the run now: this one, and every other host whose host report is fresh
  (at most 90 s old), says `accepting` and not `draining`, lists the run's route and has the run's runner available
  and logged in. A paused, draining, stopped or full worker, or one on other routes, does not count.
- **How busy each one is.** A worker knows its own runs. Another host's runs are its Running job runs (they carry the
  tag `torca-host:<name>`, at least as many as the busy slots in its report), plus the Pending runs that someone
  just took.
- **Levelling.** The waiting runs are dealt out in the order Prefect returns them (queue priority, then scheduled
  time), each to the least busy worker that has a free slot, the asking worker on a tie. The worker takes the runs
  dealt to itself and leaves the others in the queue.

So 15 runs that arrive at two idle workers with 16 slots each go 8 and 7. If one worker already runs 10 jobs and the
other none, 10 new runs all go to the idle one. A worker with 4 slots beside one with 16 gets an equal share until
it is full; the rest goes to the other. A single run goes to the first idle worker that asks, as before.

**Nothing is lost.** A run that a worker has seen waiting for two poll intervals is taken by any worker with a free
slot, whoever it was meant for. That covers a worker that died with a report that still looks fresh, one that is
full by now, and a worker of an older torca. So the longest extra wait is about three poll intervals (20 s of grace
and one more poll, about 33 s with Prefect's defaults), and only when the worker a run was meant for does not take
it. One worker alone takes every run at once, as before. If a worker cannot read the host reports or the runs, it
takes everything it sees, as before.

A run of a ticket queue bound to machines ([ticket queues](ticket-queues.md#which-machines-a-queue-may-use))
is taken only by a worker that matches, whatever the overdue rule says, and a worker that does not match
is not counted for it.

Prefect still lets only one worker move a run to Pending, so a run never starts twice. Routes, runners, pauses, drain,
guards, slots and intake's limits are unchanged: intake still submits no more runs than the free slots of fresh
accepting hosts (plus `lookahead`, see [above](#how-many-runs-intake-submits)). Workers of an older torca take every run they see; next to them, a new worker
leaves their share to them and takes the rest once it is overdue, so a mixed pool shares no worse than before.

How it is done: the Watchkeeper runs its worker as `python -m torca.host.worker_child worker start …`, which is
Prefect's own `prefect worker start` with torca's subclass of the process worker. Each poll that finds runs reads the
host reports and, if another worker counts, the Pending and Running job runs: two more Prefect calls per such poll.
Nothing is configured for the sharing itself; how many runs a worker may start depends on its machine (below).

## Priority and place in line

Intake reads the `ready` tickets in one order, the line: highest `priority` first, then the place a person gave
with `ticket move`, then the oldest, then the lowest id. `ticket list`, the window intake reads each pass and the
plan that picks tickets all use it. Between [ticket queues](ticket-queues.md#how-tickets-start) their priority and share decide whose turn it
is; inside a queue the line does. A ticket at or above `[intake] urgent_priority` goes before the queues' shares.

`priority` is a number from 0 to 100 (50 unless the ticket says otherwise). It falls into a band:

| Band | Priority | `--priority` word stores |
|---|---|---|
| Urgent | `[intake] urgent_priority` and more | 100 |
| High | 70 and more | 80 |
| Normal | 40 and more | 50 |
| Low | below 40 | 20 |

```sh
torca ticket set 12 --priority high      # or urgent, normal, low, or a number such as 65
torca ticket move 12 --top               # first in its queue's line
torca ticket move 12 --before 9          # right before ticket 9 of the same queue
torca ticket move 12 --bottom            # after every other ticket of its priority
torca ticket hold 12                     # take it out of the line until 'ticket approve'
```

- **`set`** stores the number. `urgent` is refused while `urgent_priority` is not set in the configuration. A word
  other than `urgent` never makes a ticket urgent: if `urgent_priority` reaches into its band, the word stores the
  highest number below `urgent_priority`, and if it covers the whole band the word is refused (give a number).
- **`move`** places a ticket inside its own queue's line, whatever projects the queue holds; `--before` a ticket of
  another queue is refused, and the answer names both queues. `ticket list` and `ticket show` give a ticket's place
  in its queue's line (`queue_place` in `--json`). The
  ticket takes the priority of the ticket it goes before, so going above a higher band raises its band, and the
  answer says so. A move never makes a ticket urgent: before an urgent ticket (or with `--top` when the line starts
  with urgent ones) it goes to the top of the tickets that are not.
  `--bottom` never changes the priority: the ticket goes after every other ticket of its own priority, so it is
  last of the line unless tickets of a lower priority wait below it.
- Both work only on a `held` or `ready` ticket; for a started ticket they are refused, since they would have no effect
  on its run. A value the ticket already has changes and records nothing.

Each change reads the ticket again inside one store transaction, so a ticket that intake claims at the same moment
is refused rather than changed. It is recorded in the ticket's history (`torca events export --ticket <id>`) with
who made it and the old and the new value; `ticket show` prints the band and who set the priority last and when.
All of them take `--json` and run on the Bridge through the [remote CLI](remote-cli.md) like any other.

A ticket can also carry its tracker's own priority word, which torca's priority follows until a person sets it:
see [the tracker's priority](ticket-queues.md#the-trackers-priority). `set` and `move` end following;
`torca ticket set <id> --follow-tracker` gives it back.

## Why a ready ticket waits

After every pass (not `torca intake --dry-run`, which only prints them), intake stores why each `ready` ticket did
not start, so `torca ticket show <id>` and the web app can tell later:

```text
waiting: look-ahead full (since 2026-06-01T12:00:00+00:00)
```

`ticket show --json` has the same text in `waiting`, and `waiting_code`, `waiting_args`, `waiting_since` and
`waiting_checked_at` (the time of the pass). The cloud ticket record carries the text in `waiting_reason`; it is
sent again only when the text changes, not at every pass. Texts are redacted like the other text fields. Unless the
`tickets` section is shared, an overlap is sent without the path, a `push_to` without its branch and an `other` reason only as `not started`.

Each reason has a code with arguments, set where the reason is found, next to the text (which is the one
`intake --dry-run` prints):

| Code | When | Arguments |
|---|---|---|
| `full` | no free slot or look-ahead | `position`: `first` (nothing this pass took the room), `behind_own_project`, `behind_others`, `behind_queue` with `queue`; `route`, and `runner` when only that runner has no free machine |
| `no_machine` | no host online for the route, or the runner logged out on every host | `route`, `runner` (`null` when no host is online) |
| `machines` | the ticket's queue is bound to machines and none of them takes work ([ticket queues](ticket-queues.md#which-machines-a-queue-may-use)) | `queue`, `machines`, `route`, `hosts` (each matching host → `offline`, `paused`, `draining` or `other_route`; empty when none matches) |
| `paused` | a pause covers the ticket | `scope`, `value`, `until` (`null` until resumed); `queue` for a queue pause |
| `budget` | a budget pause covers it | as `paused`, and `budget`, the budget's text |
| `quota` | the account's quota reserve is reached | `account`, `window`, `utilization`, `reserve`, `until` |
| `cap` | a running cap is reached | `scope` (`queue`, `pool` or `account`), `name`, `limit` |
| `overlap` | its `touches` overlap a ticket in flight | `ticket`, `path` |
| `push_to` | another ticket of the repository is `claimed`, `running` or `retry` and pushes onto the same branch ([fix tickets](writing-tickets.md#adding-a-file-again-and-fix-tickets)); text `waits for ticket 12, which pushes onto BRANCH` | `ticket`, `branch` |
| `max_claims` | `[intake] max_claims_per_pass` is used up | `limit`, and `position` and `queue` when another queue took the room |
| `no_project` | no project matches | — |
| `other` | the resolve, base refresh, claim or submit failed | — |
| `after` | a prerequisite is not `done` | `tickets`, the unfinished ones (the review that counts) |
| `after_pass` | a prerequisite in `after_pass` (or, when a newer review repeats it, the newest of those that is not cancelled) is not `done` with the verdict `pass` (and no plain one is waited for) | `tickets`, the unfinished ones |

A ticket whose several runner steps all wait has the code and arguments of its first step, and `steps`: the
`runner`, `code` and `args` of each step in order.

`waiting_since` is when this code with these arguments began; it stays over the passes while they do not change. The
pass replaces all reasons at once, in one transaction: a ticket that started, was held or was cancelled has none.
When nothing changed, only the time of the pass is written. A pass skipped because the tracker is down keeps the
old reasons and their pass time, so an old `waiting_checked_at` shows they are old. A failure while storing them
is logged and never stops the pass or a ticket from starting.

The reasons live in two store tables, `wait_reasons` and `wait_pass` (store schema 13). The Bridge adds them when
it opens the store after an upgrade, as with every store migration; until its first pass no ticket shows a stored
reason, and `ticket show` falls back to the pause that holds the ticket.

## What starts next, and where

After the same pass, once its submits are done, the Bridge works out a forecast: it runs the planner itself
forward on a copy of its state, so the picture follows the very rule that starts tickets.

```text
copy the state; every running job is expected to end at its start + the usual time of its project
  (the median of the project's last 20 finished runs; with fewer than 3, the pool's median;
   a job already past its usual time: 1 minute from now)
repeat until no ready ticket is left, 200 tickets are placed or 4 hours are covered:
  move the copy's clock to the next expected end (or the end of a pause or quota window); free that slot
  workers pull: each submitted run goes to the least busy host of its route with a free slot
  run the planner on the copy (again while it starts something, as the next passes would)
```

Each ready ticket the copy starts gets a **position** (1, 2, 3 … in order of start, over all projects), a
**likely host** (a guess: workers pull their runs), a **wave** (1 when its slot is free now or is freed by a job
running now, 2 when a job of wave 1 frees it, …) and an **eta**: the time from the pass to its expected start.
Runs submitted earlier that have not started go first. When the pool has fewer than 3 finished runs there are no
times: position and wave only. A ready ticket the forecast did not place keeps only its wait reason.

```console
$ torca plan
forecast of the intake pass at 2026-12-22T10:00:00+00:00
POS  TICKET  PROJECT  LIKELY HOST  ABOUT WHEN
1    42      web      worker-1     ~5 min
2    43      api      worker-2     ~1 h 7 min
times from the pass are guesses (~); hosts too, as workers pull their runs; looking 4 h ahead

not in line:
  44  web  paused: repo:web until resumed
```

`torca plan --json` gives the same with `eta_s` and `starts_at`. The forecast is stored with the reasons of the
same pass, in one transaction (tables `forecast_slots` and `forecast_pass`, store schema 14): per ticket
`position`, `likely_host`, `wave` and `eta_s`; per pass its time, the horizon, the look-ahead, how many tickets were
placed and whether the list was cut at 200. A forecast that fails never fails or delays the pass's submits: the
error is logged and the stored forecast is marked old (`torca plan` says so).

The cloud connector sends one `plan` record (key `current`) with these facts and the list, and sends it again
only when a position, a reason, a host or the minute of an expected start changed, so an idle Bridge sends
nothing ([cloud protocol](cloud-protocol.md)). On a normal machine, 200 tickets and 16 slots take about 0.2 s.

## How good the forecast is

```console
$ torca plan --check
forecasts of the last 7 days: 41
first 3 places started in that order: 30 of 38 (78.9 %)
started in another order: 7
dropped out before all started: 1
not all started yet: 3

in another order:
  2026-12-22T10:00:00+00:00  forecast 42, 43, 44  started 43, 42, 44
```

Of the forecasts of the last 7 days, it counts how often the tickets in the first three places really started
(their next `job.submitted` event) in that order. Only a ticket's first submit after the forecast counts, so a
retry does not change the verdict. A ticket that has not started and can no longer start (it was cancelled, held
again, finished without a submit after the forecast, or is gone) is a person's doing, not the forecast's: it is
left out before the order is compared, and the forecast is then dropped if the rest started in order. A forecast
is out of order as soon as a ticket started before one placed ahead of it that started later or still can (it may
have moved to another queue, or a person changed its place). A forecast whose first places have not all started yet, and all still can, counts
as open, not as wrong; with fewer than three placed, those placed count. The percentage is of the forecasts
judged (all but the open ones). `--json` gives the counts (`in_order`, `out_of_order`, `dropped`, `open`), the
percentage (`in_order_pct`, `null` while none could be judged) and each forecast with its `tickets`, the
`started` ones in the order they started and its `verdict` (`in_order`, `out_of_order`, `dropped`, `open`).

The stored forecast holds the last pass only, so the Bridge keeps a little more for this: table `forecast_tops`
(store schema 23) with the time and the first three tickets of each forecast whose first three places differ from
those of the one before. A pass that changes nothing at the top writes nothing; rows older than 7 days, and all but
the newest 2000, are deleted when a row is added. Forecasts made before the upgrade are not there, so the check
starts empty. Backups and restores keep the table with the rest of the store.

## A busy machine takes no new job

Sixteen jobs that start within seconds all look harmless at first and become heavy together minutes later. So a
worker looks at its machine before it takes any run, at every poll, and measures for itself (the Watchkeeper's
30-s checks are too rare for a burst):

- **Busy: take nothing.** The machine is busy when CPU or memory use of the whole machine (other programs included;
  CPU averaged over about 30 s) is above `busy_above_pct` (default 70 %), and stays busy until both are below
  `resume_below_pct` (default 60 %) ([configuration.md](configuration.md#hosttoml-guards)). A busy worker takes no
  run, not even an overdue one: the runs stay Scheduled in their queue and any other worker can take them. Nothing
  is taken and declined, so waiting for a free machine is not an attempt, not a decline and not an infra failure.
- **One job always runs.** A worker that runs no job takes one run even when its machine is busy because of other
  programs, so that no ticket waits forever. It takes no second one while the machine stays busy.
- **Gradually.** A machine that is not busy starts at most `start_step` new runs at once (default 2). A started run
  counts as *settling* for `start_settle_s` (default 60 s): it may not be heavy yet, and the 30-s CPU average does
  not show it yet. The worker starts no more than `start_step` minus the runs still settling, so the next step comes
  once a CPU and memory window has been measured after the last one. Sixteen runs on an idle machine start in
  eight steps over about seven minutes.
- **Sharing knows.** A host whose report says `busy` gets no share of the waiting runs, and no run is held back for
  it; the free workers take them, a step at a time.

So with two workers, one of them busy, every waiting run starts on the other one. 8 runs on two idle workers still
go 4 and 4, two per step on each.

If the load cannot be measured, it is unknown, and unknown is never busy. If anything else goes wrong while working
this out, the worker takes work as it did before, so the gate never stops it from taking work. `busy_above_pct =
"off"` turns the whole gate off (steps included); the Watchkeeper passes the settings to its worker child, so a
change takes effect when the worker child next starts.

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

A waiting ticket's `model` can be changed with `torca ticket edit <id> --model M` ([changing a waiting
ticket](writing-tickets.md#changing-a-waiting-ticket)); its route is chosen when the ticket is added.
