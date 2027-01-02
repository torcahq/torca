# Ticket queues

New to queues? Read [a queue is one piece of work](feature-queues.md) first; this page is the reference.

A **ticket queue** is a named line of ready tickets, with the policy for that line: its priority, its share and its
limit. People make, name and change queues while work runs, so torca keeps them in the Bridge's store, not in
`torca.toml`.

> **Queues are the one rule.** Priority, share and limit of the queues decide which ticket starts; there is no
> second level of projects. **After an upgrade the order does not change** (see
> [The upgrade to one rule](#the-upgrade-to-one-rule)).

A ticket queue is not one of Prefect's work queues `<route>@<runner>` ([queues](queues.md)); those stay as they are.
A **route** says what a machine must have; a **queue** says in which order and how many.

## What a queue has

| Setting | Values | Default |
|---|---|---|
| name | lower-case letters, digits and single hyphens, starting with a letter; at most 32 characters | made up |
| priority | `high`, `normal`, `low` | `normal` |
| weight | 1 or more; the queue's share is its weight against the weights of the queues of the same priority | `1` |
| max running | a number, or `none` for no limit | `none` |
| machines | `any`, or a list of `host:<name>` and `label:<label>` (see [Which machines a queue may use](#which-machines-a-queue-may-use)) | `any` |
| base | a branch name, or `none`: the base branch of its tickets that name none (see [The base branch](#the-base-branch)) | `none` |
| tags | up to 10 labels (lower-case letters, digits and single hyphens, at most 32 characters each, the rule of host labels); kept sorted, without doubles (see [Tags](#tags)) | none |

Every queue also has an id such as `q_k3x9ab`. It never changes and is never used again. Every command takes a
queue's name, an old name (see [Renaming](#renaming)) or its id.

The names `new`, `all`, `any`, `none`, `queue` and `held` are reserved. `default` is allowed for the catch-all queue only.

## Queues from the routes

When the Bridge reads its config, each route in it gets one queue of the same name, with priority `normal`, weight 1
and no limit. The queue of the route `default` (or, if there is none, of `[defaults] route`) is the internal
[catch-all queue](#the-catch-all-queue). A route added later gets its queue the same way. A route name that is not a
valid queue name is turned into one (`Big_Mem` becomes `big-mem`). A queue that a person renamed or deleted is never brought back.

## How tickets start

Each intake pass chooses in this order:

```text
1. urgent tickets of every queue, by (queue priority, then the order of the line)
2. for queue priority high, then normal, then low:
     repeat: q = the queue of this priority with the lowest  running(q) / weight(q)
             t = the head of q's line (ticket priority, the place a person gave, age, id)
a ticket that cannot start does not stop the ones behind it
```

- Priority between queues is strict; the weights count only between queues of the same priority.
- A queue's `max running` counts its running and submitted jobs.
- A tie between queues that are equally far behind goes to the queue with the larger weight, then to the one whose
  head ticket comes first.
- A repository (the "project" of this page) needs no entry in `torca.toml`: a ticket that names an unknown address
  registers it in the store and joins the queue it names, or the new queue of its call (`torca repo list`,
  `torca repo add`, [configuration.md](configuration.md#torcatoml-reposname)).
- A project has no weight and no limit of its own: its queue has them. To give a project its own share, give it a
  queue (`torca project set <project> --queue <queue>`). A queue that holds several projects is one line.
- `[intake] max_running_total` (all queues together) and a runner's `max_concurrent` stay.
- Nothing that runs or was submitted is stopped or reordered. A machine is never kept idle: when the tickets of a high
  queue cannot use it (another route, a runner that is not logged in, a limit), a lower queue's ticket does.

### Example

Two workers with 4 slots each. The queue `product` (priority normal, weight 2) holds the projects `api` and `web`; the
queue `internal` (priority low) holds `tools`. Ready are 10 tickets of `api`, 3 of `web` and 5 of `tools`.

```
torca queue add --priority normal --weight 2     # torca draws the name, for example `white-snow`
torca queue add --priority low
torca queue assign white-snow --project api --project web
torca queue assign misty-otter --project tools
```

All eight slots go to the tickets of `product`, in the one line of `api` and `web`; `tools` waits
(`behind queue product`). With

```
torca queue set product --max-running 6
```

`product` takes at most six, and `internal` gets the other two for as long as it has work.

### The upgrade to one rule

Before this version two rules chose: the fair share over projects, used until a person made a queue or changed a
queue's priority, weight or limit, and the queue rule with a second level of projects inside each queue. Now there is
the one rule above. The first intake pass of the Bridge after the upgrade (not `torca intake --dry-run` and not
`torca queue list`, which change nothing) works out which rule was in use and changes the
store once; it changes no order:

- **The project rule was in use** (no person ever made a queue or changed a queue's priority, weight or limit): for
  each project that has a ticket held, ready, claimed or running, one queue is made, named after the project (made
  valid as a route's name is), with the weight and max running of the project in effect (a value set with
  `torca project set` before wins over the file), priority `normal`, marked as made by a person. The project is
  stored in it. The new queue takes the machines and base branch of the queue the project's tickets were in, and
  every pause of that queue that is in force (same reason, who and end) is copied to it before any ticket is
  planned. A ticket of such a project that a person had moved to another queue is in the project's queue again, or
  the order would change, unless that queue has other machines, another base or other pauses: then the ticket stays
  where the person put it. A ticket that its own `route` put in such a queue stays there too. A queue that then holds no project and no ticket is **closed**, never deleted; the
  catch-all queue stays the catch-all. Each of these is a queue event of the actor `torca:upgrade`.
- **The queue rule was in use**: the queues stay as they are. The level of projects inside a queue goes: **a queue
  that holds several projects is now one line**, where its projects used to share it by their weights.

Either way, a project's stored `weight` and `max_running` stay in the store and are not used. `torca project set
--weight` and `--max-running` (and `--reset` of them) are refused with a message that names `torca queue set`;
`weight` and `max_running` in `[repos.<p>]` are a warning of `torca config validate`. Runs submitted before the
upgrade count for the queue their ticket is in now, not for the queue in their tag. If the step fails, or the pauses
cannot be read, that pass starts no ticket, says why at error level, and the next pass tries again.

### Why a ticket waits

`torca intake --dry-run` gives a reason for every ready ticket, and the queue when the tickets are in more than one.
`torca ticket show` prints the ticket's queue. The reasons that come from queues are:

| Reason | Meaning |
|---|---|
| `queue <name> is at its limit of <n>` | the queue has `max running` jobs running or submitted |
| `paused: queue <name> until <time>` | the queue is paused (`torca pause queue:<name>`) |
| `behind queue <name>` | a ticket of that queue took the last free slot: a queue of higher priority, or one of the same priority that is further behind its share |

## When a queue starts nothing

A queue can wait for hours behind others, or on a limit nobody remembers. The Bridge then sends one `queue_idle`
notice (a warning) that names the queue, how many of its tickets could start, since when it started none, and the
most common stored wait reason of those tickets: `limit reached`, `queue paused`, `paused`, `budget reached`,
`no machine`, `none of its machines takes work`, `machines full` or `behind queue <name>`.

- A ticket **could start** when it is `ready` and waits for no other ticket: every ticket in its `after` is `done`,
  and its stored reason is not `after`, an overlap or `push_to`. The tickets that wait for another ticket are those the
  `work_stuck` notice speaks for ([operations](operations.md)), so the two never name the same tickets; both can
  come in the same pass.
- The wait begins at the latest of: the queue's last start, the time its oldest such ticket could start (its own last
  change of state, when its newest prerequisite was done, or when a person's change moved it to this queue), the end
  of the queue's last hold (below) and the last start of the Bridge. A pass counts as a start when no pass ran before
  it (just upgraded) or the last one is more than 30 minutes and three `[reconcile] interval_s` ago (the Bridge was
  off); it is marked with `reconcile.queue_idle_ended`, queue `*`, `why` `bridge_start`. So the time a person held the
  queue, or the Bridge was off, does not count, and the first pass after an upgrade sends nothing at once; a quick
  restart, a slow pass, or a comment on a ticket does not reset the wait. Each pass runs in a new process, so the time
  of the last pass is kept in the store (table `queue_idle_pass`, one row; store schema 23), not as an event: a pass
  in between writes no event and sends nothing to torca Cloud. The notice comes when the wait is longer ago than
  `[reconcile] queue_idle_after_s` (default `6h`; `0` switches it off).
- One notice per episode, not per pass: the next comes only after the queue started something or had nothing that
  could start. A pause or a restart of the Bridge in between does not send it again. The Bridge keeps this in its
  events (`reconcile.queue_idle`, and `reconcile.queue_idle_ended` when an episode ends), so a restart does not send
  it again.
- Nothing is sent while a person paused `all` or the queue, or while a tracker or forge outage pause holds; such a
  pause is a hold, and the wait starts again at the first pass after it ends. A ticket of a project a person
  paused does not count; when it leaves the queue with no other ticket that could start, that is a hold too, so a
  short project pause does not send the notice again. A pause set by a budget or a quota does not silence it: that
  is a limit someone may have forgotten. A failed read of Prefect or of the store sends nothing; the next pass
  looks again.
- Each pass reads the ready tickets that wait for no other ticket (without their text), their stored reasons and
  the few `reconcile.queue_idle*` events; it reads the starts only for a queue whose wait is already long enough,
  newest first and back to the start of that wait. On a store with 5,000 tickets and 60,000 events a pass with
  nothing to report takes about 10 ms.
- The notice reaches torca Cloud like the other notices, as its event ([cloud protocol](cloud-protocol.md)).

`torca plan --check` tells how well the forecast guesses what starts next ([work queues](queues.md#how-good-the-forecast-is)).

## Pausing a queue

```
torca pause queue:nightly
torca resume queue:nightly
```

A repository can be paused with `repo:<name>` (`torca pause repo:api`); the old form `project:<name>` is accepted
and shown as `repo:`. Workers of an older version still read `project:<name>`: the pauses are sent to them in that
form for as long as `min_worker_version` lets them serve (see `WIRE_REPO_KIND` in `torca.contracts.pauses`).

A paused queue starts nothing; the other queues go on, and its running jobs finish. The pause is kept with the queue's
id, so it holds after a rename; `torca status` shows it with the queue's present name. Older workers never see a queue
pause: it is kept apart from the other pauses (`queue_pauses` in `torca_pauses`), so no newer `min_worker_version`
is needed.

## Budget windows of a queue

```
torca queue set api --budget-day-usd 10 --budget-day-jobs 40
torca queue set api --budget-month-usd none
```

A queue may have a cap on the dollars and the finished jobs per day and per month (`none` is no cap; the arithmetic,
the windows and the pause are those of [budgets](budgets.md)). A job counts for the queue its ticket is in now. When a
cap is reached the Bridge pauses that queue until the window ends (a pause of reason `budget`, `set_by = "budget"`),
and its tickets wait with `queue api is over its day budget` (`month` for a month window). The other queues go on;
`torca resume queue:api` starts it early, as for any pause. The overall `[budget]` stays and pauses every queue.
A project's own `[projects.<p>.budget]` is ignored (`torca config validate` warns); at the upgrade the windows of a
project are copied once to the queue made for it when that queue holds only that project (one `set` event of
`torca:upgrade`). Each change is one `set` event with who, when, old and new value; the same value writes nothing.

## The line of a queue

`torca ticket move <id> --top|--bottom|--before <id>` orders a held or ready ticket inside **its queue's** line,
whatever projects the queue holds; `--before` a ticket of another queue is refused with both queue names. The order
is the one the planner takes: priority, then the place `move` gave, then age, then id, across all projects of the
queue. `ticket list` and `ticket show` give the place in the line (`queue`, `queue_place`). Places stored before are
kept as they are: the planner already read them as one line per queue, so no queue changes its order (store migration
27 adds the budget columns and changes no place).

## Which machines a queue may use

```
torca hosts label add worker-2 gpu big
torca hosts label rm worker-2 big
torca hosts label list
torca queue set gpu-work --machines host:worker-1,label:gpu
torca queue add --machines label:big
torca queue set gpu-work --machines any
```

A queue takes any machine unless a person gives it a list. A host matches when its name or one of its
labels is in the list; a list needs at least one entry. Labels are lower-case letters, digits and single
hyphens (at most 32), set by a person and kept in the Bridge's store; a label of a host that is offline
or was forgotten is kept. Every change of a host's labels is one host event (who, when, the old and the
new labels); `queue set --machines` is one queue event like the other settings. The same value again
writes nothing. All of it takes `--json` and works through the [remote CLI](remote-cli.md).

Setting machines changes only where tickets may run, not their order.

**The workers keep the binding.** Workers pull their runs ([queues](queues.md#how-waiting-jobs-are-shared)),
so the Bridge cannot place a run itself:

- Every run of a bound queue is submitted with the tag `torca-machines` next to `torca-queue:<id>`:
  the first run from intake, the next run of a ticket (retry) and the run the
  reconciler submits for a claim without a run. Runs submitted without a ticket queue (old batch train
  jobs) are never marked.
- The Bridge publishes the bindings and the labels in the Prefect variable `torca_machines` when they
  change and again at every intake pass, as it publishes the pauses. Workers read it at every poll that
  finds runs, so a change needs no restart and stops no running job. A run already submitted but not
  started follows the new binding (also one submitted before its queue was bound).
- A worker never takes a run of a bound queue that it does not match, not even an overdue one. A host
  that does not match is not a peer for that run, so no worker waits for it.
- The variable lists every queue: a bound one with its selectors, the others (and deleted ones) with
  `null`. A worker that cannot read `torca_machines`, or finds no such variable, leaves every marked
  run in its queue and takes the other runs as before. A marked run of a queue the variable does not
  list (bound after the variable was last written) is left alone too: "not published yet" is not "no
  longer bound".
- When an intake pass cannot publish (or confirm) the variable, the tickets of bound queues are not
  started in that pass; they wait with code `machines` (argument `published: false`) and the text
  `queue <name>: which machines it may use could not be published to the workers; tried again next
  pass`. The other queues start as before.

**Planning.** Intake and the forecast count, for a ticket of a bound queue, only the free slots of the
matching hosts, and its likely host is one of them. Each bound queue has a look-ahead of its own
(`[intake] lookahead`), so it neither uses up nor is kept from the look-ahead of the other queues.
So the runs waiting in all can be up to `lookahead` more for each bound queue than without bindings. Runs
of other queues are counted on other hosts where they can, so no free slot is left unused or counted
twice.

**No machine.** When no matching host takes work (offline, paused, draining, on other routes, or the
list matches no host), the queue's tickets wait with code `machines` and a text such as
`queue gpu-work: no machine of host:worker-1 takes work (worker-1 offline)`. Nothing moves to another
machine by itself: change the list or bring a machine back.

**Old workers.** A worker of a torca before 1.5.12 (1.5.11 and older) does not know bindings and would take such runs
anywhere. So `--machines` with a list is refused while any worker with a fresh host report (90 s) runs
an older torca; the error names it and its version: upgrade it first (`torca worker upgrade`). A
worker that was offline and comes back old after a queue was bound takes the queue's runs like any
other run until it is upgraded; the Bridge does not stop it (`min_worker_version` is not raised for
this, because the binding lives in the store, not in the config). Upgrade every worker, also the ones
that are offline, before you bind a queue.

## The base branch

A ticket's base branch is the branch its job clones from and its pull request targets. It belongs to the work, not to
the repository, so a second line of work on one repository (a milestone or a release branch) needs no second project.
One function works it out, and the job spec, the pull request's target, `ticket show`, the forecast and the landing
watch all use it:

1. the ticket's own `base` (`torca ticket add --base B`, `"base"` on a `--json -` line, `base` on a ticket of a
   [story file](writing-tickets.md)), else
2. the base of the ticket's queue (`torca queue add|set <q> --base B`; `--base none` clears it; the `queue` object of
   a hand-over takes `base` when it makes the queue), else
3. the project's `base_branch`, else the repository's default branch, which the Bridge reads once before the first ticket runs.

`torca ticket show` says where the value came from, for example `release/2 (queue rel)`, `milestone/7 (ticket)` or
`main (project)`.

- **A ticket keeps its base.** The base it resolved to from its own value or its queue's when it was first claimed
  stays, also when the ticket is retried or in review: changing the queue's base later does not move a running or
  reviewed ticket. A ready ticket that was never claimed follows the change. `torca ticket requeue --reset` takes the
  base again.
- **Nothing is pushed to the base.** The worker clones from it and opens a pull request against it, as before.
  `push_to` is unchanged and independent.
- **A base that is not on the remote** ends the job with its own cause (`base_missing`), and the ticket is blocked at
  once with a text that names the branch. It is not retried. Create the branch, then `torca ticket requeue <id>`;
  or change the queue's base, then `torca ticket requeue --reset <id>`.
- **The landing watch and the overlap check compare tickets of one repository and one base.** Two tickets with the
  same `touches` on different bases of a repository run together; on the same base they do not.
- **A base is changed with a queue event** (who, when, old and new value); the same value writes nothing. A base does
  not change the order.

torca no longer pauses a repository when several tickets fail verify the same way. When three tickets of one repository
fail verify with the same command and status on the same base commit, it sends one `verify_pause` notice that names
them and tells what to check; the repository keeps running. A `repo:<name>` pause that an earlier version made stays
until a person runs `torca resume repo:<name>`. A failed ticket is handled as any failed ticket.

## Running jobs and restarts

Every job run gets the tag `torca-queue:<id>`. After the Bridge restarts, the running and submitted jobs count for
their queue by this tag; a run without it (submitted before this version) counts for its
ticket's present queue.

## Which queue a ticket is in

1. the queue a person moved the ticket to (`torca queue assign <q> --ticket <id>`), or that the ticket named when it
   was added (`"queue"`, `--queue`; it is the same record), or the new queue that its call made for it (every call
   that adds tickets without a queue makes one, see [writing tickets](writing-tickets.md#a-queue-with-a-generated-name)),
   else
2. its project's queue (`torca queue assign <q> --project <p>`), else
3. the queue made from its route, else
4. the catch-all queue.

A new ticket is always in 1, or in 2 when a person gave its repository a queue. Steps 3 and 4 only decide for
tickets that exist without a queue of their own (made before this rule) and tickets that reach the store another way.
After an upgrade the waiting tickets stay in the queue they are in, so the order does not change.

## Commands

```
torca queue list
torca queue list --all
torca queue show gpu
torca queue add
torca queue add --priority low --weight 2 --max-running 1
torca queue add --tag checkout --tag q1
torca queue tag add overnight design
torca queue tag rm overnight design
torca queue list --tag checkout --tag q1
torca queue set nightly --max-running none
torca queue set nightly --base release/2
torca queue set nightly --base none
torca queue assign nightly --project api --project web
torca queue assign overnight --ticket 42
torca queue rm nightly
torca queue restore nightly
torca queue close overnight
torca queue reopen overnight
```

Each takes `--json`, and works through the [remote CLI](remote-cli.md) (`torca --on <bridge> queue list`).

- `list` shows each open queue's name, priority, share, limit, projects, and its running, ready and held tickets.
  `--all` also shows the [closed](#closing-a-queue) queues, marked `(closed)`.
- `list --tag T` shows only the queues that have the tag; repeat it and a queue needs all of them. A closed queue is
  found with `--all` only.
- `BLOCKED` counts the queue's tickets in the state `blocked`. `STUCK` counts its ready tickets that wait, directly or
  through other tickets, for a ticket that is blocked or cancelled, that does not exist, or that is in a cycle (a ticket
  behind a held one is not stuck). A queue with either count above 0 shows `needs attention` after its name in
  `list`, and `attention: needs attention` in `show`. `show` also names up to 10 tickets that hold the queue up, with
  the command that helps (`torca ticket requeue <id>`, or `torca ticket edit <id> --after ...` to drop a cancelled
  prerequisite). `--json` has `in_review`, `blocked`, `stuck` and `needs_attention`.
- `show` adds the queue's id, route, how it was made, old names and its history; it works for a closed queue.
- `add` without a name makes one up from an adjective and a noun, such as `misty-otter`.
- `assign --ticket` moves a ticket only while it is held or ready.
- `torca ticket edit <id> --queue <q>` moves a held or ready ticket to an existing queue like `assign --ticket`, with
  the other fields of the ticket ([changing a waiting ticket](writing-tickets.md#changing-a-waiting-ticket)); it never
  makes a queue.

Every change is one queue event (who, when, what, the old and the new value), shown by `show`. A change to the value
a queue already has writes nothing.

## A project's queue

A project is now called a [repository profile](configuration.md#torcatoml-reposname) in the words people read (`[repos.<name>]`
in `torca.toml`, `torca repo list|show|fold`); `torca project` stays as an alias for this release, and the name is
still the stored key of the tickets. To join two profiles of one repository into one queue, use
`torca repo fold <old> --into <repo> --queue <q>`.

```
torca project list
torca project show api
torca project set api --queue overnight
torca project set api --reset queue
```

Each takes `--json` and works through the [remote CLI](remote-cli.md).

- A project has no share and no limit of its own: its queue has them (`torca queue set <q> --weight N
  --max-running N|none`). `torca project set --weight` and `--max-running` are refused with a message that names
  `torca queue set`; so is `--reset weight` and `--reset max-running`. A `weight` or `max_running` set before is kept in
  the store and not used. `weight` and `max_running` in `[repos.<p>]` of `torca.toml` are a warning of
  `torca config validate`, and not used.
- `--queue` is the same change as `torca queue assign <q> --project <p>`; `--reset queue` takes the stored queue
  away, so that the project's tickets go by their route again.
- `list` marks a stored queue with `*`; `show` prints the queue, the counts and the history.
- A project's queue change is one queue event (who, when, the old and the new value), as for `queue assign`. A change
  to the value already there writes nothing.

`torca intake --dry-run` names the limit that holds a ticket back, such as `queue api is at its limit of 2`.

## Renaming

torca names queues, so `torca queue rename` is refused for every queue; tags describe a queue. A name from an earlier
rename keeps working for its 30 days, in every command and in a hand-over.

## The catch-all queue

There is no default queue to see or choose. Inside, the store keeps one catch-all queue for the tickets that have no
queue of their own, and it cannot be deleted. `queue list` and the cloud record leave it out while it has no ticket
that is not done or cancelled; so does `queue list` for the queue made from a route (`queue list --all` shows
them). `queue add --default` and `queue set --default` are refused, and so is naming it for a new ticket, a waiting one
or a repository. Every new ticket is in a queue made for its call, or in one its sender named, or in the queue a person
gave its repository.

## Closing a queue

A planner's hand-over can make a queue for each piece of work (`ticket add --queue`, see
[writing tickets](writing-tickets.md#handing-tickets-over-with-their-queue)). When the work is done the queue is
closed, so a list of dead queues does not hide the live ones.

- **How a queue was made.** A queue remembers it (`made by` in `show`; `origin` in `--json`): `handover` when a new
  ticket named a queue that was missing, `person` for everything else: `torca queue add`, the web request, a queue
  made from a route, and every queue that existed when the Bridge was upgraded.
- **It closes by itself** at a reconcile pass (the step `queue_close`) when the queue was made by a hand-over and
  every ticket in it is done or cancelled. A ticket in any other state keeps it open: held, ready, claimed, running,
  in review, blocked or waiting for a retry (a ticket in `retry` can be cancelled with `ticket cancel`; a `blocked` one can be cancelled with `ticket cancel` too, or put back with `ticket requeue`). A queue
  without any ticket closes too. The catch-all queue, a queue a person made, a queue made from a route and
  a queue with a project stored in it (`queue assign --project`) never close by themselves.
- **Closing** sets `closed_at` and writes one `close` event. Nothing is deleted: its settings, history and tickets
  stay. A paused queue that closes keeps its pause. The queue's name stays taken.
- **A closed queue** is left out of `torca queue list` and has no share: the share of the other queues is worked out
  without it. `queue list --all` shows it; `queue show` works.
- **It opens again** when a ticket is added to it (a hand-over that names it says `created: false` and keeps its old
  settings) or moved into it, and at a pass when a ticket of it is in any state but done or cancelled (a
  ticket of a project or route that points to it, or one that was unblocked). A queue that an older torca closed
  with a blocked ticket in it opens at the first pass after the upgrade. `torca queue reopen <q>` opens it by
  hand. Each is one `reopen` event; opening an open queue writes nothing. A queue a hand-over made closes again
  when its work is done again, also after `reopen` by hand with no ticket in it.
- **`torca queue close <q>`** closes any queue by hand but the catch-all queue. It is refused while the queue has a
  ticket that is not done or cancelled, and writes nothing for a queue that is closed already. A person-made queue
  closed this way stays closed until a ticket comes to it or `queue reopen`.

## Deleting and restoring

`torca queue rm <q>` deletes a queue. It is refused while the queue has a ticket that is not done or cancelled; the
message names `torca queue assign <q> --ticket <id>` and `torca ticket cancel <id>`, and nothing changes. The projects
stored in the queue go back to their route. Finished tickets keep pointing at the deleted queue, so `ticket show`
still names it and its record stays true. Running jobs are not touched.

`torca queue restore <q>` within 7 days brings back the queue's id, name and settings and the projects that were in
it. The name stays reserved in that time.

## The tracker's priority

A tracker's priority says how much the work matters; torca's `priority` says when a ticket gets a machine. A ticket
keeps them apart: `tracker_priority` is the tracker's own word (such as `P1` or `High`, at most 64 characters),
stored exactly as given and never changed by torca, and torca never writes its priority back to a tracker.

Each project maps the tracker's words to torca's 0 to 100 in `torca.toml`:

```toml
[repos.api]
# The tracker's word (matched ignoring case and surrounding spaces) -> torca's priority.
tracker_priorities = { Highest = 100, High = 80, Medium = 50, Low = 20, Lowest = 10 }
```

A word not in the map gives 50. **A mapped value never reaches Urgent:** it is cut to one below
`[intake] urgent_priority`, so with the default 100 the word mapped to 100 gives 99. Only a person makes a ticket
urgent. When `urgent_priority` or the map changes later, every held or ready ticket that follows its tracker takes
the new value at the next intake pass, with one ticket event each. The pass reads those tickets first and takes
the store's write lock only when one of them is to change.

**Follow or override.** A ticket added without `priority` follows the map (`follows_tracker`), also when the tracker gives
its first word later; until then its priority is 50. An explicit `priority` given when the ticket is added stands as before. Once a person sets the
priority (`ticket set --priority`, `ticket move`, or a request from the web app), a later tracker change updates
`tracker_priority` only. That holds also when the person picks the priority or place the ticket has already: on a
following ticket that ends following, with one event naming who chose; the same call again changes nothing.
Before the tracker's first word such a choice writes nothing, and a later word is stored but not followed.
`torca ticket set <id> --follow-tracker` gives the priority back to the tracker. A tracker or map change that gives a
following ticket another priority puts it among the tickets of that priority by age, as a new ticket.

```sh
torca ticket add "Fix login" --repo api --external-ref JIRA:API-7 --tracker-priority P1
# The tracker sends the ticket again with a new word: the update path.
torca ticket add "Fix login" --repo api --external-ref JIRA:API-7 --tracker-priority P0
torca ticket set 12 --tracker-priority P2        # the same, by ticket id
torca ticket set 12 --follow-tracker             # follow the tracker again after a person's choice
```

`--tracker-priority` is also a key of `ticket add --json -` lines and of story files. A tracker change to a held or
ready ticket writes one ticket event with who, the old and the new word and priority; on a claimed or later ticket
it is stored and has no effect on that run. The same word again writes nothing. A person's change and a tracker
sync at the same moment each run in one store transaction: the person's priority stands either way.
`ticket show` and `ticket list --json` give `tracker_priority`, `follows_tracker` and `tracker_differs` (torca's
priority is not what the map gives for the word).

**After the upgrade nothing changes:** tickets from before have no tracker priority and do not follow one, and a
ticket without a tracker's word is added, ordered and started exactly as before. A ticket from before does
not start following when a tracker word arrives later; `--follow-tracker` makes it.

## From the web app

A Bridge connected to torca Cloud sends its queues to the web app (record `tqueue`: settings, share,
counts, pause, budget windows and their use, old names, `closed_at`, `origin` (how it was made), and a deleted queue while it can be restored), and each ticket's and project's
queue, and each project's queue. With `[cloud] queue_actions = true` the web app can also
add, set, rename, delete, restore, assign, pause and resume queues, and set a project's queue
(`queue.assign`; `queue.set` takes the weight, limit, base and the four budget windows, null for none; `project.set` of an older web app is refused and says the setting moved to the queue); each request runs the same code as the command and the history names
`cloud:<member>`. Only an account's administrators may do that, and the Bridge trusts the service to check
it: see [cloud](cloud.md#queue-actions). A ticket record carries `tracker_priority` and `follows_tracker`, and
`ticket.set_priority` with `follow_tracker: true` gives a ticket's priority back to its tracker
([protocol](cloud-protocol.md)). `queue.add` and `queue.set` take `base`; the record `tqueue` carries `base`, and
the record `ticket` the `base` its job uses.

## Tags

The name of a queue is two random words, so it does not say what the work is. Tags do: `checkout`, `q1`, `design`.

- A queue has at most 10 tags, each lower-case letters, digits and single hyphens, at most 32 characters. They are kept
  sorted and without doubles.
- Set them with `torca queue add --tag T` (repeatable), `torca queue tag add <queue> TAG...` and `torca queue tag rm
  <queue> TAG...` (any queue; a closed queue can be tagged and stays closed), or with a hand-over that makes the queue:
  `queue: {tags: [checkout, q1]}` in a story file or a `ticket add --json -` line, or `ticket add --queue new --tag
  checkout`. For a queue that exists the tags of a hand-over are not applied, and the answer says `settings_kept`, as
  for the other details. An invalid tag, an 11th tag or a tag of more than 32 characters is refused, and a refused
  hand-over leaves no queue.
- Each change is one `tag` queue event with who, when, the old tags and the new ones. The same tags again write nothing.
- They show as a column of `queue list`, a line of `queue show`, `tags` (always a list) in `--json`, in the MCP tool
  `queues_list` (which also takes `tag`, a list: all must match), and in the cloud record `tqueue` (`tags`, optional,
  empty by default).
- **Tags never decide anything.** The planner, the forecast, budgets and closing do not read them; two queues that
  differ only in their tags behave the same.

## Backups

`torca backup` and `torca restore` keep the queues, their machines, the host labels and the values set with
`torca project set`: they are part of the store (store schema 22 adds `queues.machines`, `host_labels` and
`host_events`; schema 24 adds `tickets.base`, `tickets.base_pin`, `tickets.base_pin_from` and `queues.base`; schema 25 adds
`queues.origin`, which is `person` for every queue that exists then, and `queues.closed_at`; the migration of the
tags adds `queues.tags`, empty for every queue that exists then). A ticket
that was claimed before the upgrade keeps resolving to its project's base.
