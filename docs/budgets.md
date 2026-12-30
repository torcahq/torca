# Budgets

A budget caps how many jobs finish, and how many US dollars they cost, per day or per month. When a cap is
reached, intake pauses the queue (or every queue, for `[budget]`) until the window ends. The caps of a queue are
set with `torca queue set`; a project has no budget of its own.

```toml
[budget]
window_tz = "Europe/Berlin"   # whose midnight starts a day or month; default "UTC"
assumed_cost_usd = 0.50       # what a run that reported no cost counts as; default 0.0
day = { max_jobs = 40 }       # all projects together
month = { max_usd = 300 }

```

```sh
torca queue set api --budget-day-usd 10 --budget-day-jobs 3
torca queue set api --budget-month-usd 200 --budget-month-jobs none   # none removes a cap
```

A queue has four caps: `--budget-day-usd`, `--budget-day-jobs`, `--budget-month-usd` and `--budget-month-jobs`
(a number, or `none`). `torca queue show` prints each window with what it used. Setting the value a queue has
already writes nothing; a change is one `set` event of the queue with who, when, and the old and new values. The
web app changes them with the `queue.set` request.

A repository's `[repos.<name>.budget]` (before: `[projects.<p>.budget]`) is not used any more: `torca config validate` warns of it. When the Bridge is
upgraded, the windows of a project are copied once to the queue made for it, when that queue holds only that
project (the default queue too). When the queue holds several repositories the windows cannot be copied: the Bridge
logs a warning that names the repository, the queue and the command that sets a budget. A job counts for the queue its ticket is in now.

Every `max_jobs` and `max_usd` is optional; one that is not set is no cap. `window_tz` and `assumed_cost_usd` are
read from `[budget]` only.

## What counts

- A **window** is a calendar day or month in `window_tz`: it starts at local midnight (on the first of the month)
  and ends at the next one, so a day across a DST change is 23 or 25 hours long.
- A job counts once its run has **finished** (a `job.finished` event in the Bridge store), in the window its run
  finished in. Runs that ended `declined` or `cancelled` do no billable work and do not count. Jobs that are still
  running do not count yet, so the last pass before a cap is reached can start more jobs than the cap leaves.
- The cost is what the runner reported. A run under a subscription login reports none and counts
  `assumed_cost_usd`.

## When a budget is reached

Before it plans, each intake pass counts every cap. A cap is reached when the usage is at or above it. Then intake:

1. adds a pause of the scope — `queue:<id>` for a queue's windows, `all` for `[budget]` — with reason
   `budget`, `set_by = "budget"`, and `until` the end of the window. The note says why, for example
   `queue api is over its day budget; set at 3 jobs, 1.50 usd`;
2. stores a `budget.paused` event with the usage it paused at;
3. sends one `budget_reached` notice per scope and window (dedup key `budget:<scope>:<window>:<window start>`),
   whatever the `[notify] cooldown`.

The tickets of that scope wait with a reason that starts with the budget's text, for example
`queue api is over its day budget; paused: queue api until 2026-06-01T22:00:00+00:00`. The pause is an ordinary
one: `torca status` lists it, and it ends by itself when the window ends. The other queues go on.

If a pause of the scope already holds (a manual pause, a quota pause), intake leaves it alone and tries again on a
later pass.

## Resume early

`torca resume queue:api` removes the pause as for any other pause, and jobs start again. Intake does not pause
the scope again in the same window until the usage grows: once one more job of the scope finishes, the cap is
reached again and the scope is paused again, without a second notice. Raise the cap in the configuration to let
more jobs through for good.

## See the usage

```console
$ torca status --budgets
Budgets:
  SCOPE        WINDOW  JOBS   USD          RESUMES AT
  all          day     12/40  6.20/-       -
  all          month   180/-  92.40/300.00 -
  queue:api    day     3/3    1.50/10.00   2026-06-02T00:00+02:00
```

`RESUMES AT` is set when the cap is reached: it is the end of the window. `--json` prints the same rows with the
window bounds. The command reads the Bridge store only.

The metric `torca_budget_used{scope, window, unit}` (`unit` is `jobs` or `usd`) has the same numbers; it exists only
when a budget is configured.
