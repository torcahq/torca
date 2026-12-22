# Tier chains

A tier (see [Tiers and sizes](configuration.md#tiers-and-sizes)) names an ordered `chain` of steps. Each step is a
runner and a model. The first step is the agent that normally takes the ticket; the steps after it are the agents of
the same tier that can take it instead when the first is paused, busy or has no machine.

```toml
[tiers.high]
describe = "Protocols, security, concurrency, git plumbing"
chain = [
  { runner = "claude", model = "opus" },
  { runner = "codex", model = "gpt-5", budget_factor = 0.5 },
]
allow_downgrade = true

[tiers.standard]
describe = "Everyday changes"
chain = [{ runner = "claude", model = "sonnet" }]
```

| Key | Default | Meaning |
|---|---|---|
| `chain` | **required** | 1 to 5 steps; each `runner` is a `[runners.<name>]` and appears at most once |
| `chain[].runner`, `chain[].model` | **required** | the runner and model of the step |
| `chain[].budget_factor` | `1.0` | the step's budget is the size's `budget_usd` times this; must be above 0 |
| `allow_downgrade` | `false` | after this tier's own steps, the steps of every tier below it follow |
| `retry_on_next` | `false` | after a counted failure, the next run starts at the step after the one that failed |
| `describe` | **required** | what belongs in this tier |

## Order of tiers

The `[tiers.<name>]` tables are ordered as they appear in the file: the first is the strongest. With
`allow_downgrade = true`, a ticket in `high` above may also go to the steps of `standard`, and of any tier after it,
in that order. Only the flag of the ticket's own tier counts.

## How the steps are resolved

The steps of a ticket are the chain of the tier that chose its runner, each step taking that tier's place in the
layers. So a project or ticket key such as `timeout_s` or `budget_usd` still beats every step, as it beats the
first.

- A ticket that names `runner` or `model` (for example `torca ticket add --runner …`) has exactly one step: no
  fallback.
- A layer that pins `model` above the tier (for example a project's own `model` under a `[defaults]` tier) gives
  one step: the pinned model fits only the first step's runner.
- A runner that no tier chose (a layer's own `runner` key) gives one step too.
- `budget_factor` scales only a budget that a size set; a `budget_usd` key is a cap someone chose and is kept.
- A budget is passed only if the step's runner enforces budgets, so steps of one chain may differ there.

The `--json` output of `torca ticket show` and of the story import report lists every step in `resolved.steps`; their
text view shows only the first.

## Fallback at hand-out

Intake chooses the step when it hands a ticket out, never later: a job that is running stays on its step, and a step
is never changed inside a run. For each ready ticket the steps are tried in order, and the first that can start now
is taken. A step is skipped when:

- a pause covers it (`all`, the project, its runner or its `account:<provider>/<label>`);
- its account is at the quota reserve (`[quota] reserve`) or at `max_concurrent`;
- no fresh host for the ticket's route has its runner logged in, or those hosts have no free slot left (their slots
  and the look-ahead are shared with the other routes on the same hosts, see
  [Work queues](queues.md#how-many-runs-intake-submits)).

The steps of lower tiers (`allow_downgrade`) come after all of the tier's own steps, so they are only taken when none
of those can start. The first run that goes to such a step adds one comment to the ticket, for example
`ran on tier light: claude: paused: runner:claude until resumed. …`, naming the runner and model it used.

A ticket that no step can take waits, and `torca intake --dry-run` gives the reason of every step:

```text
tickets/42  claude: paused: account:anthropic/main until resumed; codex: no free machine for runner codex on route default
```

The project's and the pool's running caps and the overlap with tickets in flight do not depend on the step: they hold
the ticket whatever step is free. The `job.submitted` event of each run (`torca ticket show`) records the `tier`, the
step's index `tier_step` and the `runner`.

### Retry on the next step

With `retry_on_next = true` on the ticket's own tier, a counted failure (a failed task or a timeout that is retried)
starts the next run at the step after the one that failed. The report pass records that step as `failed_step` in the
next run's `job.submitted` event, and later runs of the ticket (an intake hand-out after a decline, for example) start
after it too. When the step after the failed one belongs to a lower tier (`allow_downgrade`), the report pass adds the same
one-time ticket comment as a hand-out does, for example `ran on tier light: run 2 failed on tier step 1 …`. After a
failure on the last step, the next run starts at the first step again. Infrastructure failures,
declines and quota stops do not move the ticket along the chain: the next run keeps the step order it had.

A retry submitted by the report pass goes straight to its step's queue; when that step is paused, the worker declines
the run and the next hand-out falls back as above.

