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
| `retry_on_next` | `false` | reserved: retrying a failed run on the next step (not used yet) |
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
text view shows only the first. For now a job still runs on the first step; choosing a later step at hand-out comes
with the next change.
