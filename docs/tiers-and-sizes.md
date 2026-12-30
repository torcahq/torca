# Tiers, sizes and kinds

They are gone. A ticket names its `model`, or takes the model of its project, or of `[defaults]`; the same holds for
`timeout_s`, `max_turns`, `budget_usd`, `runner` and `route`. See
[Which model a ticket takes](configuration.md#which-model-a-ticket-takes).

- Instead of a tier, give the ticket (or its project) a `model` and, if needed, a `runner`.
- Instead of a size, give `timeout_s`, `max_turns` and `budget_usd`. `[defaults] budget_usd` gives every ticket a
  default cost cap, as `[defaults] size` could.
- Instead of a kind label, give the project the settings its tickets need.
- The fallback chain (`allow_downgrade`, `retry_on_next`, `budget_factor`) is gone; a ticket runs with one runner.
  The pause of an account and the quota reserve stay: see [accounts.md](accounts.md).

Old files still load, with a warning for each setting that is ignored.
