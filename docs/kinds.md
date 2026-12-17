# Ticket kinds

A kind says what sort of work a ticket is, and gives it a default tier. Add the label `kind:<name>` to a ticket and
it runs with the tier of that kind, so you do not have to choose a tier for each ticket.

```toml
[tiers.standard]
describe = "Everyday changes"
chain = [{ runner = "claude", model = "sonnet" }]

[tickets.kinds]
feature = { tier = "standard", describe = "New behaviour" }
```

```sh
torca ticket add "Add CSV export" --repo app --label kind:feature
```

| Table | Key | Meaning |
|---|---|---|
| `[tickets.kinds]` `<name>` | `tier` | **required**: the default tier; must name a `[tiers.<name>]` table |
| `[tickets.kinds]` `<name>` | `describe` | what belongs in this kind, shown by `torca ticket guide`; default `""` |
| `[tickets.label_prefix]` | `kind` | how a kind label begins; default `"kind:"` |

A ticket's kind is its first label that begins with the prefix. A kind that is not in `[tickets.kinds]` is an error,
like an unknown tier: the ticket waits, with the reason `unknown kind`. This also applies when `[tickets.kinds]` is
empty, and when the ticket names its own tier.

## Precedence

From lowest to highest:

1. `[defaults]`
2. the project
3. the tier of the ticket's kind
4. the ticket's own `tier` and `size`
5. the ticket's explicit keys (`model`, `runner`, `timeout_s`, `max_turns`, `budget_usd`)

So the tier of a kind beats a `model` or `tier` that the project sets, and a ticket's `tier` beats its kind.
`torca ticket show <id>` names `kind` as the layer of the tier when the kind set it, and `kind.tier` as the layer of
the runner and model. See [Tiers and sizes](configuration.md#tiers-and-sizes).
