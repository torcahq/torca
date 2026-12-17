# Quota accounts

A quota account is the subscription or API account a runner's agent uses. torca names it
`<provider>/<label>`:

- `provider` comes from the runner type: `anthropic` for `claude_agent`, `openai` for `codex_cli`, `google` for
  `gemini_cli`, `shell` for `shell`, and the type itself for a runner that declares none (`fake`).
- `label` is `[runners.<name>] account`, `main` by default.

```toml
[runners.claude]
type = "claude_agent"

[runners.claude-sonnet]       # same subscription as `claude`, another model
type = "claude_agent"
max_concurrent = 3

[runners.claude-team]         # a second subscription
type = "claude_agent"
account = "team"

[runners.codex]
type = "codex_cli"
```

Here `claude` and `claude-sonnet` share `anthropic/main`, `claude-team` is `anthropic/team` and `codex` is
`openai/main`.

## Quota pauses

When a run ends with `quota_exhausted`, the Bridge pauses its account: `account:anthropic/main`. Every runner on
that account waits until the limit lifts; runners of other accounts and providers keep working. A Claude limit does
not stop Codex.

`torca pause runner:<name>` still works and pauses one runner name only. A run submitted before this change (its
job spec has no provider) still gets a `runner:<name>` pause.

## Usage windows and the reserve

`[quota] reserve` reads the usage windows the runs reported, stored per account key. Both runners above count
against the same `anthropic/main` windows. Windows stored by an older torca are keyed by runner name; they no longer
hold anything back and drop out once their reset time has passed (at most seven days).

## A cap on running jobs

`[runners.<name>] max_concurrent` caps the unfinished runs (queued or running) of all runner names on the account.
The Bridge counts the job runs tagged `torca-runner:<name>` of every runner on the account, plus what it hands out in
the same pass. At the cap a ticket waits with `account anthropic/main at max_concurrent 3`. When several runners of
one account set a cap, the lowest one applies.

## Worker version

Workers older than the version in `torca.compat` (`account_scope`) cannot read `account:` pauses; `torca bridge
apply` raises the minimum worker version, so such workers stop until they are upgraded.
