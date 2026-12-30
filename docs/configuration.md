# Configuration

torca reads two TOML files, both from `~/.config/torca/` (or `TORCA_CONFIG_DIR`):

- `torca.toml`, mainly on the Bridge. `--config PATH` or `TORCA_CONFIG` names another file. Projects may also live in
  `projects/*.toml` next to it, as `[projects.<name>]` tables.
- `host.toml`, on each worker, written by `torca worker join`. `--host-config PATH` names another file.

Every key has a default unless marked **required**, and unknown keys are errors. Check the files with
`torca config validate`; see them as torca reads them with `torca config show --resolved`.

```sh
torca config validate
torca config show --resolved
```

Durations are seconds or strings such as `"45s"`, `"30m"`, `"6h"` or `"2d"`. A "secret ref" is `env:NAME`,
`file:PATH` or `keyring:SERVICE/NAME`, never the secret itself (see [operations.md](operations.md#tokens)). Example files:
[torca.toml](../examples/torca.toml) and [host.toml](../examples/host.toml).

## Reference

One section per table, then the keys of each [plug-in](#plug-in-keys). A type `duration` or `secret ref`
is described at the top of this page; `table` points to a section of its own. A test keeps the key names here in step
with the code.

## torca.toml

### torca.toml: top level

See [config-migrate.md](config-migrate.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | integer | `1` | format of the file |
| `bridge` | table | empty | the Bridge's identity and folders |
| `prefect` | table | empty | the Prefect server |
| `defaults` | table | empty | what a job gets when its project and ticket say nothing |
| `projects` | tables | none | one per project, `[projects.<name>]` |
| `runners` | tables | `claude` | one per agent setup |
| `trackers` | tables | `tickets` | where work comes from |
| `publishers` | tables | none | how results are published |
| `routes` | tables | `default` | which workers may take a job |
| `notify` | table | empty | notices to you |
| `quota` | table | empty | subscription quota |
| `retry` | table | empty | retries of failed runs |
| `intake` | table | empty | the dispatcher |
| `reconcile` | table | empty | repair passes |
| `repos` | table | empty | torca repos |
| `budget` | table | empty | caps of all projects together |
| `gate` | table | empty | the merge gate |
| `merger` | table | empty | the merger: merges ready pull requests; testing the head comes later ([merger.md](merger.md)) |
| `gateway` | table | empty | the gateway |
| `tiers` | tables | none | how hard a ticket is |
| `sizes` | tables | none | how big a ticket is |
| `tickets` | table | empty | story files and ticket kinds |
| `events` | table | empty | forwarding of lifecycle events |
| `cloud` | table | none | the connection to torca Cloud; without it nothing connects |

### torca.toml: `[bridge]`

See [operations.md](operations.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `installation` | string | generated | id that is part of every job key (1 to 32 letters, digits, `_`, `-`); do not change it later |
| `data_dir` | string | `~/.local/share/torca` | holds `torca.db` |
| `state_dir` | string | `~/.local/state/torca` | lock and state files |

### torca.toml: `[prefect]`

See [up.md](up.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api_url` | string | `http://127.0.0.1:4210/api` | the Prefect server, as the Bridge reaches it |
| `ui_url` | string | `api_url` without `/api` | the Prefect UI as you open it, used for run links, e.g. `"https://prefect.example.com"` |
| `pool` | string | `torca` | work pool name; workers need the same value |
| `database_url` | secret ref | unset (SQLite) | PostgreSQL URL of the server `torca up` starts; `env:` or `file:` only |
| `database_tls` | boolean | on unless loopback | TLS to that database |
| `database_wait_s` | duration | `120` | how long `torca up` waits for that database to accept a connection |

### torca.toml: `[defaults]`

See [Tiers and sizes](#tiers-and-sizes).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `model` | string | `sonnet` | model, unless the project or ticket says otherwise |
| `timeout_s` | duration | `2h` | time limit of a job |
| `max_turns` | integer | `200` | turn limit of the agent |
| `runner` | string | `claude` | a `[runners.<name>]` |
| `route` | string | `default` | a `[routes.<name>]` |
| `tier` | string | none | a `[tiers.<name>]` |
| `size` | string | none | a `[sizes.<name>]` |
| `git` | table | empty | commit identity of all projects |

### torca.toml: `[defaults.git]`, `[projects.<name>.git]`

See [Commit identity](#commit-identity). A key a project leaves unset comes from `[defaults.git]`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | `torca` | author and committer name |
| `email` | string | `torca@localhost` | author and committer e-mail; always allowed |
| `allowed_emails` | list of strings | exactly `email` | globs of the e-mails a published commit may carry, e.g. `"*@example.org"` |

### torca.toml: `[projects.<name>]`

See [jobs.md](jobs.md), [connect-github.md](connect-github.md) and [promote.md](promote.md). Projects may also live in `projects/*.toml`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `model` | string | from `[defaults]` | model for this project |
| `timeout_s` | duration | from `[defaults]` | time limit of a job |
| `max_turns` | integer | from `[defaults]` | turn limit |
| `runner` | string | from `[defaults]` | a `[runners.<name>]` |
| `route` | string | from `[defaults]` | a `[routes.<name>]` |
| `tier` | string | from `[defaults]` | a `[tiers.<name>]` |
| `size` | string | from `[defaults]` | a `[sizes.<name>]` |
| `repo` | string | **required** | repository URL, without a user name or token |
| `base_branch` | string | `main` | where work starts and pull requests go, unless a ticket or its queue names a `base` ([rules](ticket-queues.md#the-base-branch)) |
| `branch_prefix` | string | `torca` | result branches are pushed below this prefix |
| `branch_slug` | string | `{title}` | the readable part of the result branch; `{title}` and `{source_key}`, see [below](#the-tracker-key-in-titles-and-branches) |
| `publisher` | string | **required** | a `[publishers.<name>]` |
| `verify` | table | empty | tests and lint run after the agent |
| `on_no_changes` | `blocked` or `done` | `blocked` | ticket state if the agent changes nothing |
| `open_pr` | boolean | `true` | open a pull request |
| `draft` | boolean | `false` | open it as a draft |
| `pr_title` | string | `{title}` | title of the pull request; `{title}` and `{source_key}`, see [below](#the-tracker-key-in-titles-and-branches) |
| `pr_labels` | list of strings | `["agent"]` | labels of the pull request |
| `workflow_push` | boolean | `false` | the worker's token may change `.github/workflows/`; [keep it off](connect-github.md#workflow-files) |
| `prompt` | table | empty | the prompt of the agent |
| `after_job` | list of strings | `[]` | shell commands run on the worker after every job, 60 s each |
| `mirror_path` | string | none | local mirror on the worker that speeds up clones |
| `context_repos` | list of tables | `[]` | extra repositories cloned into the workspace |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | from the runner | what of the repository's agent settings is loaded; `instructions_only` is its `CLAUDE.md` files |
| `cleanup` | table | empty | what is deleted from a finished job's workspace |
| `tracker_priorities` | table of word = 0-100 | empty | torca's priority for each tracker priority word, such as `P1 = 80`, for tickets that follow their tracker; a word not in it gives 50, and no value reaches Urgent. See [ticket queues](ticket-queues.md#the-trackers-priority) |
| `git` | table | from `[defaults.git]` | commit identity |
| `budget_usd` | number | none | cost limit per job, as the SDK estimates it |
| `budget` | table | empty | this project's caps per day and month |
| `promote` | `manual` or `on_pass` | `manual` | torca repos only: `on_pass` promotes a passing result; see [below](#torca-repos-and-promote) |
| `promote_via` | string | none | torca repos only: the `github`, `gitea` or `gitlab` publisher that promotes; required with `on_pass` |
| `gate` | table | empty | the merge gate for this project |
| `landing` | table | empty | how results land |
| `merger` | table | empty | torca merges this project's pull requests into its integration branch; testing the head comes later; see [merger.md](merger.md) |
| `weight` | integer | `1` | share of the workers against other projects; see [Fair share](#fair-share); the default: `torca project set` wins |
| `max_running` | integer | unset (no cap) | most jobs of the project queued or running at once; the default: `torca project set` wins |

#### The tracker key in titles and branches

Trackers often find a pull request by the item's key in its title or branch. For a ticket that has a
[source](writing-tickets.md#where-a-ticket-came-from), `pr_title = "{source_key}: {title}"` gives
`APP-12: Add CSV export`, and `branch_slug = "{source_key} {title}"` gives `torca/42-app-12-add-csv-export/r1` (lower
case, cut at 40 characters). A ticket without a source key keeps its plain title in both.

### torca.toml: `[projects.<name>.verify]`

See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `commands` | list of strings | `[]` | tests and lint run after the agent |
| `timeout_s` | duration | `30m` | time for all commands together |
| `on_fail` | `draft_pr`, `fail` or `ignore` | `draft_pr` | what a failing command does to the result |

### torca.toml: `[projects.<name>.prompt]`

See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `template` | string | built in | your own prompt template |
| `append` | string | `""` | text added to the prompt |

### torca.toml: `[projects.<name>.context_repos]`

Entries of `context_repos`, `{ url, dest }`; they are never pushed. See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | **required** | repository URL, without a user name or token |
| `dest` | string | **required** | relative folder inside the workspace |

### torca.toml: `[projects.<name>.cleanup]`

See [janitor.md](janitor.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `rebuildable` | list of strings | `node_modules`, `.venv`, `venv`, `target`, `dist`, `build`, `.next`, `.tox`, `__pycache__`, `.gradle`, `.cache` | folders deleted from a kept workspace |
| `delete_repo_on` | list of outcomes | `["success", "no_changes"]` | outcomes after which the clone is deleted at once |
| `keep_failed_h` | integer | `48` | hours to keep the clone of other jobs |

### torca.toml: `[projects.<name>.budget]`

See [budgets.md](budgets.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `day` | table | none | caps per day, `{ max_jobs = …, max_usd = … }` |
| `month` | table | none | caps per month |

### torca.toml: `[projects.<name>.gate]`

See [gate.md](gate.md). The merge gate needs `promote_via`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | boolean | `false` | merge this project's pull requests through the merge gate |
| `ci_timeout_s` | duration | from `[gate]` | how long to wait for pending checks |
| `method` | `merge`, `squash` or `rebase` | from `[gate]` | how the gate merges |
| `required_checks` | list of strings | from `[gate]` | checks whose failure blocks |
| `mode` | `serial` or `batch` | `serial` | `serial` merges one at a time; `batch` lands approved results with the [batch train](gate.md#batch-train) (torca repos projects) |
| `max_batch` | integer | `12` | at most this many results in one batch candidate |
| `test` | list of strings | the `verify` commands | the commands the batch train runs on a candidate |

### torca.toml: `[projects.<name>.merger]`

See [merger.md](merger.md). **Partly active in this version**: ready pull requests are merged; testing the
head of the base branch comes later. Start with `dry_run = true`. Unset keys take the value of [`[merger]`](#torcatoml-merger). With the merger
on, `base_branch` may not be one of `never_merge_into`, `[projects.<name>.gate]` must be off, and
the forge publisher (`publisher` of this table, else `promote_via`, else the project's `publisher`)
must have the merger methods.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | boolean | from `[merger]` | let torca merge this project's pull requests into its base branch |
| `policy` | `merge_first` | from `[merger]` | merge, then test the head of the base branch |
| `batch_size` | integer 1-100 | from `[merger]` | most merges per pass |
| `interval` | duration | from `[merger]` | least time between two merge rounds; `0` = every pass |
| `test_delay` | duration | from `[merger]` | wait this long after the last merge before testing the head |
| `max_untested` | integer | from `[merger]` | stop merging while more merged pull requests than this have no test result |
| `method` | `merge` or `squash` | from `[merger]` | how a pull request is merged |
| `test` | list of strings | the `verify` commands | what a test run runs |
| `test_timeout` | duration | the project's `timeout_s` | how long a test run may take |
| `require` | list of `proof`, `checks`, `approved`, `ticket` | from `[merger]` | what makes a pull request ready |
| `while_red` | `hold` or `merge` | from `[merger]` | whether ordinary pull requests merge while the head is red |
| `on_red` | `fix` | from `[merger]` | after the breaking pull request is found: open a fix ticket |
| `retest_red` | integer 0-2 | from `[merger]` | retries of a red run on the same commit before it counts |
| `max_fix_attempts` | integer 0-5 | from `[merger]` | fix tickets while the head stays red before it needs a person |
| `on_draft` | `leave` or `rebuild` | from `[merger]` | a draft pull request (verify failed): rebuild its ticket, or only list it |
| `retarget_from` | list of strings | from `[merger]` | a pull request still aimed at one of these branches is retargeted to the base once |
| `delete_branch` | boolean | from `[merger]` | delete the head branch after the merge (only under `branch_prefix`) |
| `hold_paths` | list of globs | from `[merger]` | a pull request that changes such a file waits for a person (`!` takes files out; the last match wins) |
| `dry_run` | boolean | from `[merger]` | write what would be merged as rows and events; call nothing that writes to the forge |
| `publisher` | string | `promote_via`, else the project's `publisher` | this table only, not `[merger]`: the `[publishers.<name>]` the merger works through, e.g. a GitHub App made for merging; it must be able to merge in the project's `repo`. Publishing, promote, landing, test runs and the tokens lent to jobs keep the project's publishers |

### torca.toml: `[projects.<name>.landing]`

See [landing.md](landing.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `hold_on_overlap` | boolean | `true` | hold a ticket whose `touches` overlap an in-flight ticket of the same repository |
| `shared` | list of strings | `[]` | globs of files many tickets append to (changelogs, registries); they never cause a hold |
| `max_rebuilds` | integer | `2` | how often a conflicting result is [rebuilt](landing.md#acting-on-a-conflict) before the ticket is blocked |
| `keep_both` | list of strings | `[]` | globs of files whose additive conflicts the `merge` runner resolves by keeping both sides |
| `auto_resolve` | boolean | `true` | act on a detected conflict (merge run, rebuild); `false` only detects |

### torca.toml: `[runners.<name>]`

See [accounts.md](accounts.md), [tiers.md](tiers.md) and the [runner plug-in keys](#plug-in-keys). `[runners.claude]` is built in.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | **required** | `claude_agent`, `codex_cli`, `gemini_cli`, `shell`, `merge` (or `fake` for tests) |
| `credentials` | `host_login` or secret ref | `host_login` | the login of the agent; jobs use the worker's own login, other values are not passed to jobs yet |
| `permission_mode` | string | `bypassPermissions` | **lets the agent run any command as the worker's user**; see [Security limits](operations.md#security-limits). Set on the Bridge |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | `ignore` | default of the project key `repo_settings` |
| `enforce_budget` | boolean or `"auto"` | `true` | `false` passes no budget; `"auto"` only with API-key credentials |
| `options` | table | `{}` | passed to the runner; its keys are under [plug-in keys](#plug-in-keys) |
| `account` | string | `main` | quota account label; runners of one provider with one label share quota pauses and windows |
| `max_concurrent` | integer | none | most unfinished runs on the account; the lowest value on an account counts |

### torca.toml: `[trackers.<name>]`

See [github-issues.md](github-issues.md#importing-issues) and [github-app.md](github-app.md). `[trackers.tickets]` is built in; only `github_issues` takes keys besides `type`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | `tickets` or `github_issues` | **required** | the queue, or an import of labelled issues as tickets |
| `repos` | list of strings | `[]` | `github_issues`: repositories as `owner/name`, each in exactly one project; required |
| `ready_label` | string | `agent` | `github_issues`: the label that asks for work |
| `allowed_actors` | list of strings | `[]` | `github_issues`: logins trusted to apply the label without write access |
| `token` | secret ref | `""` | `github_issues`: the GitHub token; required unless `auth = "app"` |
| `api_url` | string | github.com | `github_issues`: API address of a GitHub Enterprise server |
| `auth` | `token` or `app` | `token` | `github_issues`: `app` uses the GitHub App `app_id` instead of `token` |
| `app_id` | integer | none | `github_issues`: with `auth = "app"`, the GitHub App's id |
| `private_key` | secret ref | `""` | `github_issues`: with `auth = "app"`, the app's private key |

### torca.toml: `[publishers.<name>]`

See [forges.md](forges.md), [forge-gitea.md](forge-gitea.md), [forge-gitlab.md](forge-gitlab.md), [repos.md](repos.md) and the [publisher plug-in keys](#plug-in-keys).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | **required** | `github` (the worker opens the pull request), `repos` (the worker pushes to the Bridge's torca repos), `gitea` or `gitlab` (for `promote_via`) |
| `token` | secret ref | `""` | the Bridge's fallback for `read_token`; workers use `host.toml` `[secrets]`. Not for `repos` |
| `read_token` | secret ref | `""` | used on the Bridge to read pull-request state. Not for `repos` |
| `api_url` | string | the public server | API address of your own server; used by the Bridge, not yet by workers |
| `auth` | `token` or `app` | `token` | `app`: the Bridge mints [GitHub App](github-app.md) tokens; no `token` or `read_token`. As `promote_via`, or as a project's own `publisher`: then workers hold no token and the Bridge lends each job one through the gateway ([how](github-app.md#workers-without-a-github-token)) |
| `app_id` | integer | none | with `auth = "app"`, the GitHub App's id |
| `private_key` | secret ref | `""` | with `auth = "app"`, the app's private key (`file:`) |

### torca.toml: `[routes.<name>]`

See [queues.md](queues.md) and [hosts.md](hosts.md). `[routes.default]` is built in.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `requires` | list of strings | `[]` | capabilities a worker must have |
| `tools` | list of strings | `[]` | commands the jobs run, such as `["bun", "node", "psql"]`; a worker that lacks one says so |
| `priority` | integer | `10` | lower numbers are served first |

### torca.toml: `[notify]`

See [operations.md](operations.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `cooldown` | duration | `30m` | time before the same notice is sent again |
| `channels` | tables | none | one per destination, `[notify.channels.<name>]` |

### torca.toml: `[notify.channels.<name>]`

The other keys depend on `type`; see the [channel plug-in keys](#plug-in-keys) and [plugin-config.md](plugin-config.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | **required** | `stdout`, `command`, `ntfy`, `slack`, `smtp` or `webhook` |

### torca.toml: `[quota]`

See [Quota reserve](#quota-reserve) and [accounts.md](accounts.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `default_pause` | duration | `30m` | pause when a quota limit gives no reset time |
| `inline_wait_s` | duration | `120` | accepted, not used in Release 1 |
| `reserve` | number 0..1 | unset (off) | start no job on a runner account while one of its usage windows is used this much |

### torca.toml: `[retry]`

See [operations.md](operations.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `task_attempts` | integer | `1` | runs allowed for a task failure before the ticket is blocked |
| `infra_backoff` | list of durations | `["1m", "5m", "15m"]` | waits between retries after infrastructure failures |
| `max_declines` | integer | `5` | declined runs before one counts as an infrastructure failure |
| `decline_delay_s` | duration | `90` | wait before a declined job is submitted again |

### torca.toml: `[intake]`

See [queues.md](queues.md) and [Fair share](#fair-share).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `poll_interval_s` | duration | `30` | time between dispatcher passes |
| `lookahead` | integer | `2` | jobs queued ahead of free slots, shared by routes on the same hosts ([queues.md](queues.md#how-many-runs-intake-submits)) |
| `max_claims_per_pass` | integer | `10` | most tickets claimed in one pass |
| `max_body_bytes` | integer | `49152` | longer ticket texts are cut |
| `max_running_total` | integer | unset (no cap) | most jobs queued or running at once over all projects |
| `urgent_priority` | integer 0..100 | `100` | tickets with this `priority` or higher go before the fair share |

### torca.toml: `[reconcile]`

See [outages.md](outages.md) and [hosts.md](hosts.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `interval_s` | duration | `60` | time between repair passes |
| `lease_timeout_s` | duration | `5m` | silence after which a host's jobs count as lost |
| `report_grace_s` | duration | `120` | wait for a finished run's report |
| `claim_grace_s` | duration | `120` | wait before a claim without a run is repaired |
| `pending_timeout_s` | duration | `10m` | how long a run may stay pending |
| `route_starved_after_s` | duration | `15m` | a `route_starved` notice when a ready ticket's route has had no fresh, accepting host this long |
| `api_grace_s` | duration | `10m` | accepted, not passed to workers in Release 1 |
| `host_forget_after_s` | duration | `7d` | a host silent this long is forgotten |
| `queue_idle_after_s` | duration | `6h` | a `queue_idle` notice when a queue has had tickets that could start and started none this long; `0` switches it off ([ticket-queues.md](ticket-queues.md#when-a-queue-starts-nothing)) |
| `work_stuck_after_s` | duration | `30m` | a `work_stuck` notice when every ready ticket has waited this long, with no job running and a host free, for a ticket that needs a person ([operations.md](operations.md)) |

A queue a hand-over made closes at a reconcile pass when its work is done; there is nothing to set
([ticket-queues.md](ticket-queues.md#closing-a-queue)).

### torca.toml: `[repos]`

See [repos.md](repos.md) and [repos-ssh.md](repos-ssh.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `ssh_host` | string | none | how workers reach the Bridge over SSH, `host` or `user@host`; unset means only a worker on the Bridge machine can use torca repos |
| `path` | string | `<data_dir>/repos` | folder of the torca repos entries, one `<project>.git` each |
| `keep_days` | integer | `30` | days after a `done` or `cancelled` ticket's last change before its result branches are pruned; `0` never prunes |

### torca.toml: `[budget]`

See [budgets.md](budgets.md). A reached cap pauses `all` until the window ends.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `day` | table | none | caps of all projects per day, `{ max_jobs = …, max_usd = … }` |
| `month` | table | none | caps of all projects per month |
| `window_tz` | string | `UTC` | time zone whose midnight starts a budget day or month |
| `assumed_cost_usd` | number | `0.0` | what a run that reported no cost (a subscription login) counts toward `max_usd` |

### torca.toml: `[budget.day]`, `[budget.month]`, `[projects.<name>.budget.day]`, `[projects.<name>.budget.month]`

See [budgets.md](budgets.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `max_jobs` | integer | none (no cap) | most jobs in the window |
| `max_usd` | number | none (no cap) | most cost in the window |

### torca.toml: `[gate]`

See [gate.md](gate.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `ci_timeout_s` | duration | `1h` | how long the merge gate waits for pending checks before it blocks the ticket |
| `method` | `merge`, `squash` or `rebase` | `squash` | how the gate merges |
| `required_checks` | list of strings | unset (every check) | names of the checks whose failure blocks |

### torca.toml: `[merger]`

See [merger.md](merger.md). **Partly active in this version** (see above). The defaults of every
[`[projects.<name>.merger]`](#torcatoml-projectsnamemerger), and two keys of the merger as a whole.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | boolean | `false` | the merger is on for every project that does not say otherwise |
| `policy` | `merge_first` | `merge_first` | merge, then test the head of the base branch |
| `batch_size` | integer 1-100 | `12` | most merges per pass |
| `interval` | duration | `0` | least time between two merge rounds; `0` = every pass |
| `test_delay` | duration | `2m` | wait this long after the last merge before testing the head, so a burst is tested once |
| `max_untested` | integer | `24` | stop merging while more merged pull requests than this have no test result |
| `method` | `merge` or `squash` | `merge` | how a pull request is merged; `rebase` is refused |
| `test` | list of strings | unset (the project's `verify` commands) | what a test run runs |
| `test_timeout` | duration | unset (the project's `timeout_s`) | how long a test run may take |
| `require` | list of `proof`, `checks`, `approved`, `ticket` | `["proof", "ticket"]` | what makes a pull request ready |
| `while_red` | `hold` or `merge` | `hold` | whether ordinary pull requests merge while the head is red |
| `on_red` | `fix` | `fix` | after the breaking pull request is found: open a fix ticket |
| `retest_red` | integer 0-2 | `1` | retries of a red run on the same commit before it counts |
| `max_fix_attempts` | integer 0-5 | `2` | fix tickets while the head stays red before it needs a person |
| `on_draft` | `leave` or `rebuild` | `rebuild` | a draft pull request (verify failed): rebuild its ticket, or only list it |
| `retarget_from` | list of strings | `[]` | a pull request still aimed at one of these branches is retargeted to the base once |
| `delete_branch` | boolean | `true` | delete the head branch after the merge (only under `branch_prefix`) |
| `hold_paths` | list of globs | `[]` | a pull request that changes such a file waits for a person (`!` takes files out; the last match wins); see [merger.md](merger.md#paths-that-wait-for-a-person) |
| `dry_run` | boolean | `false` | write what would be merged as rows and events; call nothing that writes to the forge (how the merger is first switched on) |
| `api_reserve` | integer | `1000` | GitHub calls per hour the merger leaves to the rest of torca |
| `never_merge_into` | list of strings | `["main", "master", "production", "release/*"]` | branches (or globs) the merger never merges into; you may add to the list, not take these four out |

### torca.toml: `[gateway]`

See [gateway.md](gateway.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | boolean | `false` | `torca up` starts `torca gateway run` and keeps Prefect on loopback ([more](gateway.md#torca-up-with-the-gateway)) |
| `listen` | string | `127.0.0.1:4220` | `HOST:PORT` the gateway listens on, plain HTTP ([more](gateway.md#proxy)) |
| `prefect_url` | string | `[prefect] api_url` | the Prefect API the gateway forwards to, ending in `/api` |

### torca.toml: `[tiers.<name>]`

See [Tiers and sizes](#tiers-and-sizes) and [tiers.md](tiers.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `describe` | string | **required** | what belongs in this tier |
| `chain` | list of tables | **required** | 1 to 5 steps, each runner at most once |
| `allow_downgrade` | boolean | `false` | after this tier's steps, the steps of the tiers below follow |
| `retry_on_next` | boolean | `false` | after a counted failure the next run starts at the next step; see [tiers.md](tiers.md) |

### torca.toml: `[tiers.<name>.chain]`

The steps in `chain`. See [tiers.md](tiers.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `runner` | string | **required** | a `[runners.<name>]` |
| `model` | string | **required** | model of the step |
| `budget_factor` | number | `1.0` | the step's budget is the size's `budget_usd` times this |

### torca.toml: `[sizes.<name>]`

See [Tiers and sizes](#tiers-and-sizes). At least one key is set.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `timeout_s` | duration | none | time limit of a job |
| `max_turns` | integer | none | turn limit |
| `budget_usd` | number | none | cost limit per job |

### torca.toml: `[tickets]`

See [writing-tickets.md](writing-tickets.md) and [kinds.md](kinds.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `required_sections` | list of strings | `["Why", "What to build", "Tests"]` | each must be a `## <name>` heading in a ticket's body, also when `torca ticket edit` changes the text; `[]` for none |
| `body_template` | string | from the required sections | the body `torca ticket guide` shows |
| `kinds` | tables | none | `[tickets.kinds]`, one entry per `kind:<name>` label |
| `label_prefix` | table | empty | how the labels torca reads begin |

### torca.toml: `[tickets.kinds]`

Each entry is `<name> = { tier, describe }`. See [kinds.md](kinds.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `tier` | string | **required** | default tier of a ticket with this kind; a `[tiers.<name>]` |
| `describe` | string | `""` | shown by `torca ticket guide` |

### torca.toml: `[tickets.label_prefix]`

See [kinds.md](kinds.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | `kind:` | how a kind label begins |

### torca.toml: `[cloud]`

See [cloud.md](cloud.md) and [torca Cloud](#torca-cloud).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | required | the service, `https://` (plain `http://` only for loopback) |
| `token` | secret reference | required | the connection token, `file:PATH` or `env:NAME` |
| `accept` | list of strings | `[]` | scopes this Bridge accepts: `tickets`, `author`, `config` (`[]` = read-only) |
| `share` | list of strings | `[]` | sections shared on top of state: `tickets`, `logs`, `config`, `prefect` |
| `host_actions` | bool | `false` | run `pause_host` and `resume_host` requests from the service, for one named worker each (needs `tickets` in `accept`) |
| `ticket_actions` | bool | `false` | run `ticket.approve`, `ticket.hold`, `ticket.set_priority` and `ticket.move` requests from the service (needs `tickets` in `accept`); lets web accounts start work on the workers |
| `queue_actions` | bool | `false` | run the `queue.*` requests from the service (needs `tickets` in `accept`): add, change, rename, delete, restore, assign, pause and resume ticket queues; trusts the service to allow it to administrators only |

### torca.toml: `[events]`

See [event-sinks.md](event-sinks.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `sinks` | list of tables | `[]` | `[[events.sinks]]`, where lifecycle events are forwarded |

### torca.toml: `[[events.sinks]]`

See [event-sinks.md](event-sinks.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | **required** | unique; letters, digits, `_` and `-`; names the sink's cursor |
| `type` | `webhook` | **required** | kind of sink |
| `url` | string | **required** | `http` or `https` address without a user name or password |
| `token` | secret ref | `""` | sent as a bearer token; `""` sends none |
| `kinds` | list of strings | `["*"]` | globs over event types, e.g. `"job.*"` |
| `batch_max` | integer | `100` | most events in one request |
| `from_start` | boolean | `false` | a new sink starts with the oldest stored event |

## host.toml

### host.toml: top level

See [hosts.md](hosts.md) and [worker-service.md](worker-service.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | integer | `1` | format of the file; see [config-migrate.md](config-migrate.md) |
| `bridge` | table | empty | how this host reaches the Bridge |
| `name` | string | the machine's host name | the worker's name |
| `scratch` | string | `~/.local/share/torca/work` | folder for job workspaces (`join` picks the one with most space) |
| `limit` | integer | cores // 6, at least 1 | most jobs at once, never exceeded; `join` requires `--limit` on WSL2 |
| `slots` | `"auto"` or `"fixed"` | `"auto"` | `"auto"`: run as many jobs as fit in memory and CPUs, from what the jobs of each project really used, at most `limit` ([hosts.md](hosts.md#how-many-jobs-at-once)); `"fixed"`: always `limit` |
| `capabilities` | list of strings | `[]` | declared capabilities, added to detected ones such as `os:linux` and `wsl`; `sandbox:…` entries are ignored |
| `routes` | `"auto"` or list of strings | `"auto"` | serve every route this host satisfies, or the named ones |
| `allowed_repos` | list of strings | `[]` (any) | repositories this host accepts: a URL, a path, `host/owner/name`, or `owner/name` (GitHub) |
| `pass_env` | list of strings | `[]` | names of environment variables jobs may see |
| `guards` | table | empty | when this host declines work |
| `secrets` | table | `{}` | tokens of this host |
| `repos` | table | empty | SSH access to torca repos |
| `janitor` | table | empty | cleanup of finished job folders |
| `sandbox` | table | empty | sandboxing of jobs |

### host.toml: `[bridge]`

See [gateway.md](gateway.md#joining-through-the-gateway).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api_url` | string | `http://127.0.0.1:4210/api` | the Bridge's Prefect server, as this host reaches it |
| `token` | secret ref | `""` | this host's gateway token, such as `file:~/.config/torca/host-token` |

### host.toml: `[guards]`

See [hosts.md](hosts.md) and [platforms/wsl2.md](platforms/wsl2.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `min_free_disk_gb` | number | `20` | free space needed to take a job |
| `extra_disk_paths` | list of strings | `[]` | more paths that need that space, such as the Windows drive under WSL2 |
| `min_free_ram_gb` | number | `4` | available memory needed to take a job; the part of a ZFS cache that ZFS gives back counts as available, here and for `busy_above_pct` |
| `probe_ttl_s` | duration | `600` | how long a runner check is cached |
| `max_load_per_cpu` | number or `"off"` | `2.0` | highest 5-minute load average per CPU to take a job |
| `max_clock_skew_s` | duration | `120` | largest clock difference to the Prefect server to take a job |
| `max_workspace_gb` | number | none (no limit) | a job whose workspace grows past this is stopped as `infra_failure`; measured every 30 s |
| `busy_above_pct` | number or `"off"` | `70` | the host counts as busy when CPU use or memory use (percent of the whole machine, other programs included; CPU averaged over about 30 s) is above this. A busy host takes no new job, except one when it runs none (see [queues.md](queues.md#a-busy-machine-takes-no-new-job)); its host report says `busy`. On a busy host verify commands take turns ([hosts.md](hosts.md#verify-turns)). `"off"` turns all of this off, together with `start_step` |
| `resume_below_pct` | number | `60` | a busy host is not busy again until both CPU and memory use are below this; must be below `busy_above_pct` (not checked when that is `"off"`) |
| `start_step` | integer ≥ 1 | `2` | at most this many new jobs start at once on a host that is not busy; more start only once these have settled |
| `start_settle_s` | duration | `60` | how long a started job counts as settling (not heavy yet, not in the 30-s CPU average yet); keep it at 30 s or more |
| `verify_wait_max_s` | duration | `20m` | the longest a job's verify commands wait for their turn on a busy host, all commands together; after it the command runs anyway. The wait does not count towards `verify.timeout_s`. `0` never waits |

### host.toml: `[secrets]`

Free names, each a secret ref, default none. The publisher token is the entry named like the publisher, else `github_token`. See [operations.md](operations.md#tokens). Not used for a project whose publisher has `auth = "app"`: its jobs borrow their tokens from the Bridge with `[bridge] token`.

### host.toml: `[repos]`

See [repos-ssh.md](repos-ssh.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `ssh_key` | string | none | private key file this worker uses for the Bridge's torca repos |
| `ssh_command` | string | none | a full ssh command for that, as in `GIT_SSH_COMMAND` |

### host.toml: `[janitor]`

See [janitor.md](janitor.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `job_keep_days` | integer | `14` | days a finished job's folder is kept |
| `console_keep_days` | integer | `7` | days a finished job's `logs/console.log` is kept; it is never archived |
| `interval_s` | duration | `3600` | how often the worker looks for folders to delete |
| `archive` | boolean | `true` | archive `meta.json`, `logs/` and `out/` before a job folder is deleted |
| `archive_dir` | string | `<state>/archive` | where the archives go |
| `archive_keep_days` | integer | `30` | days an archive is kept |
| `evict_mirrors` | list of strings | `[]` | git mirror folders under scratch that may be deleted when space is low |

### host.toml: `[sandbox]`

See [sandbox.md](sandbox.md). The limits apply to the `systemd` modes only.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `mode` | `none`, `bwrap`, `systemd` or `bwrap+systemd` | `none` | how agent and verify commands are sandboxed |
| `memory_max` | string | unset (no limit) | a size such as `"4G"` or `"50%"` |
| `cpu_quota` | string | unset (no limit) | percent of one CPU, such as `"200%"` |
| `tasks_max` | integer | unset (no limit) | most processes and threads at once |

## Plug-in keys

A channel or publisher takes these keys in its own table. A runner reads the keys of
`[runners.<name>]` listed here; keys marked `options.` go in `[runners.<name>.options]`. The types `stdout`
(channel), `gitlab` and `repos` (publishers) add no keys.

### Channel `command`

Runs a program. See [plugin-config.md](plugin-config.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `argv` | list of strings | **required** | the program and its arguments, not empty |

### Channel `ntfy`

See [notify-ntfy.md](notify-ntfy.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | **required** | the server, `http` or `https`, without user name, password or query |
| `topic` | string | **required** | 1 to 64 letters, digits, `-` or `_` |
| `token` | secret ref | `""` | access token, sent as a bearer token |
| `timeout_s` | number | `10` | seconds to wait for the server |

### Channel `slack`

See [notify-slack.md](notify-slack.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `webhook_url` | secret ref | **required** | reference to the incoming webhook URL |
| `timeout_s` | number | `10` | seconds for one request, at most 10 |

### Channel `smtp`

See [notify-smtp.md](notify-smtp.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `host` | string | **required** | the SMTP server |
| `port` | integer | `587` | its port |
| `starttls` | boolean | `true` | switch to TLS with `STARTTLS`; off when `ssl` is true |
| `ssl` | boolean | `false` | TLS from the first byte |
| `user` | string | `""` | login name; set with `password` or neither |
| `password` | secret ref | `""` | the password |
| `from_addr` | string | **required** | the sender |
| `to` | list of strings | **required** | the recipients, at least one |
| `timeout_s` | number | `10` | seconds for each network step |

### Channel `webhook`

See [notify-webhook.md](notify-webhook.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | **required** | an `http` or `https` address |
| `token` | secret ref | `""` | sent as a bearer token |
| `timeout_s` | number | `10` | seconds for each network step |
| `headers` | table of strings | `{}` | extra request headers, plain values only |

### Publisher `github`

See [forges.md](forges.md#required-checks).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `required_checks` | list of strings or `"branch_protection"` | `"branch_protection"` | the checks the publisher's check status counts |

### Publisher `gitea`

See [forge-gitea.md](forge-gitea.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `api_url` | string | **required** | the server's API address, `http` or `https`, without credentials or query |

### Runner `claude_agent`

See [accounts.md](accounts.md) and [sandbox.md](sandbox.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `credentials` | `host_login` or secret ref | `host_login` | the service user's own login, or an API key |
| `enforce_budget` | boolean or `"auto"` | `true` | `"auto"` passes the budget only for API-key logins |
| `options` | table | `{}` | the `options.` keys below |
| `permission_mode` | string | the runner's `permission_mode` | `options.`: Claude's permission mode |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | the runner's or project's `repo_settings` | `options.`: what of the repository's agent settings is loaded |
| `setting_sources` | list of `user`, `project`, `local` | from `repo_settings` | `options.`: wins over `repo_settings` |
| `tools` | list of strings | the agent's default set | `options.`: the base tool set |
| `allowed_tools` | list of strings | `[]` | `options.`: tools allowed without asking |
| `disallowed_tools` | list of strings | `[]` | `options.`: tools the agent may not use |
| `cli_path` | string | bundled with the SDK | `options.`: another Claude Code binary |

### Runner `codex_cli`

See [runner-codex.md](../plugins/torca-runner-codex/docs/runner-codex.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `credentials` | `host_login` or secret ref | `host_login` | the service user's own login, or an API key |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | the runner's or project's `repo_settings` | `options.`: what of the repository's agent settings is loaded |
| `permission_mode` | string | the runner's `permission_mode` | `options.`: set by torca; not used by Codex |
| `codex_path` | string | `codex` | `options.`: the `codex` binary |

### Runner `gemini_cli`

See [runner-gemini.md](../plugins/torca-runner-gemini/docs/runner-gemini.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `credentials` | `host_login` or secret ref | `host_login` | the service user's own login, or an API key |
| `options` | table | `{}` | the `options.` keys below |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | the runner's or project's `repo_settings` | `options.`: what of the repository's agent settings is loaded |
| `approval` | `allowlist` or `all` | `allowlist` | `options.`: `all` runs every tool; [needs `bwrap`](../plugins/torca-runner-gemini/docs/runner-gemini.md#options) |
| `allowed_tools` | list of strings | read and edit files | `options.`: tool names; `run_shell_command(<prefix>)` limits shell commands |
| `cli_path` | string | `gemini` on `PATH` | `options.`: the binary to run |
| `permission_mode` | string | the runner's `permission_mode` | `options.`: set by torca; not used by Gemini |

### Runner `shell`

All keys are in `[runners.<name>.options]`. See [runners-shell.md](../plugins/torca-runner-shell/docs/runners-shell.md), also for which of them reach workers.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `command` | list of strings | **required** | `options.`: the agent's argv |
| `keep_home` | boolean | `false` | `options.`: run with the service user's real `HOME`; runner config only |
| `env` | table of secret refs | `{}` | `options.`: variables for the command; runner config only |

### Runner `merge`

torca sets these on the jobs it makes for [landing](landing.md) and the [batch train](gate.md#batch-train); you normally set none.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `base` | string | the job's base branch | `options.`: the branch to merge in |
| `keep_both` | list of strings | `[]` | `options.`: globs of files whose additive conflicts keep both sides |
| `empty_commit` | boolean | `false` | `options.`: make an empty commit when the merge changed nothing |

## Tiers and sizes

A tier says how hard a ticket is and picks the runner and model. A size says how big it is and sets limits. So a
ticket can say `high` and `L` instead of naming a model and limits. Both tables are optional; without them nothing
changes.

```toml
[tiers.standard]
describe = "Everyday changes"
chain = [{ runner = "claude", model = "sonnet" }]

[tiers.high]
describe = "Protocols, security, concurrency, git plumbing"
chain = [{ runner = "claude", model = "opus" }]

[sizes.M]
timeout_s = 5400
max_turns = 200
budget_usd = 6

[defaults]
tier = "standard"   # optional
size = "M"          # optional
```

A ticket may name a `tier` and a `size` too. There are three layers, from lowest to highest precedence: `[defaults]`,
the project, the ticket. In a project or a ticket, its own keys (`model`, `runner`, `timeout_s`, `max_turns`,
`budget_usd`) beat the `tier` and `size` it names. In `[defaults]` it is the other way round: its `tier` and `size`
beat its keys, which always have values.

So a project that pins `model` keeps it under a `[defaults]` tier, and a ticket's tier beats the project's `model`. A size changes only the limits it names; the
others stay as the layers below set them, including those of a lower layer's size. `budget_usd` is passed only if the
chosen runner enforces budgets (`enforce_budget`). A ticket that names an unknown tier or size waits, with that reason.

Set them with `torca ticket add --tier high --size M`, or `"tier"` and `"size"` in a `--json -` line; a name the
configuration does not have is refused. `torca ticket show <id>` ends with a "Resolved" block (`resolved` with
`--json`): tier, size, runner, model and limits, each with the layer that set it, such as `ticket` or `project.size`.

## Story tickets

`[tickets]` sets what every ticket of a [story file](writing-tickets.md) must hold.

```toml
[tickets]
required_sections = ["Why", "What to build", "Tests"]
```

## torca Cloud

`[cloud]` connects the Bridge to torca Cloud; without it nothing connects. `torca cloud connect`
writes it (see [cloud.md](cloud.md)).

| Table | Key | Meaning |
|---|---|---|
| `[cloud]` | `url` | **required**: the service, `https://` (plain `http://` only for loopback) |
| `[cloud]` | `token` | **required**: secret reference to the connection token, `file:PATH` or `env:NAME` |
| `[cloud]` | `accept` | scopes this Bridge accepts: `tickets`, `author`, `config`; default `[]` (read-only) |
| `[cloud]` | `share` | sections shared on top of state: `tickets`, `logs`, `config`, `prefect`; default `[]` |
| `[cloud]` | `host_actions` | run `pause_host` and `resume_host` requests from the service, for one named worker each (needs `tickets` in `accept`); default `false` |
| `[cloud]` | `ticket_actions` | run `ticket.approve`, `ticket.hold`, `ticket.set_priority` and `ticket.move` requests from the service (needs `tickets` in `accept`); lets web accounts start work on the workers; default `false` |
| `[cloud]` | `queue_actions` | run the `queue.*` requests from the service (needs `tickets` in `accept`); lets web accounts change ticket queues; only administrators should, which the service must check; default `false` |

## torca repos and promote

A project publishes its results in one of two ways, chosen by the `type` of its `publisher`:

- `type = "github"` (the Release 1 path): the worker clones the project's `repo`, pushes the result branch to GitHub and
  opens the pull request. The worker needs a GitHub token in `host.toml` `[secrets]`, unless the publisher has
  `auth = "app"`: then the Bridge lends each job its token through the gateway and the worker needs only its host
  token ([how](github-app.md#workers-without-a-github-token)).
- `type = "repos"` (torca repos): the worker clones from and pushes to the project's entry on the Bridge,
  `<[repos] path>/<project>.git`. The Bridge then promotes the result to GitHub with the publisher named in
  `promote_via`: by hand (`promote = "manual"`), or as soon as the job passes (`promote = "on_pass"`). **A worker needs no
  GitHub token for a `repos` project**, and a `repos` publisher takes no `token` or `read_token`.

The worker's clone URL comes from the Bridge: `ssh://<ssh_host><entry path>` when `[repos] ssh_host` is set, else
`file://<entry path>`, which only a worker on the Bridge machine can open. Tickets still name the project's GitHub
repository (`repo`), so nothing changes for whoever files them.

`torca config validate` refuses: `promote_via` that is not a `github`, `gitea` or `gitlab` publisher; `promote = "on_pass"` or
`promote_via` on a project whose publisher is not `type = "repos"`; and `promote = "on_pass"` without `promote_via`.

```toml
[publishers.github]
type = "github"
token = "env:GITHUB_TOKEN"

[publishers.repos]
type = "repos"

[repos]
ssh_host = "bridge.example.org"

# The Release 1 path: the worker opens the pull request.
[projects.api]
repo = "https://github.com/example-org/api.git"
publisher = "github"

# torca repos: the worker pushes to the Bridge, which promotes passing results.
[projects.web]
repo = "https://github.com/example-org/web.git"
publisher = "repos"
promote = "on_pass"
promote_via = "github"
```

## Commit identity

Every commit a job makes, by the agent, its tools or torca itself, carries the project's commit identity: torca
sets `user.name` and `user.email` in the clone's own git config and gives the agent `GIT_AUTHOR_*` and
`GIT_COMMITTER_*` in its environment. Before any push (a new result branch or a push onto an existing branch), the
author and committer e-mails of the commits being published (those not yet on the remote) must match
`allowed_emails`; otherwise nothing is pushed and the job ends `task_failed` with the detail
`identity_refused: <n> commit(s)`. The workspace is kept, and the addresses are never printed.

Each key the project leaves unset comes from `[defaults.git]`. For a public repository, use an address you want in
its public history, such as a GitHub no-reply address; `torca doctor` warns about a public GitHub repository
whose project sets no identity.

```toml
[defaults.git]
name = "example-bot"
email = "<an address you are happy to publish>"

[projects.web.git]
allowed_emails = ["*@example.org"]
```

## Quota reserve

torca's jobs and your own Claude work share one subscription. Set `[quota] reserve` to keep part of each usage
window for yourself:

```toml
[quota]
reserve = 0.8
```

With this, the Bridge starts no new job on a runner while any of that runner's usage windows (`five_hour`,
`seven_day`, …) is 80% used or more and has not reset yet. Running jobs go on. `torca intake --dry-run` shows the
reason, for example `quota reserve: claude five_hour 85% >= 80% until 2026-12-16T15:00:00+00:00`.

The numbers come from Claude's rate-limit events, which the `claude_agent` runner records during each job and the
Bridge keeps per runner. So the reserve only knows what the last finished jobs saw: use outside torca since then is
not counted, and nothing is known until a job has run. Runners with the same `account` label share
these numbers ([accounts.md](accounts.md)).

## Fair share

When several projects have ready tickets, the Bridge shares the workers between them by `weight` instead of
taking the tickets strictly by priority and age:

```toml
[projects.web]
weight = 2

[projects.api]
weight = 1
max_running = 3

[intake]
max_running_total = 8
urgent_priority = 90
```

Each pass, the Bridge first takes the urgent tickets (`priority` at or above `urgent_priority`) by priority and
age. Then it repeatedly takes the next ticket of the project that is furthest behind its share: the one with the
lowest number of unfinished jobs (queued or running) divided by its `weight`; a tie goes to the
project with the larger `weight`, then by priority and age.
Here `web` gets about two jobs for each job of `api`. Within one project, tickets still go by priority, then age.

Pauses, the quota reserve and the free slots of the route are checked first, as before. `max_running` caps the
unfinished jobs of one project and `max_running_total` those of all projects together; urgent tickets respect both
caps. `torca intake --dry-run` shows why a ticket waits, for example `fair share: project api at max_running 3`,
`pool at max_running_total 8` or, for a ticket passed over because another project had fewer jobs,
`fair share: project api is behind`.

The `weight` and `max_running` of a project in this file are its defaults. A value set with `torca project set`
(or from the web app) is kept in the Bridge's store and wins from the next intake pass, without a restart, until
it is reset; see [ticket-queues.md](ticket-queues.md#a-projects-queue-share-and-limit).

## Event sinks

`[[events.sinks]]` forwards torca's lifecycle events to a webhook; see [event-sinks.md](event-sinks.md) and the
[keys of a sink](#torcatoml-eventssinks).
