# Configuration

torca reads two TOML files, both from `~/.config/torca/` (or `TORCA_CONFIG_DIR`):

- `torca.toml`, mainly on the Bridge. `--config PATH` or `TORCA_CONFIG` names another file. **No entry is needed for a
  repository:** repositories live in the Bridge's store ([below](#repositories-in-the-store)). A repository profile in the
  file (how to build one repository) is a `[repos.<name>]` table, copied to the store once; profiles may also live in `projects/*.toml` next to it. The old name
  `[projects.<name>]` is still read for this release, see [repository profiles](#torcatoml-reposname).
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

See [config-migrate.md](config-migrate.md). Old names and removed settings are no errors; [the CLI reference](cli.md#notices-about-the-settings-files)
says which commands tell you about them.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | integer | `1` | format of the file |
| `bridge` | table | empty | the Bridge's identity and folders |
| `prefect` | table | empty | the Prefect server |
| `defaults` | table | empty | what a job gets when its repository profile and ticket say nothing |
| `repos` | tables | none | one per repository profile, `[repos.<name>]` (also read as `[projects.<name>]`) |
| `runners` | tables | `claude` | one per agent setup |
| `trackers` | tables | `tickets` | where work comes from |
| `publishers` | tables | none | how results are published |
| `routes` | tables | `default` | which workers may take a job |
| `notify` | table | empty | notices to you |
| `quota` | table | empty | subscription quota |
| `retry` | table | empty | retries of failed runs |
| `intake` | table | empty | the dispatcher |
| `reconcile` | table | empty | repair passes |
| `repos` | table | removed | no longer part of torca; ignored with a warning ([removed-repos.md](removed-repos.md)) |
| `budget` | table | empty | caps of all queues together; a queue's own windows are set with `torca queue set` |
| `gate` | table | removed | no longer part of torca; ignored with a warning ([removed-gate.md](removed-gate.md)) |
| `gateway` | table | empty | the gateway |
| `tickets` | table | empty | story files |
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

See [Which model a ticket takes](#which-model-a-ticket-takes).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `model` | string | `sonnet` | model, unless the project or ticket says otherwise |
| `timeout_s` | duration | `2h` | time limit of a job |
| `max_turns` | integer | `200` | turn limit of the agent |
| `budget_usd` | number | none | cost limit per job, as the SDK estimates it, for a ticket and project that set none |
| `runner` | string | `claude` | a `[runners.<name>]` |
| `route` | string | `default` | a `[routes.<name>]` |
| `publisher` | string | none | the `[publishers.<name>]` a repository registered by a ticket gets when more than one could serve it; unset means the only one |
| `protected_branches` | list of strings | `[]` | names and globs (`release/*`) a job never pushes to, besides the ticket's base and the repository's default branch as the remote reports it; a profile adds its own |
| `git` | table | empty | commit identity of all projects |

### torca.toml: `[defaults.git]`, `[repos.<name>.git]`

See [Commit identity](#commit-identity). A key a project leaves unset comes from `[defaults.git]`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | `torca` | author and committer name |
| `email` | string | `torca@localhost` | author and committer e-mail; always allowed |
| `allowed_emails` | list of strings | exactly `email` | globs of the e-mails a published commit may carry, e.g. `"*@example.org"` |

### torca.toml: `[repos.<name>]`

See [jobs.md](jobs.md), and [connect-github.md](connect-github.md). Profiles may also live in `projects/*.toml`.

A repository profile holds how to build one repository: `repo`, `publisher`, `route`, `base_branch`, `verify`,
`prompt`, `context_repos`, `after_job`, `mirror_path`, `cleanup`, `repo_settings`, `git`, `model`, `runner`,
`timeout_s`, `max_turns`, `budget_usd`, `branch_prefix`, `branch_slug`, `pr_title`, `pr_labels`, `draft`, `open_pr`,
`on_no_changes`, `workflow_push`, `required_sections` and `landing`. How its work is scheduled and grouped belongs to
[queues](ticket-queues.md). The name of a profile is the key tickets, tags and job keys store; it does not change
when the words people read do.

**Repositories in the store**

A repository is a record in the Bridge's store, with its name, address (never a credential), route, base branch,
publisher, the settings above, who made it, when, and how (`file`, `ticket` or `cli`). No entry in `torca.toml` is needed:

- `torca ticket add --repo` takes a known name **or** an address (`https://example.org/owner/name`,
  an ssh address, or `owner/name` when exactly one publisher can serve it). An unknown address is
  registered with the ticket, with the route of `[defaults]`, the publisher that serves its host (`[defaults] publisher` or
  `--publisher` when more than one does) and the remote's default branch as the base. Addresses are compared after the
  scheme, `.git`, the letter case and a trailing slash are removed, so two spellings are one record. Two
  repositories with the same short name get `owner-name`.
- Inside a git checkout, `torca ticket add` without `--repo` uses the address of the remote `origin` (a user name
  and password removed) and says which it took. It is read on the caller's machine, so it works with `--on` as well.
- Only an address on a host that a configured publisher serves is registered by a ticket. `file:`, `ext::`, local
  paths, an address that starts with `-` and one with a user name or password are refused; the message never repeats
  a credential.
- `verify`, `after_job`, `mirror_path`, `cleanup` and `repo_settings` run a command or name a path on a machine: only
  `torca repo set` (or the import) sets them, never a ticket, a story file or a web request.
- Before the first job, the Bridge looks at the repository with the publisher's read access (`read_token`, or the
  GitHub App) and keeps its default branch. If the forge does not find it, or does not allow it, the ticket is
  `blocked` with a message that names the repository and what to do, once; `torca ticket requeue` runs it after
  access was given. In an outage the ticket waits; without a read token on the Bridge it goes on, and the default
  branch is read without credentials (`main` when that fails: give the base branch then). torca never creates a
  repository on the forge.
- `torca repo add | set | list | show | remove` manage them (`--json`, and `--on` for the remote CLI); `remove` is
  refused while the repository has open tickets. Each change is one event; the same value again writes nothing.
- **The file is imported once.** At the first Bridge start each `[repos.*]` / `[projects.*]` entry is copied to the
  store under its present name, so tickets, queues, pauses and runs keep pointing at it. After that the store is the
  truth: an entry left in the file gives one warning that it can be deleted and names each setting whose value differs
  from the store. The file is never rewritten.

**Repository profiles, the old name and fold**

- `[projects.<name>]` is the old name of `[repos.<name>]` and is still read as the same thing for this release.
  `torca config validate` and the start of the Bridge and of a worker warn once per file that uses it. `torca config
  migrate --write` renames the tables in `torca.toml` and in `projects/*.toml`, keeps the comments, and copies each
  file to `<file>.bak-<n>` first (without `--write` it only shows the change).
- The same name in `[repos]` and in `[projects]` (in any of the files) is an error.
- `weight`, `max_running` and the `budget` windows of a profile no longer mean anything in a profile: they are a
  warning of `torca config validate`, not an error, and are ignored. All three belong to a queue (see
  [budgets.md](budgets.md)).
- `torca repo list` and `torca repo show <name>` print the profiles read-only, with the tickets running, ready and
  held (`--json` too). `torca project list` and `torca project show` stay as aliases and print one line saying so.
  `torca ticket add --repo <name>` is the documented option; `--project` is an alias.
- `torca repo fold <old> --into <repo> --queue <q> [--base <branch>] [--dry-run]` joins two profiles of one
  repository: every held or ready ticket of `<old>` gets the stored key `<repo>`, goes to queue `<q>` (it must exist)
  and, with `--base`, names that base. Both profiles must have the same repository address, or it is refused. The
  line keeps its order. Tickets that are claimed, running, in review, blocked or waiting for a retry are left alone
  and listed; run it again when they have ended. Each ticket gets one event (who, when, old and new project, queue
  and base); with `--dry-run` nothing is written, and a run with nothing left to move writes nothing.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `model` | string | from `[defaults]` | model for this project |
| `timeout_s` | duration | from `[defaults]` | time limit of a job |
| `max_turns` | integer | from `[defaults]` | turn limit |
| `runner` | string | from `[defaults]` | a `[runners.<name>]` |
| `route` | string | from `[defaults]` | a `[routes.<name>]` |
| `repo` | string | **required** | repository URL, without a user name or token |
| `base_branch` | string | the repository's default branch, read once by the Bridge | where work starts and pull requests go, unless a ticket or its queue names a `base` ([rules](ticket-queues.md#the-base-branch)) |
| `branch_prefix` | string | `torca` | result branches are pushed below this prefix |
| `branch_slug` | string | `{title}` | the readable part of the result branch; `{title}` and `{source_key}`, see [below](#the-tracker-key-in-titles-and-branches) |
| `publisher` | string | **required** | a `[publishers.<name>]` |
| `verify` | table | empty | tests and lint run after the agent |
| `on_no_changes` | `blocked` or `done` | `blocked` | ticket state if the agent changes nothing |
| `open_pr` | boolean | `true` | open a pull request |
| `draft` | boolean | `false` | open it as a draft |
| `pr_title` | string | `{title}` | title of the pull request; `{title}` and `{source_key}`, see [below](#the-tracker-key-in-titles-and-branches) |
| `pr_labels` | list of strings | `[]` | labels of the pull request; torca finds its pull requests by branch, never by label |
| `required_sections` | list of strings | unset | the `## <name>` headings this repository's tickets need, in place of `[tickets] required_sections`; `[]` for none; unset means the Bridge's list. `torca repo set NAME --set 'required_sections=["Why", "Tests"]'` sets it. A ticket that names a new repository by its address uses the Bridge's list |
| `protected_branches` | list of strings | `[]` | names and globs (`release/*`) a job never pushes to, added to those of `[defaults]`; the ticket's base and the repository's default branch are always protected |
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
| `budget` | table | empty | not used any more: set budget windows on the queue (`torca queue set --budget-day-usd …`); `torca config validate` warns |
| `promote` | `manual` or `on_pass` | removed | no longer part of torca; ignored with a warning ([removed-repos.md](removed-repos.md)) |
| `promote_via` | string | none | the `github`, `gitea` or `gitlab` publisher the Bridge reads pull requests through (the landing watch) |
| `gate` | table | removed | no longer part of torca; ignored with a warning ([removed-gate.md](removed-gate.md)) |
| `landing` | table | empty | how results land |
| `weight` | integer | `1` | **not used any more** (a warning of `torca config validate`): the project's queue has the share; see [Fair share](#fair-share) |
| `max_running` | integer | unset (no cap) | **not used any more** (a warning of `torca config validate`): the project's queue has the limit |

#### The tracker key in titles and branches

Trackers often find a pull request by the item's key in its title or branch. For a ticket that has a
[source](writing-tickets.md#where-a-ticket-came-from), `pr_title = "{source_key}: {title}"` gives
`APP-12: Add CSV export`, and `branch_slug = "{source_key} {title}"` gives `torca/42-app-12-add-csv-export/r1` (lower
case, cut at 40 characters). A ticket without a source key keeps its plain title in both.

### torca.toml: `[repos.<name>.verify]`

See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `commands` | list of strings | `[]` | tests and lint run after the agent |
| `timeout_s` | duration | `30m` | time for all commands together |
| `on_fail` | `draft_pr`, `fail` or `ignore` | `draft_pr` | what a failing command does to the result |

### torca.toml: `[repos.<name>.prompt]`

See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `template` | string | built in | your own prompt template |
| `append` | string | `""` | text added to the prompt |

### torca.toml: `[repos.<name>.context_repos]`

Entries of `context_repos`, `{ url, dest }`; they are never pushed. See [jobs.md](jobs.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | **required** | repository URL, without a user name or token |
| `dest` | string | **required** | relative folder inside the workspace |

### torca.toml: `[repos.<name>.cleanup]`

See [janitor.md](janitor.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `rebuildable` | list of strings | `node_modules`, `.venv`, `venv`, `target`, `dist`, `build`, `.next`, `.tox`, `__pycache__`, `.gradle`, `.cache` | folders deleted from a kept workspace |
| `delete_repo_on` | list of outcomes | `["success", "no_changes"]` | outcomes after which the clone is deleted at once |
| `keep_failed_h` | integer | `48` | hours to keep the clone of other jobs |

### torca.toml: `[repos.<name>.budget]`

Ignored, with a warning of `torca config validate`: the budget windows belong to a queue ([budgets.md](budgets.md)).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `day` | table | none | caps per day, `{ max_jobs = …, max_usd = … }` |
| `month` | table | none | caps per month |

### torca.toml: `[repos.<name>.landing]`

See [landing.md](landing.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `hold_on_overlap` | boolean | `true` | hold a ticket whose `touches` overlap an in-flight ticket of the same repository |
| `shared` | list of strings | `[]` | globs of files many tickets append to (changelogs, registries); they never cause a hold |
| `max_rebuilds` | integer | `2` | how often a conflicting result is [rebuilt](landing.md#acting-on-a-conflict) before the ticket is blocked |
| `keep_both` | list of strings | `[]` | globs of files whose additive conflicts the `merge` runner resolves by keeping both sides |
| `auto_resolve` | boolean | `true` | act on a detected conflict (merge run, rebuild); `false` only detects |

### torca.toml: `[runners.<name>]`

See [accounts.md](accounts.md) and the [runner plug-in keys](#plug-in-keys). `[runners.claude]` is built in.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | **required** | `claude_agent`, `codex_cli`, `gemini_cli`, `shell`, `merge` (or `fake` for tests) |
| `credentials` | `host_login` or secret ref | `host_login` | the login of the agent. `host_login` runs jobs with the worker's own login. A secret reference (`env:NAME`, `file:PATH`, `keyring:SERVICE/NAME`) is sent in the job as the reference, never the key; the worker resolves it with its own secrets (the environment of the worker's service, a file or the keyring of the worker's user, so define the secret on every machine that serves the runner) and gives the agent that key and no other login. The Bridge also publishes the reference (never the key) in the description of the runner's work queues, so the worker's periodic health check looks for that key and not for the machine's login: a host with the key and no login takes jobs. A bad key sets a sticky auth flag of its own, apart from the runner's host-login flag. A worker that cannot resolve it fails the job, which is blocked and not retried, with a message naming the reference. A worker older than 1.11.0 would use the machine's login instead, so the Bridge holds it until it is upgraded and `torca doctor` says which |
| `permission_mode` | string | `bypassPermissions` | **lets the agent run any command as the worker's user**; see [Security limits](operations.md#security-limits). Set on the Bridge |
| `repo_settings` | `ignore`, `instructions_only` or `allow` | `ignore` | default of the project key `repo_settings` |
| `enforce_budget` | boolean or `"auto"` | `true` | `false` passes no budget; `"auto"` only with API-key credentials |
| `options` | table | `{}` | passed to the runner; its keys are under [plug-in keys](#plug-in-keys) |
| `account` | string | `main` | quota account label; runners of one provider with one label share quota pauses and windows |
| `max_concurrent` | integer | none | most unfinished runs on the account; the lowest value on an account counts |

### torca.toml: `[trackers.<name>]`

See [github-issues.md](../plugins/torca-tracker-github-issues/docs/github-issues.md#importing-issues) and [github-app.md](github-app.md). `[trackers.tickets]` is built in; only `github_issues` (the package `torca-tracker-github-issues`, see [forge-plugins.md](forge-plugins.md)) takes keys besides `type`. Without the package, a `github_issues` tracker is a config error that names it.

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

See [forges.md](forges.md), [forge-gitea.md](../plugins/torca-forge-gitea/docs/forge-gitea.md), [forge-gitlab.md](../plugins/torca-forge-gitlab/docs/forge-gitlab.md) (the packages `torca-forge-gitea` and `torca-forge-gitlab`, see [forge-plugins.md](forge-plugins.md)) and the [publisher plug-in keys](#plug-in-keys).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | **required** | `github` (the worker opens the pull request), `gitea` or `gitlab` (for `promote_via` only: the Bridge reads pull requests through them; they cannot publish from a worker). `repos` is removed and refused ([removed-repos.md](removed-repos.md)) |
| `token` | secret ref | `""` | the Bridge's fallback for `read_token`; workers use `host.toml` `[secrets]`. |
| `read_token` | secret ref | `""` | used on the Bridge to read pull-request state. |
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
| `urgent_priority` | integer 0..100 | `100` | tickets with this `priority` or higher go before the queues' shares |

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

### torca.toml: `[budget]`

See [budgets.md](budgets.md). A reached cap pauses `all` until the window ends.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `day` | table | none | caps of all projects per day, `{ max_jobs = …, max_usd = … }` |
| `month` | table | none | caps of all projects per month |
| `window_tz` | string | `UTC` | time zone whose midnight starts a budget day or month |
| `assumed_cost_usd` | number | `0.0` | what a run that reported no cost (a subscription login) counts toward `max_usd` |

### torca.toml: `[budget.day]`, `[budget.month]`, `[repos.<name>.budget.day]`, `[repos.<name>.budget.month]`

See [budgets.md](budgets.md). The tables of a project are ignored, with a warning of `torca config validate`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `max_jobs` | integer | none (no cap) | most jobs in the window |
| `max_usd` | number | none (no cap) | most cost in the window |

### torca.toml: `[gate]` and `[projects.<name>.gate]` (removed)

The merge gate, the batch train and `torca review` are no longer part of torca ([removed-gate.md](removed-gate.md)).
A file that still has `[gate]` or a project's `gate` table loads: `torca config validate` exits 0 and names each such
table as a warning, and torca logs the same warning at start-up. The settings are ignored. Take them out when every
Bridge and worker runs this version.

### torca.toml: `[merger]` and `[repos.<name>.merger]` (removed)

The merger moved to `torca-merger` ([merger.md](merger.md)). A file that still has `[merger]` or a project's
`merger` table loads: `torca config validate` exits 0 and names each such table as a warning, and torca logs the
same warning at start-up. The settings are ignored. Take them out when every Bridge and worker runs this version.

### torca.toml: `[gateway]`

See [gateway.md](gateway.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | boolean | `false` | `torca up` starts `torca gateway run` and keeps Prefect on loopback ([more](gateway.md#torca-up-with-the-gateway)) |
| `listen` | string | `127.0.0.1:4220` | `HOST:PORT` the gateway listens on, plain HTTP ([more](gateway.md#proxy)) |
| `prefect_url` | string | `[prefect] api_url` | the Prefect API the gateway forwards to, ending in `/api` |
| `mcp` | bool | `false` | serve the MCP tools at `/mcp` to agents with an [agent token](mcp.md#over-http) (needs the `mcp` extra) |
| `mcp_origins` | list of strings | `[]` | origins (for example `https://console.example.org`) a browser page may call `/mcp` from; a request without an `Origin` header, or from the gateway's own origin, needs no entry |

### torca.toml: `[tickets]`

See [writing-tickets.md](writing-tickets.md).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `required_sections` | list of strings | `[]` | each must be a `## <name>` heading in a ticket's body, also when `torca ticket edit` changes the text; `[]` for none; a repository profile's own `required_sections` replaces it for that repository's tickets |
| `body_template` | string | from the required sections | the body `torca ticket guide` shows |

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
| `repos` | table | removed | no longer part of torca; ignored with a warning ([removed-repos.md](removed-repos.md)) |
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
(channel) and `gitlab` (publisher) add no keys.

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

See [forge-gitea.md](../plugins/torca-forge-gitea/docs/forge-gitea.md).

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

torca sets these on the jobs it makes for [landing](landing.md); you normally set none.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `base` | string | the job's base branch | `options.`: the branch to merge in |
| `keep_both` | list of strings | `[]` | `options.`: globs of files whose additive conflicts keep both sides |
| `empty_commit` | boolean | `false` | `options.`: make an empty commit when the merge changed nothing |

## Which model a ticket takes

A ticket names its model, or takes the model of its project, or of `[defaults]`. There are three layers, from lowest
to highest precedence: `[defaults]`, the project, the ticket. A key a layer leaves out comes from the layer below.
A ticket can say `model`, `timeout_s`, `max_turns`, `budget_usd`, `runner` and `route`; a project the same; `[defaults]`
the same. `budget_usd` is passed only if the chosen runner enforces budgets (`enforce_budget`).

```toml
[defaults]
model = "sonnet"

[repos.api]
model = "opus"   # every ticket of api, unless the ticket names another
```

`torca ticket show <id>` ends with a "Resolved" block (`resolved` with `--json`): runner, model and limits, each with
the layer that set it (`ticket`, `project` or `defaults`).

**Tiers, sizes and kinds are gone.** `[tiers]`, `[sizes]`, `[tickets.kinds]`, `[tickets.label_prefix]`, and `tier` and
`size` of `[defaults]` and of a project are no longer part of torca. A file that still has them loads: `torca config
validate` and the start of a Bridge or worker give a warning for each ("no longer part of torca, ignored"), and the
setting does nothing. Remove them when every Bridge and worker runs this version. A new ticket that names a `tier` or
`size` is refused; name a `model` instead. A ticket already in the store keeps its `tier` or `size`; the value is
ignored and `torca ticket show` says so. See [tiers-and-sizes.md](tiers-and-sizes.md).

## Story tickets

`[tickets]` sets what every ticket of a [story file](writing-tickets.md) must hold.

```toml
[tickets]
required_sections = ["Why", "What to build", "Tests"]  # none by default
```

## torca Cloud

`[cloud]` connects the Bridge to a web app (your own [torca webOS](cloud.md), or a hosted one); without it nothing connects. `torca web connect`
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

## How a project publishes

A project publishes its results through its `publisher`, of `type = "github"`: the worker clones the project's `repo`,
pushes the result branch to GitHub and opens the pull request. The worker needs a GitHub token in `host.toml`
`[secrets]`, unless the publisher has `auth = "app"`: then the Bridge lends each job its token through the gateway and
the worker needs only its host token ([how](github-app.md#workers-without-a-github-token)). `promote_via` names the
forge publisher the landing watch reads pull requests through. The merge gate, torca repos, `promote` and the `repos`
publisher are removed ([removed-gate.md](removed-gate.md), [removed-repos.md](removed-repos.md)).

```toml
[publishers.github]
type = "github"
token = "env:GITHUB_TOKEN"

[repos.api]
repo = "https://github.com/example-org/api.git"
publisher = "github"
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

[repos.web.git]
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

Ticket queues share the workers; a project has no weight or limit of its own ([ticket queues](ticket-queues.md)):

```bash
torca queue set web --weight 2
torca queue set api --max-running 3
```

```toml
[intake]
max_running_total = 8
urgent_priority = 90
```

Each pass, the Bridge first takes the urgent tickets (`priority` at or above `urgent_priority`) by queue priority and
then the line. Then, for queue priority `high`, `normal`, `low`, it repeatedly takes the head of the line of the queue
that is furthest behind its share: the one with the lowest number of unfinished jobs (queued or running) divided by
its `weight`; a tie goes to the queue with the larger `weight`, then by priority and age. Here `web` gets about two
jobs for each job of `api`.

Pauses, the quota reserve and the free slots of the route are checked first, as before. A queue's `max running` caps
its unfinished jobs and `max_running_total` those of all queues together; urgent tickets respect both caps.
`torca intake --dry-run` shows why a ticket waits, for example `queue api is at its limit of 3`,
`pool at max_running_total 8` or, for a ticket passed over because another queue was further behind its share,
`behind queue web`.

`weight` and `max_running` in `[repos.<name>]` are not used any more: `torca config validate` warns, and a value
set with `torca project set` before is kept in the store and not used (see
[the upgrade](ticket-queues.md#the-upgrade-to-one-rule)).

## Event sinks

`[[events.sinks]]` forwards torca's lifecycle events to a webhook; see [event-sinks.md](event-sinks.md) and the
[keys of a sink](#torcatoml-eventssinks).
