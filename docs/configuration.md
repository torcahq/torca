# Configuration (Release 1)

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

Durations are seconds or strings such as `"45s"`, `"30m"`, `"6h"` or `"2d"`. A "secret ref" is `env:NAME` or
`file:PATH`, never the secret itself (see [operations.md](operations.md#tokens)). Example files:
[torca.toml](../examples/torca.toml) and [host.toml](../examples/host.toml).

| File and table | Key | Default | Meaning |
|---|---|---|---|
| torca and host, top level | `version` | `1` | format of the file; see [config-migrate.md](config-migrate.md) |
| torca `[bridge]` | `installation` | generated | id that is part of every job key; do not change it later |
| torca `[bridge]` | `data_dir` | `~/.local/share/torca` | holds `torca.db` |
| torca `[bridge]` | `state_dir` | `~/.local/state/torca` | lock and state files |
| torca `[prefect]` | `api_url` | `http://127.0.0.1:4210/api` | the Prefect server, as the Bridge reaches it |
| torca `[prefect]` | `ui_url` | `api_url` without `/api` | the Prefect UI as you open it, used for run links, e.g. `"https://prefect.example.com"` |
| torca `[prefect]` | `pool` | `torca` | work pool name; workers need the same value |
| torca `[prefect]` | `database_url` | SQLite | secret ref to the PostgreSQL URL of the server `torca up` starts, see [up.md](up.md) |
| torca `[prefect]` | `database_tls` | on unless loopback | `true` or `false`: TLS to that database |
| torca `[prefect]` | `database_wait_s` | `120` | how long `torca up` waits for that database to accept a connection |
| torca `[defaults]` | `model` | `sonnet` | model, unless the project or ticket says otherwise |
| torca `[defaults]` | `timeout_s` | `2h` | time limit of a job |
| torca `[defaults]` | `max_turns` | `200` | turn limit of the agent |
| torca `[defaults]` | `runner` | `claude` | a `[runners.<name>]` |
| torca `[defaults]` | `route` | `default` | a `[routes.<name>]` |
| torca `[projects.<name>]` | `model` | from `[defaults]` | model for this project |
| torca `[projects.<name>]` | `timeout_s` | from `[defaults]` | time limit |
| torca `[projects.<name>]` | `max_turns` | from `[defaults]` | turn limit |
| torca `[projects.<name>]` | `runner` | from `[defaults]` | runner |
| torca `[projects.<name>]` | `route` | from `[defaults]` | route |
| torca `[projects.<name>]` | `repo` | **required** | repository URL, without a user name or token |
| torca `[projects.<name>]` | `base_branch` | `main` | where work starts and pull requests go |
| torca `[projects.<name>]` | `branch_prefix` | `torca` | result branches are pushed below this prefix |
| torca `[projects.<name>]` | `publisher` | **required** | a `[publishers.<name>]` |
| torca `[projects.<name>]` | `on_no_changes` | `blocked` | ticket state if the agent changes nothing: `blocked` or `done` |
| torca `[projects.<name>]` | `open_pr` | `true` | open a pull request |
| torca `[projects.<name>]` | `draft` | `false` | open it as a draft |
| torca `[projects.<name>]` | `pr_labels` | `["agent"]` | labels of the pull request |
| torca `[projects.<name>]` | `workflow_push` | `false` | the worker's token may change `.github/workflows/`; [keep it off](connect-github.md#workflow-files) |
| torca `[projects.<name>]` | `after_job` | `[]` | shell commands run on the worker after every job, 60 s each |
| torca `[projects.<name>]` | `mirror_path` | none | local mirror on the worker that speeds up clones |
| torca `[projects.<name>]` | `context_repos` | `[]` | list of `{ url, dest }`: extra repositories cloned into the workspace folder `dest`, never pushed |
| torca `[projects.<name>]` | `repo_settings` | from the runner | what of the repository's agent settings is loaded: `ignore`, `instructions_only` (its `CLAUDE.md` files) or `allow` |
| torca `[projects.<name>]` | `budget_usd` | none | cost limit per job, as the SDK estimates it |
| torca `[projects.<name>.budget]` | `day`, `month` | none | this project's caps per day or month, `{ max_jobs = …, max_usd = … }`; see [budgets](budgets.md) |
| torca `[projects.<name>]` | `weight` | `1` | the project's share of the workers against other projects; see [Fair share](#fair-share) |
| torca `[projects.<name>]` | `max_running` | unset (no cap) | most jobs of the project queued or running at once |
| torca `[projects.<name>]` | `promote` | `manual` | torca repos only: `manual`, or `on_pass` to promote a passing result to GitHub; see [below](#torca-repos-and-promote) |
| torca `[projects.<name>]` | `promote_via` | none | torca repos only: the `type = "github"` publisher that promotes; required with `on_pass` |
| torca `[projects.<name>.gate]` | `enabled` | `false` | merge this project's pull requests through the [merge gate](gate.md); needs `promote_via` |
| torca `[projects.<name>.gate]` | `ci_timeout_s`, `method`, `required_checks` | from `[gate]` | this project's values of the `[gate]` keys |
| torca `[projects.<name>.gate]` | `mode` | `serial` | `serial` merges pull requests one at a time; `batch` lands approved results with the [batch train](gate.md#batch-train) (torca repos projects) |
| torca `[projects.<name>.gate]` | `max_batch` | `12` | at most this many results in one batch candidate |
| torca `[projects.<name>.gate]` | `test` | the project's `verify` commands | the commands the batch train runs on a candidate |
| torca `[projects.<name>.landing]` | `hold_on_overlap` | `true` | hold a ticket whose `touches` overlap an in-flight ticket of the same repository ([landing](landing.md)) |
| torca `[projects.<name>.landing]` | `shared` | `[]` | globs of files many tickets append to (changelogs, registries); they never cause a hold |
| torca `[projects.<name>.landing]` | `max_rebuilds` | `2` | how often a conflicting result is rebuilt on the new base before the ticket is blocked ([landing](landing.md#acting-on-a-conflict)) |
| torca `[projects.<name>.landing]` | `keep_both` | `[]` | globs of files whose additive conflicts the `merge` runner resolves by keeping both sides |
| torca `[projects.<name>.landing]` | `auto_resolve` | `true` | act on a detected conflict (merge run, rebuild); `false` only detects |
| torca `[projects.<name>.verify]` | `commands` | `[]` | tests and lint run after the agent |
| torca `[projects.<name>.verify]` | `timeout_s` | `30m` | time for all commands together |
| torca `[projects.<name>.verify]` | `on_fail` | `draft_pr` | `draft_pr`, `fail` or `ignore` |
| torca `[projects.<name>.prompt]` | `template` | built in | your own prompt template |
| torca `[projects.<name>.prompt]` | `append` | `""` | text added to the prompt |
| torca `[projects.<name>.cleanup]` | `rebuildable` | dependency and build folders | folders deleted from a kept workspace |
| torca `[projects.<name>.cleanup]` | `delete_repo_on` | `["success", "no_changes"]` | outcomes after which the clone is deleted at once |
| torca `[projects.<name>.cleanup]` | `keep_failed_h` | `48` | hours to keep the clone of other jobs |
| torca `[runners.<name>]` | `type` | **required** | `claude_agent` (or `fake` for tests); `[runners.claude]` is built in |
| torca `[runners.<name>]` | `credentials` | `host_login` | Release 1 jobs always use the worker's own Claude login; other values are not passed to jobs yet |
| torca `[runners.<name>]` | `permission_mode` | `bypassPermissions` | **lets the agent run any command as the worker's user**; see [Security limits](operations.md#security-limits). Set on the Bridge |
| torca `[runners.<name>]` | `repo_settings` | `ignore` | default of the project key above |
| torca `[runners.<name>]` | `enforce_budget` | `true` | `false` passes no budget; `"auto"` only with API-key credentials |
| torca `[runners.<name>]` | `options` | `{}` | passed to the runner; for `claude_agent`: `tools`, `allowed_tools`, `disallowed_tools`, `setting_sources`, `cli_path` |
| torca `[runners.<name>]` | `account` | `main` | the quota account label; runners of one provider with the same label share quota pauses and windows (`account:<provider>/<label>`, see [accounts](accounts.md)) |
| torca `[runners.<name>]` | `max_concurrent` | none | at most this many unfinished runs of all runners on the account; the lowest value on an account counts |
| torca `[trackers.<name>]` | `type` | **required** | `tickets` (the queue; `[trackers.tickets]` is built in) or `github_issues` (imports labelled issues as tickets, see [Importing issues](github-issues.md#importing-issues)). The keys below are only for `github_issues` |
| torca `[trackers.<name>]` | `repos` | **required** | repositories as `owner/name`; each must belong to exactly one project |
| torca `[trackers.<name>]` | `ready_label` | `agent` | the label that asks for work |
| torca `[trackers.<name>]` | `allowed_actors` | `[]` | GitHub logins trusted to apply the label without write access |
| torca `[trackers.<name>]` | `token` | **required** | secret ref of the GitHub token; not with `auth = "app"` |
| torca `[trackers.<name>]` | `api_url` | github.com | API address of a GitHub Enterprise server |
| torca `[trackers.<name>]` | `auth` | `token` | `app`: use the GitHub App `app_id` instead of `token` ([github-app.md](github-app.md)) |
| torca `[trackers.<name>]` | `app_id` | none | with `auth = "app"`: the GitHub App's id |
| torca `[trackers.<name>]` | `private_key` | `""` | with `auth = "app"`: secret ref of the app's private key |
| torca `[publishers.<name>]` | `type` | **required** | `github` (the worker opens the pull request) or `repos` (the worker pushes to the Bridge's torca repos) |
| torca `[publishers.<name>]` | `token` | `""` | secret ref; the Bridge's fallback for `read_token`. Workers take their token from `host.toml` `[secrets]`. Not allowed for `repos` |
| torca `[publishers.<name>]` | `read_token` | `""` | secret ref used on the Bridge to read pull-request state. Not allowed for `repos` |
| torca `[publishers.<name>]` | `api_url` | github.com | API address of a GitHub Enterprise server; the Bridge uses it, workers do not yet |
| torca `[publishers.<name>]` | `auth` | `token` | `app`: the Bridge mints GitHub App installation tokens; no `token` or `read_token`, and only for `promote_via` ([github-app.md](github-app.md)) |
| torca `[publishers.<name>]` | `app_id` | none | with `auth = "app"`: the GitHub App's id |
| torca `[publishers.<name>]` | `private_key` | `""` | with `auth = "app"`: secret ref (`file:`) of the app's private key |
| torca `[routes.<name>]` | `requires` | `[]` | capabilities a worker must have; `[routes.default]` is built in |
| torca `[routes.<name>]` | `priority` | `10` | lower numbers are served first |
| torca `[notify]` | `cooldown` | `30m` | time before the same notice is sent again |
| torca `[notify.channels.<name>]` | `type` | **required** | `stdout` or `command` |
| torca `[notify.channels.<name>]` | `argv` | `[]` | the program of a `command` channel |
| torca `[quota]` | `default_pause` | `30m` | pause when a quota limit gives no reset time |
| torca `[quota]` | `inline_wait_s` | `120` | accepted, not used in Release 1 |
| torca `[quota]` | `reserve` | unset (off) | a fraction 0..1: start no job on a runner while one of its Claude usage windows is used this much, until that window resets; see below |
| torca `[budget]` | `window_tz` | `UTC` | the time zone whose midnight starts a budget day or month ([budgets](budgets.md)) |
| torca `[budget]` | `assumed_cost_usd` | `0.0` | what a run that reported no cost (a subscription login) counts toward `max_usd` |
| torca `[budget]` | `day`, `month` | none | caps of all projects together, `{ max_jobs = …, max_usd = … }`; a reached cap pauses `all` until the window ends |
| torca `[retry]` | `task_attempts` | `1` | runs allowed for a task failure before the ticket is blocked |
| torca `[retry]` | `infra_backoff` | `["1m", "5m", "15m"]` | waits between retries after infrastructure failures |
| torca `[retry]` | `max_declines` | `5` | declined runs before one counts as an infrastructure failure |
| torca `[retry]` | `decline_delay_s` | `90` | wait before a declined job is submitted again |
| torca `[intake]` | `poll_interval_s` | `30` | time between dispatcher passes |
| torca `[intake]` | `lookahead` | `2` | jobs queued ahead of free slots |
| torca `[intake]` | `max_claims_per_pass` | `10` | most tickets claimed in one pass |
| torca `[intake]` | `max_body_bytes` | `49152` | longer ticket texts are cut |
| torca `[intake]` | `max_running_total` | unset (no cap) | most jobs queued or running at once over all projects |
| torca `[intake]` | `urgent_priority` | `100` | tickets with this `priority` or higher go before the fair share |
| torca `[reconcile]` | `interval_s` | `60` | time between repair passes |
| torca `[reconcile]` | `lease_timeout_s` | `5m` | silence after which a host's jobs count as lost |
| torca `[reconcile]` | `report_grace_s` | `120` | wait for a finished run's report |
| torca `[reconcile]` | `claim_grace_s` | `120` | wait before a claim without a run is repaired |
| torca `[reconcile]` | `pending_timeout_s` | `10m` | how long a run may stay pending |
| torca `[reconcile]` | `route_starved_after_s` | `15m` | a `route_starved` notice when a ready ticket's route has had no fresh, accepting host this long |
| torca `[reconcile]` | `host_forget_after_s` | `7d` | a host silent this long is [forgotten](hosts.md) |
| torca `[reconcile]` | `api_grace_s` | `10m` | accepted, not passed to workers in Release 1 |
| torca `[repos]` | `ssh_host` | none | how workers reach the Bridge over SSH, `host` or `user@host`; unset means only a worker on the Bridge machine can use torca repos |
| torca `[repos]` | `path` | `<data_dir>/repos` | folder of the torca repos entries, one `<project>.git` each |
| torca `[repos]` | `keep_days` | `30` | days after a `done` or `cancelled` ticket's last change before its result branches are pruned; `0` never prunes |
| torca `[gate]` | `ci_timeout_s` | `1h` | how long the [merge gate](gate.md) waits for pending checks before it blocks the ticket |
| torca `[gate]` | `method` | `squash` | how the gate merges: `merge`, `squash` or `rebase` |
| torca `[gate]` | `required_checks` | the forge's checks | names of the checks whose failure blocks; unset means any failed check |
| torca `[gateway]` | `enabled` | `false` | `torca up` starts `torca gateway run` and keeps Prefect on loopback; see [Gateway](gateway.md#torca-up-with-the-gateway) |
| torca `[gateway]` | `listen` | `127.0.0.1:4220` | `HOST:PORT` that `torca gateway run` listens on, plain HTTP; see [Gateway](gateway.md#proxy) |
| torca `[gateway]` | `prefect_url` | `[prefect] api_url` | the Prefect API the gateway forwards to, ending in `/api` |
| host (top level) | `name` | the machine's host name | the worker's name |
| host (top level) | `scratch` | `~/.local/share/torca/work` | folder for job workspaces (`join` picks the one with most space) |
| host (top level) | `limit` | cores // 6, at least 1 | jobs at once; `join` requires `--limit` on WSL2 |
| host (top level) | `capabilities` | `[]` | declared capabilities, added to the detected ones such as `os:linux` and `wsl`; `sandbox:…` entries are ignored (see `[sandbox]`) |
| host (top level) | `routes` | `"auto"` | serve every route this host satisfies, or a list of route names |
| host (top level) | `allowed_repos` | `[]` (any) | repositories this host accepts: a URL, a path, `host/owner/name`, or `owner/name` (GitHub over HTTPS or SSH) |
| host (top level) | `pass_env` | `[]` | names of environment variables jobs may see |
| host `[bridge]` | `api_url` | `http://127.0.0.1:4210/api` | the Bridge's Prefect server, as this host reaches it |
| host `[bridge]` | `token` | none | this host's [gateway](gateway.md#torca-up-with-the-gateway) token, a secret ref such as `file:~/.config/torca/host-token` |
| host `[guards]` | `min_free_disk_gb` | `20` | free space needed to take a job |
| host `[guards]` | `extra_disk_paths` | `[]` | more paths that need that space, for example the Windows drive under WSL2 |
| host `[guards]` | `min_free_ram_gb` | `4` | available memory needed to take a job |
| host `[guards]` | `max_load_per_cpu` | `2.0` | highest 5-minute load average per CPU to take a job; `"off"` turns the check off |
| host `[guards]` | `max_clock_skew_s` | `120` | largest clock difference to the Prefect server to take a job |
| host `[guards]` | `probe_ttl_s` | `600` | how long a runner check is cached |
| host `[guards]` | `max_workspace_gb` | none (no limit) | a job whose workspace grows past this is stopped as `infra_failure` (`workspace over <n> GB`), without publishing; measured every 30 s |
| host `[secrets]` | `<name>` | none | secret refs; the publisher token is the entry named like the publisher, else `github_token` |
| host `[repos]` | `ssh_key` | none | private key file this worker uses to reach the Bridge's torca repos over SSH |
| host `[repos]` | `ssh_command` | none | a full ssh command for that, as in `GIT_SSH_COMMAND` |
| host `[janitor]` | `job_keep_days` | `14` | days a finished job's folder is kept; see [The host janitor](janitor.md) |
| host `[janitor]` | `interval_s` | `3600` | how often the worker looks for folders to delete |
| host `[janitor]` | `archive` | `true` | archive `meta.json`, `logs/` and `out/` before a job folder is deleted |
| host `[janitor]` | `archive_dir` | `<state>/archive` | where the archives go |
| host `[janitor]` | `archive_keep_days` | `30` | days an archive is kept |
| host `[janitor]` | `evict_mirrors` | `[]` | git mirror folders under scratch that may be deleted when scratch is low on space |
| host `[sandbox]` | `mode` | `"none"` | `none`, `bwrap`, `systemd` or `bwrap+systemd`; see [Sandboxing jobs](sandbox.md) |
| host `[sandbox]` | `memory_max`, `cpu_quota`, `tasks_max` | unset | limits of the `systemd` modes, for example `"4G"`, `"200%"`, `512` |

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

| Table | Key | Meaning |
|---|---|---|
| `[tiers.<name>]` | `describe` | **required**: what belongs in this tier |
| `[tiers.<name>]` | `chain` | **required**: 1 to 5 `{ runner, model }` steps, each runner at most once; `runner` is a `[runners.<name>]`; see [Tier chains](tiers.md) |
| `[tiers.<name>]` | `allow_downgrade`, `retry_on_next` | `false`; after the chain, the steps of the tiers below follow; `retry_on_next` is reserved, see [Tier chains](tiers.md) |
| `[tiers.<name>]` chain step | `budget_factor` | `1.0`: the step's budget is the size's `budget_usd` times this |
| `[sizes.<name>]` | `timeout_s`, `max_turns`, `budget_usd` | limits of a job; each is optional, at least one is set |
| `[defaults]`, `[projects.<name>]` | `tier`, `size` | optional; must name a `[tiers.<name>]` or `[sizes.<name>]` table |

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

| Table | Key | Meaning |
|---|---|---|
| `[tickets]` | `required_sections` | each must be a `## <name>` heading in the ticket's body; default as above, `[]` for none |
| `[tickets]` | `body_template` | the body `torca ticket guide` shows; unset means one made of the required sections |
| `[tickets]` | `kinds` | `<name> = { tier, describe }`: the default tier of a ticket labelled `kind:<name>`, see [Ticket kinds](kinds.md) |
| `[tickets]` | `label_prefix` | `{ kind }`: how a kind label begins; default `"kind:"` |

## torca repos and promote

A project publishes its results in one of two ways, chosen by the `type` of its `publisher`:

- `type = "github"` (the Release 1 path): the worker clones the project's `repo`, pushes the result branch to GitHub and
  opens the pull request. The worker needs a GitHub token in `host.toml` `[secrets]`.
- `type = "repos"` (torca repos): the worker clones from and pushes to the project's entry on the Bridge,
  `<[repos] path>/<project>.git`. The Bridge then promotes the result to GitHub with the publisher named in
  `promote_via`: by hand (`promote = "manual"`), or as soon as the job passes (`promote = "on_pass"`). **A worker needs no
  GitHub token for a `repos` project**, and a `repos` publisher takes no `token` or `read_token`.

The worker's clone URL comes from the Bridge: `ssh://<ssh_host><entry path>` when `[repos] ssh_host` is set, else
`file://<entry path>`, which only a worker on the Bridge machine can open. Tickets still name the project's GitHub
repository (`repo`), so nothing changes for whoever files them.

`torca config validate` refuses: `promote_via` that is not a `type = "github"` publisher; `promote = "on_pass"` or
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

| Table | Key | Default | Meaning |
|---|---|---|---|
| `[defaults.git]`, `[projects.<name>.git]` | `name` | `torca` | author and committer name |
| `[defaults.git]`, `[projects.<name>.git]` | `email` | `torca@localhost` | author and committer e-mail; always allowed |
| `[defaults.git]`, `[projects.<name>.git]` | `allowed_emails` | exactly `email` | globs of the e-mails a published commit may carry, e.g. `"*@example.org"` |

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
not counted, and nothing is known until a job has run. The account is the runner name, so runners that share one
Claude login are tracked apart.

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
lowest number of unfinished jobs (queued or running) divided by its `weight`; a tie goes by priority and age.
Here `web` gets about two jobs for each job of `api`. Within one project, tickets still go by priority, then age.

Pauses, the quota reserve and the free slots of the route are checked first, as before. `max_running` caps the
unfinished jobs of one project and `max_running_total` those of all projects together; urgent tickets respect both
caps. `torca intake --dry-run` shows why a ticket waits, for example `fair share: project api at max_running 3`,
`pool at max_running_total 8` or, for a ticket passed over because another project had fewer jobs,
`fair share: project api is behind`.

## Event sinks

`[[events.sinks]]` forwards torca's lifecycle events to a webhook; see [event-sinks.md](event-sinks.md). Keys of one
sink: `name`, `type` (`"webhook"`), `url`, `token` (secret ref, default `""`), `kinds` (globs, default `["*"]`),
`batch_max` (default `100`) and `from_start` (default `false`).
