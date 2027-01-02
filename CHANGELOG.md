# Changelog

All notable changes to torca are documented here. The project follows [Semantic Versioning](https://semver.org/).

Entries are collected from fragments in `changes/` with [towncrier](https://towncrier.readthedocs.io/) at release time.

<!-- towncrier release notes start -->

# torca 1.14.0 (2027-01-02)

## Added

- A repository profile can set `required_sections`, the headings its tickets need, in place of `[tickets] required_sections` (`torca repo set NAME --set 'required_sections=["Why", "Tests"]'`; `[]` for none, unset for the Bridge's list). Story files, `--dry-run`, `ticket edit` and the MCP tools check each ticket against its own repository; `torca ticket guide` and `repos_list` show each list. (REPO-SECTIONS)
- A review can say which older review it repeats (`--repeats ID`, `repeats` in a story file or JSON line); a ticket that waits for a PASS of the older one then waits for the newest review of that chain that is not cancelled. (REVIEW-REPEATS)

## Changed

- Tickets that push onto the same branch (`push_to`) now run one after another: intake does not claim a ticket while another ticket of the repository is `claimed`, `running` or `retry` on that branch, and the waiting ticket shows the reason `push_to` (`waits for ticket 12, which pushes onto BRANCH`). `in_review` tickets do not hold the branch, so fix tickets need no `after` between them. (PUSH-TO-SERIAL)

## Fixed

- A ticket with `push_to` and no `start_ref` now starts from the tip of the `push_to` branch, so its push is a fast-forward instead of being refused. `ticket show` says where the job starts. (PUSH-TO-START)
- The check of a story file finds a review that repeats a review of another repository of the same file, before anything is added. `torca ticket guide` says where a ticket with `push_to` starts and what `repeats` does. (FOLLOW-UPS-1-14)


# torca 1.13.0 (2027-01-02)

## Changed

- Claude is part of every installation: `uv tool install --python 3.12 torca-cli` is enough, and `torca-cli[claude]` still works. How to use another agent is in docs/runner-plugins.md. (CLAUDE-DEFAULT)
- Every argument and option has a help text, and the help of `torca web`, `torca bridge`, `torca worker`, `torca intake` and `torca plan` says in plain words what each command does. `torca queue add` no longer shows a NAME that it refuses. (HELP-TEXTS)

## Fixed

- `torca connect github --repo` refuses a token that may not open pull requests, and without `--repo` it says what was not checked; a fine-grained token no longer gets a false warning about admin rights; a 403 of GitHub names the missing permission. Before, the first ticket did its work and was then refused. The note about a missing Claude login says to install Claude Code when there is no `claude` command, and agents no longer write "nothing is pushed" into pull requests. (CONNECT-CHECKS)


# torca 1.12.1 (2027-01-01)

## Changed

- torca is licensed under the GNU Affero General Public License, version 3 (AGPL-3.0). Version 1.12.0 and earlier ones stay available under Apache-2.0. For other terms, write to hello@torcahq.com. (AGPL-LICENSE)


# torca 1.12.0 (2027-01-01)

## Added

- The docs now say that you can host the web app yourself: `docs/cloud.md` is the guide to connecting torca webOS (or a hosted web app) with `torca web ...`, explains the address rule (`http://127.0.0.1:3310` on the Bridge machine, `https://` for any other), and says the Bridge needs Linux or WSL2. New example unit `docs/examples/systemd/torca-web.service` for `torca web run` (not needed with `torca up`), the README and the team quickstart mention torca webOS, and the install line in `docs/operations.md` is the PyPI one (`torca-cli`). (WEB-DOCS)
- `torca web` is the documented name of the `torca cloud` commands (`connect`, `status`, `accept`, `share`, `disconnect`, `run`); `torca cloud` keeps working without a warning and shows in the help as the older name. Help texts and messages name "a torca web app (your own torca webOS, or a hosted one)", and after a successful `torca web connect` the output says what to do next (`torca web run`, or `torca up`). Files, the `[cloud]` table, `TORCA_CLOUD_URL`, JSON output and the protocol name do not change. (WEB-NAME)
- `torca up` also starts `torca web run` when `[cloud]` is configured (pid file `web.pid` and log `web.log` beside the others), and `torca down` stops it when `torca up` started it. `--foreground` covers it, `--no-web` leaves it out, and a connector that already runs (also one run by a service) is not started twice. A connector that fails to start never stops the Bridge or the worker: `up` prints a note with the log's path. The output gets a `web app:` line, and the JSON view the new fields `web` and `web_url`; `torca down` lists the connector only when it stopped it. (WEB-UP)

## Fixed

- `torca connect github` now also gives this machine's worker the token: when `host.toml` uses this Bridge and has neither a `[secrets]` entry named like the publisher nor `github_token`, the same `file:` or `keyring:` reference is added there (comments and layout kept, an existing entry never changed, both files written or neither; a worker that `torca up` runs without a `host.toml` gets one); `--no-worker-token` skips it, and with no usable `host.toml` one line says what each worker needs. `--json` has `worker`, `worker_host_config` and `worker_note`. A worker without a token now fails with `publisher auth: no token: the worker <host> has no GitHub token; add github_token = "file:..." under [secrets] in its host.toml, then torca resume repo:<name>`, and the pause note, the ticket comment and the notice say "has no token" instead of "rejected its token" (the latter only when the forge refused one). The config comment of `torca up` names `[repos.<name>]`, and the last line of `connect github` says `torca ticket add "TITLE" --repo OWNER/NAME`. (CONNECT-WORKER-TOKEN) (CONNECT-WORKER-TOKEN)
- A runner that cannot tell whether it is logged in, such as the `shell` runner, no longer counts as logged out. Before, its tickets waited forever with "runner … logged out on every host". (RUNNER-LOGIN)
- `torca up` says when an agent is missing or not logged in on this machine and what to run, and a worker notices a new login within about a minute instead of up to ten. `torca up --bind` with another address now changes `api_url` in `torca.toml`, and in `host.toml` when this machine's worker used the old one (it is refused while torca still runs on the old address), and starts the worker there. The `torca worker join` line is printed only when other machines can reach the server; in `torca up --json`, `join_command` is `null` until then. (UP-FIRST-RUN) (UP-FIRST-RUN)
- `torca up` on a new installation makes the Bridge's store before it starts the Bridge, so the web connector finds it. Before, the connector exited when `torca web connect` was followed by `torca up` within the Bridge's first minute. (WEB-STORE)
- After `torca up --bind` with a new address, `torca up` says so when the worker of the same machine still connects to loopback, where the server no longer listens. Before, it said `worker: running` while that worker took no jobs. (WORKER-ADDRESS)
- On WSL the `torca worker join` command that `torca up` prints for its own machine includes the `--limit` that WSL requires, and the error without it says what to add. (WSL-JOIN)


# torca 1.11.1 (2026-12-31)

## Fixed

- Review verdicts are read by the CommonMark fence rules (a quoted verdict line no longer counts and the real one is no longer hidden), and a review that ends blocked for lack of a single verdict keeps its answer for `torca ticket show`. The docs list every story-file key and say where a verdict line may be. (VERDICT-FIX)


# torca 1.11.0 (2026-12-31)

## Before you upgrade

- Upgrade the Bridge first, then the workers ([Upgrading](docs/upgrade.md)). The Bridge's store gains a few columns and one table; `torca bridge upgrade` backs it up first.
- Upgrade every worker before you add a `report` or `review` ticket.
- If a runner sets `credentials` to a secret reference, workers older than 1.11.0 are held until they are upgraded.

## Added

- A ticket can wait for a review to say PASS: `after_pass` (in a story file, `ticket add --after-pass`, `--json` and `ticket edit`) keeps the ticket waiting after a BLOCK, while a plain `after` starts on any finished review. Only a `review` ticket can be named, and `ticket show` and `work_stuck` say what the review said. (AFTER-PASS)
- A new page, [A queue is one piece of work](docs/feature-queues.md), says what a queue and a group are with a feature over two repositories as the example; it is linked from the README, `ticket-queues.md` and `writing-tickets.md`. `ticket-queues.md` now describes `blocked`, `stuck` and `needs attention`, says that a blocked ticket can be cancelled, and no longer says that a failed verify pauses a repository. (QUEUE-DOCS)
- Report and review tickets have a page: `docs/reports.md` covers `delivers`, `from_ref`, the verdict, the 8 KB limit, reading the report back, and exactly what "pushes nothing" promises. The README no longer says every ticket becomes a pull request. (REPORT-DOCS)
- A ticket can say what it delivers (`delivers`: change, report or review) and, for a report or review, the base of the range it reads (`from_ref`): in a story file, `ticket add --delivers/--from-ref`, `--json -` lines and `ticket edit` (before its first run). Files without them give `change` tickets as before. (REPORT-INPUT)
- A report or review ticket runs as a job that publishes nothing: no push, no pull request, no verify, and a read-only token for its repository. (REPORT-JOB)
- A finished report or review makes its ticket `done` and keeps the answer; a review also records PASS or BLOCK, and BLOCK flags the ticket for attention. (REPORT-RESULT)
- A ticket's report and verdict can be read: `torca ticket show` prints them, `ticket list` and `tickets_list` carry `delivers` and `verdict`, and `ticket_show` takes `include: ["report"]`. (REPORT-SHOW)
- Tickets can record what they deliver (a change, a report or a review) and keep their reports and verdict. (REPORT-STORE)
- The cloud `ticket` record carries `delivers` and `verdict` (section `tickets`), and the GitHub issue comment of a finished review says "the review says PASS" or "BLOCK" (never the report text). (REPORT-SYNC)

## Changed

- A runner's `credentials` setting (an API-key secret reference) now reaches the worker, which resolves it with its own secrets and runs the agent with that key; a worker too old to know it is held by the Bridge and `torca doctor` says why, and a reference a worker cannot resolve fails the job at once, naming it. The worker's periodic health check and its sticky auth flag know the runner's reference too, so a host with the key and no login takes jobs, and a bad key does not block host-login jobs of that runner, nor the reverse. (RUNNER-KEY)


# torca 1.10.1 (2026-12-31)

## Added

- torca has a `NOTICE` file with its copyright line; the package carries it next to the licence. (NOTICE-FILE)

## Changed

- A new README and package description; its links and pictures also work on the PyPI page. (README-TOP)
- The security page says which release gets fixes, and the changelog no longer links to removed pages. (LINKS)


# torca 1.10.0 (2026-12-31)

## Before you upgrade

- The PyPI package is called `torca-cli` from this version; the command stays `torca`. Each machine moves once by hand, the Bridge first: [Moving to 1.10](docs/upgrade.md#moving-to-110). `torca worker upgrade` of an older version cannot do it.
- A script that sends tickets needs a look when it names queues: a name no queue has is refused now, so leave the queue out (or say `new`) and use the name in the answer for later tickets. A script that sends one ticket per call without a queue makes a queue per call.
- Tickets that wait stay in the queue they are in and start in the same order. Workers of 1.9.0 go on working with a Bridge of 1.10.0.

## Added

- A queue now says when blocked or cancelled tickets hold it up: `torca queue list` and `queue show` have `BLOCKED` and `STUCK` counts and the words `needs attention`, `queue show` names up to 10 tickets that hold the queue up with the command that helps, and `--json`, the cloud record `tqueue` and the MCP tool `queues_list` gain `in_review`, `blocked`, `stuck` and `needs_attention`. (QUEUE-ATTENTION) (QUEUE-ATTENTION)
- `queue: new` asks for one new queue with a generated name (for example `misty-otter`) on a story file, a ticket, a `ticket add --json -` line or `ticket add --queue new`; all tickets of one call that say it share one. Adding a file again puts new tickets in the queue a hand-over made for it. `--dry-run` and `tickets_validate` say that a queue would be made; `tickets_add` now also answers `queues` and `ticket_queues`. See `docs/writing-tickets.md`. (QUEUE-NAME) (QUEUE-NAME)
- A queue has tags that say what it is about: `torca queue tag add|rm`, `queue add --tag`, `queue list --tag`, `ticket add --tag`, and `tags` in `queue: {tags: [...]}` of a hand-over, in `queue show`, `--json`, the MCP tool `queues_list` and the cloud record `tqueue`. Tags never decide anything. (QUEUE-TAGS)

## Changed

- `torca ticket cancel` now also cancels a `blocked` ticket, so a queue with a blocked ticket that nobody wants to finish can close. It changes the ticket only; a pull request and its branch stay as they are, and the command says so. A ticket cancelled this way can be requeued as any cancelled ticket. (CANCEL-BLOCKED) (CANCEL-BLOCKED)
- The PyPI package is now called `torca-cli`; the command, the import package and the plug-in packages keep their names. An installation of the old package `torca` moves once by hand ([Moving to 1.10](docs/upgrade.md#moving-to-110)), and `torca worker upgrade` refuses versions before 1.10 with the commands to do that. (PACKAGE-NAME)
- **Change of behaviour:** a queue that a hand-over made now closes by itself only when every ticket in it is `done` or `cancelled`, the same rule as `torca queue close`; a `blocked` ticket or a ticket waiting for `retry` keeps it open (finish, cancel or requeue the ticket). The same rule opens a closed queue again, so a queue that an older torca closed with blocked tickets in it opens at the first reconcile pass after the upgrade. A queue without any ticket behaves as before. (QUEUE-CLOSE) (QUEUE-CLOSE)
- There is no default queue to see or choose. Every call that adds tickets without a queue makes one new queue with a drawn name for all of them: a `ticket add`, a story file (also with one ticket), the lines of one `ticket add --json -` call and the MCP tool `tickets_add`; it closes by itself like any hand-over queue. A repository that a person gave a queue (`queue assign <q> --project <p>`) keeps its tickets there, and the queue made from a route is no longer chosen for a new ticket. The answer always names the queue, and the text form says how to add more tickets to it (`torca ticket add ... --queue white-snow`); a program that sends tickets in many calls must name the queue from its second call on, else it makes a queue per call. A story file that says `queue: new` and is added again with one more ticket joins the hand-over queue its tickets are in. The catch-all queue stays inside the store for tickets without a queue of their own: `queue list` and the cloud record leave it out while it has no unfinished ticket (a route's queue too in `queue list`, without `--all`), and `queue add --default` and `queue set --default` are refused, and so is naming it for a ticket or a repository. `ticket add --json -` always ends with the line that names the queues of the call. `queue rm` is refused while the queue has a ticket that is not done or cancelled (finished tickets keep naming the deleted queue). After an upgrade the waiting tickets stay in the queue they are in, so the same tickets start in the same order; only new tickets follow the new rule. The words `ginger`, `bobcat` and `jasmine` are no longer drawn for queue names. (QUEUE-NO-DEFAULT)
- torca names the queue of a piece of work, always with two random words (for example `white-snow`). **This changes behaviour for callers that named a new queue:** `queue` of a story file, of a ticket, of a `ticket add --json -` line and `ticket add --queue` is now `new`, or the name (an old name in its 30 days, or the id) of a queue that exists, open or closed. A name no queue has is refused and nothing is made; the error names the closest queue. Write `queue: new` (or `{priority: high, max_running: 4}`, which is the same as `{name: new, ...}`), or leave the queue out of a story file for a new one, and use the name the answer gave to add tickets later. `torca queue rename` is refused for every queue (old names keep working for their 30 days). `torca queue add` takes no name and makes a standing queue that never closes by itself; the web request `queue.add` accepts a `name` and does not use it, and the answer gives the drawn name. Both word lists have 200 words or more, and a drawn name that is taken gets a number (`misty-otter-2`) in place of `queue-<n>`. (QUEUE-WORDS)
- Three tickets of one repository that fail verify with the same command and status on the same base commit no longer pause the repository: torca sends one `verify_pause` notice (now severity `warning`) that names the tickets, the command and the base commit, says that either the base is broken or each ticket has errors of its own, and tells what to check. A `repo:<name>` pause that an earlier version made stays until a person runs `torca resume repo:<name>`, like any manual pause. (VERIFY-NOTICE) (VERIFY-NOTICE)


# torca 1.9.0 (2026-12-30)

## Added

- The MCP server has a new read-only tool, `changes_since`: what changed on tickets since a cursor (added, approved, held, started, in review, done, blocked, cancelled, requeued, retry, new pull request), oldest first, with one filter (`tickets`, `group`, `queue`, `repo` or `batch`), a `limit` and an optional `wait_s` (up to 50 seconds) that returns early on a change. A store migration (29) writes a `ticket.added` event for every new ready ticket, as held tickets already had a first row. (MCP-CHANGES)
- The gateway serves the MCP tools at `/mcp` over streamable HTTP (stateless) when `[gateway] mcp = true` (off by default; needs the `mcp` extra, else the gateway says so at start and does not serve the path). Every request needs an agent token (`401` without a body otherwise), a request from a browser page of another origin is refused (`[gateway] mcp_origins` lists origins to allow), the body is limited to 1 MB, one token may hold at most 5 `changes_since` waits, and tickets are added with `created_by` `mcp:<token name>`; a token limited to repositories makes `tickets_validate` and `tickets_add` refuse a file that names another repository, and adds nothing from it. `torca mcp setup-line --url URL` prints the `claude mcp add` line for HTTP, with the token read from an environment variable. (MCP-HTTP)
- The MCP server has three new read-only tools: `repos_list` (repositories with base branch, queue, the defaults a ticket gets and whether paused), `queues_list` (priority, weight, limit, counts, paused, closed) and `plan_show` (what the last pass starts next and what it holds back and why, with `repo`, `queue` and `limit`); `torca_guide` ends with a line that names them. `torca plan --json` also gives the ticket and file a wait reason names. (MCP-LOOK)
- New `torca mcp token add NAME [--repo NAME]`, `list` and `revoke NAME-OR-PREFIX` (each with `--json`) make agent tokens: `torca_a_` and 43 characters that can only be used for MCP, limited to the repositories named when they were made, in a new table (store migration 30). A host token and an agent token never replace each other, and redaction knows the `torca_a_` prefix. (MCP-TOKENS)

## Changed

- **Change of behaviour:** the MCP tool `tickets_list` now returns short rows (`id`, `title`, `state`, `repo`, `queue`, `group`, `external_ref`, `priority`, `pr_url`, `updated_at`) with a `total`, and at most `limit` of them (default 20, at most 100) instead of every ticket with all its fields; the new `tickets_find` filters by repository, queue, state, group, your own id, branch, pull request and batch, counts per state and pages with `limit` and `offset`, newest change first; the MCP server now reports torca's version, and its tools are one module each in `torca/mcp/tools/`. (MCP-LISTS)
- **Change of behaviour:** the MCP tool `ticket_show` now answers with one short summary (under 4 KB): why the ticket waits (`reason`), its `run`, what torca pushed (`result`: commit, branch, pull request, checks, from the run's own report and never from the agent's text), what failed (`failure`: `agent`, `checks`, `conflict`, `budget`, `timeout`, `quota`, `infrastructure` or `other`) and what can be done now (`next`). The body, the result summary, the log (last 40 lines), every run and the history are added with `include`; the old `include_summary` still works; the long answer with all its other fields is gone. `torca ticket show --short` (and `--short --json`) prints the same facts; without it the output does not change. `run.attempt` is `null` when it cannot be told (a requeued ticket, or a run that did not count). (MCP-TICKET-SUMMARY)
- A story file can be added twice safely and can hold a fix ticket: a ticket may now give `external_ref` (a ticket whose `external_ref` exists is not added and not changed; the answer says per ref `id`, `created` and `state`, and a file whose tickets all exist adds nothing), `push_to`, `start_ref`, `timeout_s`, `max_turns` and `publisher`; `after` takes `ref:<external_ref>`; `push_to` with `touches` gives a warning. `ticket add --from`, `tickets_validate` and `tickets_add` carry the new facts beside the old keys. The `publisher` of a ticket picks the publisher of a new repository named by address (tickets of one new repository must agree; it is ignored for a known repository). A file `ref` that starts with `ref:` is now refused. (STORY-FIELDS)
- The check before adding says what each ticket would wait for and because of which file: `would_wait_for` (`after`, `overlap`, `ready_overlap` as a hint, `paused`) and `wait_notes` in `ticket add --from --dry-run`, `tickets_validate` and `tickets_add`, by the same rule as the intake pass (`landing.first_overlap`); a ticket without `touches` gets a note, and `touches` that name a whole top folder get a warning. The check reads only. (STORY-WAITS)

## Fixed

- A ticket that stayed `in_review` after its pull request was closed, because a rebuild had replaced that pull request, now goes to `blocked` on the next reconcile pass, also when the pull request was already settled; no manual step is needed. `torca ticket cancel` now also cancels an `in_review` ticket; the pull request and its branch stay as they are. (REVIEW-STUCK)


# torca 1.8.0 (2026-12-30)

## Added

- `-h` is `--help` on `torca` and on every command and group.

## Changed

- **Change of behaviour:** `torca -v` now prints the version (as do `-V`, `--version` and the new `torca version`) and no longer means "log more". Use `--verbose`, twice for debugging output, in scripts and unit files that call `torca -v …` or `torca -vv …`: left as it is, such a line ends with an error (exit code 2) that names `--verbose`. Commands no longer print notices about old names and removed parts of the settings files; `torca config validate`, `torca config migrate` and `torca doctor` show them, and the Bridge, the web connector, a worker and the gateway log them once when they start.

## Fixed

- Help texts no longer lose their square brackets, such as `[projects.<name>]` in the help of `torca config migrate`.


# torca 1.7.0 (2026-12-30)

## Before you upgrade

- Install the packages you use beside torca first, on the Bridge and on every worker: `torca-forge-gitea`, `torca-forge-gitlab`, `torca-tracker-github-issues`, and the runner packages `torca-runner-codex`, `torca-runner-gemini`, `torca-runner-shell`. A plug-in author who used `torca.testing` needs `torca-testing`.
- Upgrade the Bridge first, then the workers one at a time. Workers of 1.6.0 go on working with it.
- At its first start the Bridge copies the repositories of the configuration file to its store and gives every project's tickets a queue. After that the entries in the file are not read any more; change a repository with `torca repo set`.
- Some defaults are neutral now: no pull request label, no required ticket sections, and no fixed protected branches. The notes below name the line that brings each one back.

## Added

- The web connector sends why a run ended (`cause` of `job.finished`, such as `merge_conflict` or `host_lost`) with the section `state`; never the file paths it names.

## Changed

- The web contract speaks of repositories and queues. New record kind **`repo`** (name, address without credentials, route, base branch, publisher name and type, and the tickets running, ready and held), sent beside `project` for this release; `project` keeps its fields, but its `weight`, `max_running`, `set_by`, `set_at` and `digest` are now always `null` ("not set"). The `ticket` record gains `repo` (the same value as `project`) and `base_source` (`ticket`, `queue:<name>` or `project`), and the `run` record gains `repo`; all are optional. The web request `project.set` is refused with a result that says the setting moved to the queue (`queue.set`, `queue.assign`); nothing is written. `queue.set` already takes the four budget windows and `base`; the dollar windows must be whole numbers in a signed request. Older web apps keep working on the new records, and the new Bridge on an older web app refuses its `project.set`. The published schema `docs/schemas/cloud-1.json`, `docs/cloud-protocol.md` and the contract examples follow. A repository address that is a local path is no longer sent to the service (the `project` record sent it before).
- The `gitea` and `gitlab` publishers and the `github_issues` tracker (with its flow) are now the packages `torca-forge-gitea`, `torca-forge-gitlab` and `torca-tracker-github-issues` (in `plugins/` of the repository), found by the entry-point groups `torca.publishers`, `torca.trackers` and `torca.tracker_flows`; the last lets a tracker plug-in name the flow the Bridge serves for it, so the core keeps no list of them. Install the package where you use the type; a `[publishers.<name>]` or `[trackers.<name>]` of a type whose package is missing is a config error that names the package. The settings are unchanged, no store table changed or was dropped, and the GitHub publisher and the `tickets` tracker stay in the core. See `docs/forge-plugins.md`.
- The merge gate, the batch train, batch promote and `torca review` are removed: merging is not torca's job, so pull requests are merged by the forge or by a person and the landing watch closes the ticket. `core/gate.py`, `core/train.py`, `core/train_jobs.py`, `core/batch_promote.py`, the `gate` and `batch_done` reconcile steps, `torca review`, `torca.codestore_batch`, `[gate]` and `[projects.<p>.gate]` and `docs/gate.md` go with them; `docs/removed-gate.md` says where each went. `[gate]` and a project's `gate` table found in a file are a warning from `torca config validate` (also in `--json` as `warnings`) and in the log at start-up ("no longer part of torca, ignored"), not an error, so a Bridge and its workers can be upgraded one after the other; a gate without `promote_via` is no longer an error. No store migration; no table is dropped, `gate.*` events already in a store stay readable, and `torca backup` keeps them. `gate.*` event names, the `gate_state` of a web `result` record and the `gate_failed` notice kind stay in the contract as optional; the Bridge no longer sends new ones. Late test results of the batch train (job keys with the tracker `train`) are ignored. `promote_via`, the `merge` runner and the landing watch stay.
- Four values of one team's way of working are no longer fixed. The base branch of a repository profile with no `base_branch` is the repository's default branch, no longer `main`: the Bridge reads it once, with its own access to the forge, and keeps it. A Bridge that is upgraded keeps `main` for the repositories it had without a `base_branch`. `pr_labels` is empty, no longer `["agent"]` (`pr_labels = ["agent"]` brings it back; torca finds its pull requests by branch, never by label). `[tickets] required_sections` is empty, no longer `["Why", "What to build", "Tests"]` (`required_sections = ["Why", "What to build", "Tests"]` brings it back). The protected branches are no longer the fixed `main`, `stage` and `dev`: a job never pushes to the ticket's base or to the repository's default branch, and the new `protected_branches` (names and globs, default empty) of `[defaults]` and of a profile adds more (`protected_branches = ["main", "stage", "dev"]` in `[defaults]` brings the old list back). The job spec carries it as the optional `publish.protected_branches`; a spec without it, from an older Bridge, keeps the three old names. When the remote's default branch cannot be read, a `push_to` of `main` or `master` is refused. While the default branch of a repository is not known, its tickets wait and the reason names the command that sets it (`torca repo set <name> --base <branch>`).
- One rule chooses what starts: ticket queues, without a project level. Urgent tickets go first (by queue priority, then the line); then, for queue priority `high`, `normal`, `low`, the queue with the lowest running / weight starts the head of its line; a ticket that cannot start does not stop the ones behind it. The fair share over projects, `rule: projects` and the "queue shares in effect" switch are gone, and so is the level of projects inside a queue: **a queue that holds several projects is now one line**. The planner, the intake pass, the forecast and `torca intake --dry-run` use the same function; reasons that named a project's share or limit (`fair share: project … is behind`, `at max_running`, position `behind_project`, cap scope `project`) are gone, the other reasons keep their codes. **The upgrade changes no order.** Store migration 26 records whether the project rule was in use; the first intake pass after it (not `torca intake --dry-run` or `torca queue list`, which change nothing), once, makes one queue per project that has a ticket held, ready, claimed or running (named after the project, with its weight and max running in effect, priority normal, made by a person, with the machines and base of the queue its tickets were in, and a copy of every pause of that queue; a ticket a person had put in a queue with other machines, base or pauses keeps that queue), points the project at it and closes (never deletes) the queues that then hold no project and no ticket; when the queue rule was in use the queues stay as they are. A project's `weight` and `max_running` are no longer used: `torca project set --weight/--max-running` (and `--reset` of them, and the web request) is refused with a message that names `torca queue set`, stored values are kept unused, and `weight`/`max_running` in `[projects.<p>]` are a warning of `torca config validate` (a warning in the existing `warnings` of its `--json`). `torca queue list` no longer prints which rule is used (**breaking:** `rule` and `note` are gone from its `--json`, and `note` from `torca queue show --json`). `[intake] max_running_total`, a queue's max running and a runner's `max_concurrent` stay. If the step fails or the pauses cannot be read, that pass starts no ticket and the next one tries again.
- The order of the line, the budget windows and the pause scopes belong to queues and repositories, not to projects. `torca ticket move <id> --top|--bottom|--before <id>` works inside the ticket's **queue** (a queue that holds several projects is one line); `--before` a ticket of another queue is refused with both queue names; `ticket list` and `ticket show` give the place in the queue's line (new optional `queue` and `queue_place` in their `--json`). Stored places already gave every queue the order the planner used, so no order changes. **Budget windows per queue:** `torca queue set <q> --budget-day-usd N|none --budget-day-jobs N|none` and the same for `month` (also `queue.set` of the web app; `queue list`/`show --json` and the `tqueue` record get the four caps, what each window used and `budget_resumes_at`, all optional); the arithmetic, the pause until the window ends and the early `resume` are those of `[budget]`, and a ticket waits with `queue <name> is over its day budget`. Store migration 27 adds the columns; the first intake pass after it copies a project's `[projects.<p>.budget]` windows, once, to the queue made for it when that queue holds only that project. **Breaking:** a project's `[projects.<p>.budget]` is ignored, with a warning of `torca config validate`, and `torca status --budgets` and the metric `torca_budget_used` name a queue's scope `queue:<name>` instead of `project:<name>`. **Pause scopes:** `repo:<name>` replaces `project:<name>` (`torca pause`, `resume`, `status`, the pause record, the automatic pause after a failed verify of the base, a publisher's rejected token); `project:<name>` is still accepted on input. The `torca_pauses` variable still writes `project:<name>` so that workers of the previous version keep seeing the pause.
- Repository profiles replace projects in the settings: **`[repos.<name>]`** in `torca.toml` (and in the files of `projects/`) holds how to build a repository; `[projects.<name>]` is still read as the same thing for this release, with one warning per file from `torca config validate` and at start-up, and the same name in both tables is an error. `torca config migrate --write` renames the tables in `torca.toml` and `projects/*.toml` and keeps comments. `weight`, `max_running` and the `budget` windows of a profile are a warning and are ignored. The stored key of tickets, tags and job keys does not change. New: `torca repo list`, `torca repo show <name>` (read-only, with tickets running, ready and held; `--json`), and `torca repo fold <old> --into <repo> --queue <q> [--base <branch>] [--dry-run]`, which moves the held and ready tickets of one profile of a repository into another (same address required), one event per ticket, and lists tickets that run. `torca project list|show` stay as aliases that print one line saying so; `torca ticket add --repo` is the documented option and `--project` an alias.
- Repositories live in the store, and a ticket is enough to use one: `torca ticket add --repo` takes a known name or an address (`https://example.org/owner/name`, an ssh address, `owner/name` when one publisher can serve it), and an unknown address on a host a configured publisher serves is registered with the ticket (route and publisher from `[defaults]` or the only one, base branch the remote's default). In a git checkout, `torca ticket add` without `--repo` uses the remote `origin` (credentials removed) and says so, also with `--on`; story files and `--json` lines may leave the repository out the same way. A repository the publisher cannot reach blocks its tickets once, with a message that names the step; `torca ticket requeue` runs them after access was given. Only "not found" and "not allowed" block: during an outage or a rate limit the tickets wait, and a Bridge without a read token lets them go on. The default branch is read with the Bridge's read access, so it works for a private repository too. One address is one record (scheme, `.git`, letter case and a trailing slash do not count); two repositories with the same short name get `owner-name`. The `[repos.*]` / `[projects.*]` entries of `torca.toml` are copied to the store once at the first Bridge start (store migration 28); after that the store is the truth, entries left in the file are named once in the log, and by `torca doctor` when a setting differs, and the file is never rewritten. New: `torca repo add | set | remove` (`--json`, `--on`); `torca repo list|show` read the store; `[defaults] publisher`; `ticket add --publisher`. The gateway lends access to a repository registered after it started, without a restart. `file:`, `ext::`, local paths, an address starting with `-` and an address with a user name or password are refused without repeating the credential, and `verify`, `after_job`, `mirror_path`, `cleanup` and `repo_settings` are set only by `torca repo set` or the import.
- torca repos (the code store on the Bridge), `torca promote` and the gateway's git route are removed: workers push to the forge themselves, and the supported set-up is the GitHub publisher with a token or a GitHub App. The commands `torca repos` and `torca promote`, `torca gateway`'s `/git/` route, `[repos]` in `torca.toml` and `host.toml`, `promote` of a project, the reconciler's promote-on-pass, the `code_store` host check and the `repos_publisher` minimum worker version go with them; `docs/removed-repos.md` says where each went. A project whose publisher has `type = "repos"` is now a configuration error that names the removal. `[repos]` and `promote` found in a file are a warning from `torca config validate` (also in `--json` as `warnings`) and in the log at start-up ("no longer part of torca, ignored"), not an error, so a Bridge and its workers can be upgraded one after the other. The GitHub App path for workers without a key still needs the gateway (`torca gateway run`, `[gateway]`, `promote_via` for the merge gate), so those stay. The job spec keeps `local_path` and `http_path` as optional fields that are no longer filled. No store migration; no table is dropped, and `torca backup` keeps the code store's bundles, also from the folder an old `[repos] path` named. `gate.mode = "batch"` still loads but lands nothing without the removed store, so it gets a warning too. Removed event names (`item.promoted`, `repos.prune`) stay in the web contract as optional. The Gitea and GitLab publishers could only be reached through torca repos, so they now work as merge-gate forges only.
- The test helpers leave the installed package: `torca.testing` (fakes, harnesses, conformance suites) is now the package `torca-testing` (import name `torca_testing`, `plugins/torca-testing/`), a development dependency of the core and of every plug-in package. The core wheel no longer contains it, apart from a thin `torca.testing` module kept for one release that imports from the new package when it is installed and otherwise raises an error naming it. The fault hooks the Bridge calls stay in the core as `torca.faults`. The `fake` runner, publisher and notifier types need `torca-testing` installed. No setting, table or contract name changed; `docs/removed-testing.md` says where it went.
- Tiers, sizes and kinds leave torca; a ticket names its `model` (and `timeout_s`, `max_turns`, `budget_usd`, `runner`, `route`), else its project's or `[defaults]`'s. `[defaults] budget_usd` is the default cost cap that `[defaults] size` could give. A story-file ticket can name a `model`. A `kind:<x>` label is now just a label. `[tiers]`, `[sizes]`, `[tickets] kinds` and `label_prefix`, and `tier` and `size` of defaults and projects are a warning ("no longer part of torca, ignored"), the fallback chain (`allow_downgrade`, `retry_on_next`, `budget_factor`) is gone, and `torca ticket add --tier/--size` too. A ticket already in the store keeps its `tier` or `size`, ignored (`ticket show` says so); a new ticket or story file that names one is refused, naming `model`. No table is dropped. See `docs/tiers-and-sizes.md`.


# torca 1.6.0 (2026-12-30)

## Added

- A queue made by a hand-over closes by itself when its work is done. A queue now remembers how it was made (`origin`: `handover` for a queue a new ticket named and made, `person` for `torca queue add`, the web request, a route, and every queue that exists at the upgrade). At a reconcile pass (the step `queue_close`) a hand-over's queue with no ticket held, ready, claimed, running or in review gets `closed_at` and one `close` event; nothing is deleted, a paused queue keeps its pause, and its name stays taken. A closed queue is left out of `torca queue list` and of the share arithmetic; `queue list --all` shows it, `queue show` works. It opens again (one `reopen` event) when a ticket is added or moved into it, or with the new `torca queue reopen <q>`. The new `torca queue close <q>` closes any queue but the default by hand, refused while it has a ticket that is not done or cancelled. The default queue and person-made queues never close by themselves. Store schema 25 adds `queues.origin` and `queues.closed_at`; the web record `tqueue` gets the optional `closed_at` and `origin`. (LEAN-QUEUE-CLOSE) (LEAN-QUEUE-CLOSE)
- A ticket and a queue can name the base branch, so a second line of work on one repository (a milestone or a release branch) needs no second project block. `torca ticket add --base B`, `base` on a `--json -` line and on a story-file ticket; `torca queue add|set <q> --base B` (`--base none` clears it) and `base` in the `queue` object of a hand-over. A job uses the ticket's base, else its queue's, else the project's `base_branch` (one function: the job spec, the pull request's target, `ticket show` with where the value came from, the forecast and the landing watch). A ticket keeps the base it resolved to when it was first claimed; a ready ticket follows a change of its queue (`ticket requeue --reset` takes it again). Nothing is pushed to the base. A base that is missing on the remote ends the job with the new cause `base_missing`: the ticket is blocked once with the branch in the text and not retried. The landing watch and the overlap check compare tickets of one repository and one base. A failed verify of a base other than the project's own no longer pauses the project; the pause note names the branch. Store migration 24 adds `tickets.base`, `tickets.base_pin`, `tickets.base_pin_from` and `queues.base`; the cloud records `ticket` and `tqueue` and the requests `queue.add` and `queue.set` get an optional `base`. A project that publishes to torca repos keeps its own base only: a different base is refused. (LEAN-TICKET-BASE) (LEAN-TICKET-BASE)
- A held or ready ticket can be changed instead of cancelled and added again: `torca ticket edit <id>` takes `--title`, `--body`/`--body-file`, `--touches` and `--after` (each replaces the list; `none` clears it), `--model`, `--queue` (an existing queue) and `--base` (`none` clears it), and `--json -` reads one `{"id": 12, ...}` object per line; it works through the remote CLI. The ticket keeps its number. The edit is refused, naming the state, once the ticket is claimed or later; the state check and the write are one transaction, so a ticket that intake claims at the same moment is either edited first or refused. It makes the same checks as `ticket add` (the required sections of the text, a known queue that is never made here, `after` without itself or a cycle). One ticket event records who, when and the old and new value of `title`, `touches`, `after`, `model`, `queue` and `base`, and of the text only that it changed with the old and new length; an edit that changes nothing writes nothing. A ticket that waited for a removed prerequisite starts at the next intake pass. No store migration and no contract change: the web record already carries these fields, and the text is sent again only when its digest changed. (LEAN-TICKET-EDIT) (LEAN-TICKET-EDIT)
- A new ticket can name its queue, so a planner hands tickets over in one step: `queue` on a line of `torca ticket add --json -`, on a ticket of a story file (and once at the top of the file), and `torca ticket add --queue NAME`. It is a name, or an object with `name`, `priority`, `weight` and `max_running` as in `torca queue add`. A queue that does not exist is made with those details (or the defaults) in the same transaction as the ticket, so a refused ticket leaves no queue; a name that a deleted queue still holds is refused; an existing queue is never changed (the answer says `settings_kept`). The ticket is put in the queue by the same function as `torca queue assign --ticket`. The answer gives each ticket's `queue` and, once per call, `queues` with `created`; nothing changes for a call that names no queue. A queue made this way is made by a person, so it starts the queue rule. The story-file JSON schema gets the optional `queue`; no store change, no new cloud field. (LEAN-TICKET-QUEUE) (LEAN-TICKET-QUEUE)
- A ticket queue can be bound to machines: `torca queue set <q> --machines host:worker-1,label:gpu` (also on `queue add`; `any` is the default), with host labels set by `torca hosts label add|rm|list`. The workers keep the binding: runs of a bound queue are marked at submission, the Bridge publishes the bindings in the Prefect variable `torca_machines`, and a worker never takes a run it does not match (not even an overdue one) and leaves marked runs alone when it cannot read the bindings, finds none, or they do not list the run's queue yet. Retries and repaired runs of a bound queue are marked too; a pass that cannot publish the bindings starts no ticket of a bound queue. Intake and the forecast count only the matching hosts' slots, with a look-ahead of its own per bound queue; tickets with no matching machine wait with the new reason code `machines`. Binding is refused while a worker of torca 1.5.11 or older reports. Cloud: `tqueue` gets `machines`, `machine_hosts`, `machines_ok`; `host` gets `labels`; `queue.add`/`queue.set` accept `machines`, and the new request `host.labels` sets a host's labels (under `queue_actions`). Store schema 22. (QUEUES-MACHINES) (QUEUES-MACHINES)
- When a ticket queue has had tickets that could start (ready, not waiting for another ticket) and has started none for `[reconcile] queue_idle_after_s` (default 6 hours; 0 switches it off), the Bridge sends one `queue_idle` notice per episode that names the queue, how many tickets wait, since when, and their most common wait reason (`limit reached`, `queue paused`, `no machine`, `machines full`, `behind queue <name>`, …). Not while a person paused torca or the queue, and never for the tickets the `work_stuck` notice speaks for; the time a queue was held, or the Bridge was off, does not count toward the wait. `torca plan --check` (also `--json`) counts how often the first three places of the forecasts of the last 7 days really started in that order, in another order, or dropped out (cancelled, held again); the Bridge keeps those places in a new, bounded table `forecast_tops`, and the time of the last pass in the one-row table `queue_idle_pass` (store schema 23). (QUEUES-NOTICE) (QUEUES-NOTICE)
- A ticket keeps its tracker's own priority word apart from torca's priority: `tracker_priority` (such as `P1`, at most 64 characters, kept as given) on `ticket add` (option, `--json -`, story files) and `torca ticket set <id> --tracker-priority`, and a per-project `tracker_priorities` map in `torca.toml` from word to 0-100 (an unknown word gives 50; a mapped value is cut below `[intake] urgent_priority`). A ticket added with a word and no `priority` follows the map until a person sets its priority or moves it (also to the priority or place it has already); `torca ticket set <id> --follow-tracker` gives it back. `ticket show`, `ticket list --json` and the cloud `ticket` record show both; `ticket.set_priority` takes `follow_tracker`. Tickets without a tracker word behave as before. (QUEUES-TRACKER-PRIORITY) (QUEUES-TRACKER-PRIORITY)

## Changed

- The merger left torca; it lives in the repository `torca-merger`. Removed: the `torca merger` commands, the merger's pass step, test runs, cause tracking and statistics, `[merger]` and `[projects.<p>.merger]` (a file that still has them loads: `torca config validate` exits 0 and names each as a warning, torca logs it at start-up, and the settings are ignored), the `torca_merger_*` metrics, the `merger:` rows of `torca doctor`, the merger lines of `torca status`, the merger's optional forge methods (`merge_at`, `contains`, `retarget`, `delete_branch`, `pull_files`, `pull_commits`; `open_pulls` and `merged_pull` stay for the landing watch), the merger's conformance suite, and the Bridge no longer sends the web records `merge_lane`, `merge_entry`, `merge_run` and `merge_cause` (the published contract keeps them as optional kinds). Kept: the landing watch (a pull request merged or closed by a person, the tickets that waited for it, the rebuild after a conflict), the merge gate and its batch train, and the `merge` runner they start jobs with. No migration drops a table: the merger's tables stay in the store and in `torca backup`, and `merger.*` events already stored stay readable in `torca events`. `docs/merger.md` says where it went; `docs/upgrade.md` says that the work queues `<route>@merge` an older merger made are deleted by hand only after every worker runs this version. (LEAN-MERGER-OUT) (LEAN-MERGER-OUT)
- The `codex_cli`, `gemini_cli` and `shell` runners are now the packages `torca-runner-codex`, `torca-runner-gemini` and `torca-runner-shell` (in `plugins/` of the repository), found by the entry-point group `torca.runners`. Install the package where you use the runner; a `[runners.<name>]` of a type whose package is missing is a config error that names the package. The settings are unchanged, no store table changed, and `torca.runners.stream` stays in the core because `claude_agent` uses it. See `docs/runner-plugins.md`. (LEAN-RUNNERS-OUT) (LEAN-RUNNERS-OUT)

## Fixed

- LANDED-REPAIR-ORDER: an old rebuild that cannot be repaired now (base unreadable, open pull requests not read) no longer uses up one of the pass's repair places, so the other repairs are not held up; it writes no event and is tried again later. (LANDED-REPAIR-ORDER)


# torca 1.5.11 (2026-12-23)

## Added

- A slow pass says so: `torca cloud run` logs a warning when collecting takes more than half of the push interval, and the reconcile pass when it takes more than 20 s, each with the pass's time and its three slowest collectors or steps. After a warning the next one comes after an hour, or when the time has doubled; at debug level every pass logs its time. See "When a pass is slow" in `docs/operations.md`. (PERF-PASS-TIME) (PERF-PASS-TIME)
- When no job runs, a host is free and every ready ticket has waited longer than `[reconcile] work_stuck_after_s` (default 30 minutes), directly or through a chain, for a `blocked`, `cancelled` or `held` ticket or one `in_review`, the Bridge sends one `work_stuck` notice per episode that names the tickets that hold up the most and how many wait behind each. `torca status` shows the blocked, cancelled and held ones under "Held up by" (also in `--json`), and `torca ticket show` adds the root to the waiting line: `waits for ticket 3805 (held up by 3800, blocked)`. (WORK-STUCK) (WORK-STUCK)

## Fixed

- `torca cloud run` redacts a ticket's text only when it changed, not every ticket at every pass: with thousands of tickets a pass took about 20 seconds, so the web app got its copy late. (CONNECTOR-TEXT-CACHE) (CONNECTOR-TEXT-CACHE)
- `torca cloud run` no longer reads every event of the store at each pass to find ticket summaries and finished runs: the `ticket_text` and `run` collectors keep what they need and read only the events after the last one they saw, starting again from zero when the epoch changes or the store was restored from a backup. The `run` collector keeps the newest 1000 finished runs and the flow run ids of at most 10000 jobs submitted and not yet finished. (PERF-CONNECTOR-EVENTS) (PERF-CONNECTOR-EVENTS)
- Redaction stays fast on long runs such as `a.a.a…` or `a-a-a…`: 80 kB took 2.5 seconds and now takes about 0.02, so one odd line of agent output no longer holds up a worker's stream, nor one odd ticket text the Bridge. This also holds when the text has a password in a URL (`scheme://user:password@`) as well: that password is found in a separate linear scan and still redacted. (PERF-REDACT-URL) (PERF-REDACT-URL)
- Reading the lifecycle events of one ticket uses a new index on `events (ticket_id, id)` instead of reading the whole table, and `torca ticket list` reads the flags of all listed tickets in one query instead of one per ticket (and filters by `--state` in the store). The output does not change. The store's schema goes to version 20: a read-only `torca` opening an older store still refuses it until the Bridge upgrades it. (PERF-TICKET-EVENTS) (PERF-TICKET-EVENTS)


# torca 1.5.10 (2026-12-23)

## Added

- The merger's identity guard (`allowed_emails`) works for a project that publishes straight to GitHub: without a torca repos entry, the author and committer e-mails of a pull request's commits are read from GitHub with one GraphQL query of 1 point, only for a merger project with `allowed_emails`, only for a pull request that passes every earlier requirement, and once per head commit. The snapshot query does not change. A pull request still waits with `commit authors not known` when the token may not read the commits, there are more than 100 of them, or an e-mail is empty. The e-mails are never written to an event, a log line, a reason or a cloud record. With a torca repos entry nothing changes. (MERGER-AUTHORS) (MERGER-AUTHORS)
- See, retry and close what broke the base branch: `torca merger causes [PROJECT] [--all]`, `torca merger cause ID`, `torca merger retry ID` (one more fix attempt; refused while the merger is off, in a dry run or paused) and `torca merger close ID [--reason TEXT]`, each with `--json` and through `torca --on`. The notice `merger_needs_you` and `torca merger status` name the command to run next; `list` and `show` mark fix pull requests; every stored reason has words; text from outside is shown without control characters, also U+0080 to U+009F ([merger](docs/merger.md#a-red-head)). (MERGER-CAUSES-CLI) (MERGER-CAUSES-CLI)

## Changed

- The lifecycle events the report, the verify-failure pause and the landing step write and read have typed kinds and payloads (`torca.events`); rows already stored load as before. A stored row that does not fit is logged once with its id, kind and fields and no decision is made from it: a `job.finished` whose stored decision does not fit (a value a newer version wrote) ends that ticket's report with an error and a `GAP:` flag on the ticket instead of being replayed unchecked or retried, and a landing event without its branch or base stops that ticket's landing step with an error that names the event and the field (it used to act on the branch `None`). A verify result now carries the failed command and its status (`failed_command`, `failed_status`, added within contract major 1); the broken-base pause reads them, and the log tail only for results of older workers. (EVENT-TYPES) (EVENT-TYPES)
- A job's `meta.json` is now read through one typed model by the Watchkeeper, the slot count, the job flow and the merge runner. A field that does not fit is ignored on its own, so a job with a phase or a field that this version does not know still counts as running. `torca worker upgrade` now says to upgrade by hand when it cannot read the uv receipt, instead of failing with a `KeyError`, and names the folder of an editable install. Bad `TORCA_SLOTS` or `TORCA_LOAD_GATE` settings are reported by field name, without the value. Files written by older versions still load. (JOB-META) (JOB-META)
- A job result now says why it ended in a typed field, `cause` (`publisher_auth`, `workflow_push_refused`, `merge_conflict`, `budget_stop`, `host_lost` or `paused`), with the files of a merge conflict or a refused workflow push in `cause_paths`. The outcome policy, the report and the landing step decide on it, no longer on how `detail` begins; `detail` is for people, and a runner plug-in can set `cause` on its `RunnerResult`. Nothing changes in what happens to a ticket. The fields are added within contract major 1: a result of an older worker without them is read from its old `detail` prefixes as before, an unknown cause reads as none, and an older Bridge ignores the fields (the sentences keep their prefixes). (RESULT-CAUSE) (RESULT-CAUSE)

## Fixed

- A worker that restarts its Prefect worker for a runner that was installed or removed, or that stops it because it is too old for the Bridge, no longer does so while that Prefect worker may be starting a run: it takes no new run, and stops once nothing it took is still Pending, so such a run no longer waits for `pending_timeout_s` with its ticket `claimed`. A too-old worker reports it at once and lets its running jobs end first. A busy host restarts for new runner queues once it is idle, or after at most 15 minutes by taking no new work until its jobs end ([queues](docs/queues.md)). (CHILD-STOP-GUARD) (CHILD-STOP-GUARD)
- `torca merger pass --dry-run` reads the changed files for `hold_paths`: it said `changed files not known` for every pull request ([merger](docs/merger.md)). (MERGER-PREVIEW-FILES)


# torca 1.5.9 (2026-12-22)

## Added

- `hold_paths` in `[merger]` and `[projects.<p>.merger]`: a pull request that changes such a file (globs, `!` takes files out) waits with `changes held paths` until a person releases its head with `torca merger release --head`; a file list that cannot be read or is cut waits too ([merger](docs/merger.md#paths-that-wait-for-a-person)). (MERGER-HOLD-PATHS) (MERGER-HOLD-PATHS)
- A merger that stands still says so: `torca merger status` and `torca status` start with `no pass since 11:00 (66 passes failed): <reason>` (JSON: `last_good_pass_at`, `failing_since`, `failed_passes`, `failure_reason`), one notice `merger_stuck` is sent 10 minutes into a failure period (not before a rate limit's known end) and one when it goes on again; one pull request that cannot be read no longer stops the others; `torca doctor` checks the reads of a dry run and, without `dry_run`, a credential to merge. New store table `merger_passes` (migration 19) ([merger](docs/merger.md#a-merger-that-stands-still)). (MERGER-STUCK) (MERGER-STUCK)
- A pause now carries a mark, `changed_at`, that moves on with every pause of the same scope merged into it, so a later pause that ends sooner no longer leaves no trace. The cloud record `pause` and the results of `pause_host` and `queue.pause` send it; `resume_host` and `queue.resume` take it as `expect.pause_changed_at` and are refused as `changed`, lifting nothing, when the pause changed since. That lets the web app offer an Undo of a pause. Without it they work as before, and `torca resume` is unchanged. A pauses store written by an older torca stays readable, and older workers ignore the new field. (PAUSE-TRACE) (PAUSE-TRACE)

## Fixed

- A dry run of the merger no longer stops at `max_untested`: it starts no test runs, so what people merged meanwhile could never clear it ([merger](docs/merger.md#dry-run)). (MERGER-DRY-UNTESTED) (MERGER-DRY-UNTESTED)


# torca 1.5.8 (2026-12-22)

## Added

- `publisher` in `[projects.<p>.merger]` lets a project's merger work through its own publisher, such as a GitHub App made for merging, before `promote_via` and the project's publisher; its test runs keep reading with the project's ([merger](docs/merger.md#settings)). (MERGER-PUBLISHER) (MERGER-PUBLISHER)
- A red base branch gets a fix ticket per failure and attempt; its pull request merges first, a passed run closes the failure and merging goes on; after `max_fix_attempts` a person is told once. The third flaky result of a test in a week opens one ticket ([merger](docs/merger.md#a-red-head)). (MERGER-RED) (MERGER-RED)

## Fixed

- A paused host (`torca pause host:<name>`, the web app's `pause_host`) that still runs jobs no longer takes new runs only to decline them: within one host check its worker takes no new run, so a waiting run starts on another host of the route, or waits until the resume. A run taken in the seconds before is declined as paused, counts nowhere and is submitted again after `decline_delay_s`, so a host pause never turns a ticket into an `infra_failure`. The same holds while any other hard host check fails with jobs running, and a `hold` file left behind is cleared when the Watchkeeper starts on a healthy host ([operations](docs/operations.md)). (HOST-PAUSE-SAFE) (HOST-PAUSE-SAFE)
- A ticket whose earlier pull request a person merged while torca rebuilt it is done instead of being rebuilt once more: before a conflict of the newest result leads to a `merge` run or a rebuild, and while the rebuild waits `ready`, the pull requests of the ticket's earlier runs are asked about, and one merged into the base branch is the proof ([landing](docs/landing.md)). (LANDED-OLDER-PR) (LANDED-OLDER-PR)
- A merger fix whose pull request has failed checks or a conflict for two hours counts as a failed attempt, so the next attempt starts instead of the base staying red. (MERGER-FIX-BLOCKED)
- With `slots = "auto"`, a project with fewer than three usage records no longer counts every new job with the 4 GB default: it takes the history of all projects of its repository (light or heavy), and only falls back to the default when the repository has too little history too. Usage records now keep the repository of their job; `usage.json` stays readable by older torca and the other way round. (SLOTS-REPO-HISTORY) (SLOTS-REPO-HISTORY)


# torca 1.5.7 (2026-12-22)

## Added

- `torca merger status`, `list`, `show`, `runs`, `run`, `pause`, `resume`, `hold`, `release`, `test` and `pass [--dry-run]` show what the merger does and why a pull request waits, and stop it at once; `torca status`, `torca doctor` and `torca metrics` show the merger's lanes ([merger](docs/merger.md)). (MERGER-CLI) (MERGER-CLI)

## Fixed

- A merger in a dry run no longer stops when a person merges a pull request and the publisher has only a `read_token`: how it was merged is read with that token. (MERGER-READ-TOKEN) (MERGER-READ-TOKEN)


# torca 1.5.6 (2026-12-22)

## Added

- The Bridge sends the merger's lanes, pull requests, test runs and causes to torca Cloud (records `merge_lane`, `merge_entry`, `merge_run`, `merge_cause`) for projects that have the merger on; titles and branch names only with `tickets`, test output only with `logs`. (MERGER-CLOUD) (MERGER-CLOUD)
- The merger tests the head of its base branch once per burst of merges, without pushing anything (a job with `publish.type = "none"`): passed lands the merged pull requests, a failure is tested again, then holds merges with one notice ([merger](docs/merger.md)). (MERGER-HEAD) (MERGER-HEAD)

## Fixed

- A publisher that logs in as a GitHub App uses the app for every read; the checks for merge conflicts and landed work asked for a separate read token before. (APP-READS)
- A Claude job with `permission_mode = "bypassPermissions"` (the default) no longer fails because a deny rule or a hook of the repository refused one of the agent's commands. The agent went on and finished, so its work is verified and published like any other; the result names the refused tools. In the other modes a refused call still fails the job. (DENIED-CALLS) (DENIED-CALLS)


# torca 1.5.5 (2026-12-22)

## Added

- The merger merges the ready pull requests of a project that turns it on, oldest first, with the test proof in the merge message; `dry_run = true` only records what it would merge ([merger](docs/merger.md)). (MERGER-CORE)
- Forges gain optional merger methods: a merge guarded by the checked head commit, with a commit title and message; retargeting a pull request; deleting a branch. Also `[projects.<p>.merger] enabled` (refused on `main`, `master`, `production` and `release/*`) and a `torca doctor` check that the credential may merge. (MERGER-FORGE)
- The merger records a pull request that a person merged by hand on the forge as `merged`, so it is tested like the others ([merger](docs/merger.md)). (MERGER-STORE)
- The merger keeps its state in the store (pull requests, test runs, what broke the base branch) and reads `[merger]` and `[projects.<name>.merger]`; it does nothing until a project turns it on ([merger](docs/merger.md)). (MERGER-STORE)
- The web app shows ticket queues (record `tqueue`, and each ticket's and project's queue and band) and, with `[cloud] queue_actions = true`, may add, set, rename, delete, restore, assign, pause and resume them as signed `queue.*` requests; a queue's share now counts only the queues of its own priority, as the planner does ([cloud](docs/cloud.md#queue-actions)). (QUEUES-CLOUD)
- Set a project's queue, share (`weight`) and limit (`max_running`) without editing `torca.toml`: `torca project list | show | set`, and from the web app with the signed `project.set` request (`[cloud] queue_actions`); a value set so wins over the file from the next intake pass until it is reset, and the `project` record sends the values in effect ([ticket queues](docs/ticket-queues.md#a-projects-queue-share-and-limit)). (QUEUES-PROJECT-SET)

## Changed

- The GitHub publisher reads GitHub's answers (pull requests, check runs, commit statuses, merge answers, installation tokens) through small Pydantic models. An answer that does not fit now raises a `PublisherError` that names the request and the field, never the body. Requests and messages are unchanged. (GITHUB-MODELS)

## Fixed

- The Bridge reads the open pull requests of a GitHub repository once per reconcile pass instead of asking about every ticket in review (about 2,600 calls an hour for 22 tickets before), slows down below 500 calls left, and no longer asks about closed, superseded pull requests in every pass. (BRIDGE-GITHUB-READS)
- Two integration tests no longer fail at random: `test_apply_keeps_bare_queue_with_runs` sets up its Release 1 queue and run again safely when a busy test server answers 503, and the light-burst test waits until a host has had all its slots going at once instead of counting on runs starting within 20 s, and creates its runs again safely after a 503. (CI-FLAKY-APPLY)
- A pinned signing key whose expiry cannot be read, such as a number in `not_after`, no longer verifies requests without its expiry being checked; it verifies nothing, and the log names the file and the field. An `expect.state` torca does not know is refused as `bad_request` for that request only, and one entry of `cloud-state.json` that does not load is reported `unknown` instead of starting a new epoch. A signed request can no longer run a second time because its entry was forgotten too early: an entry with no usable expiry is kept as long as any request can be valid, and only the Bridge's own clock lets one go. (CLOUD-INPUTS)
- A blocked ticket whose work was merged no longer stays blocked when its rebuild was retried by torca (the last run of the retry counts), when the old pull request was merged after the check (it is checked again once the pull request leaves the open list; closed without a merge settles it), or when the work landed through an older run's branch (all earlier branches are checked, newest first). Tickets an older version settled this way are checked again once after the upgrade, a few per pass. (LANDED-RECHECK)
- A ticket waiting `ready` for its rebuild after a conflict is now done, without the run, when a person merges its old pull request first; tickets that wait for it may start. No GitHub call is made while the pull request is open, a pull request closed without a merge lets the rebuild go on, and a ticket that intake claimed or a person requeued meanwhile is left alone. (LANDED-WHILE-READY)
- A GitHub token (`ghp_`, `gho_`, `ghu_`, `ghs_`, `ghr_`, `github_pat_`) glued to the text before it, such as `count=42ghp_…`, is now redacted in the live and the final log when it has the real token length; shorter or longer runs, identifiers, commit ids and base64 stay readable. (REDACT-GLUED-TOKEN)
- The integration test of two workers sharing a batch no longer fails when the busy test server answers 503 to a new run: it asks again with an idempotency key. (CI-SPREAD-503)


# torca 1.5.4 (2026-12-21)

## Added

- The web app may approve, hold, reprioritise and move tickets as signed requests (`ticket.approve`, `ticket.hold`, `ticket.set_priority`, `ticket.move`) when the owner sets `[cloud] ticket_actions = true`; an approval names the digest of the text the person saw and is never applied to changed text, and `torca ticket move --bottom` is new ([cloud](docs/cloud.md#ticket-actions)). (QUEUES-CONTROL-REQUESTS)
- After every intake pass the Bridge forecasts what starts next and on which host by running the planner forward on a copy of its state; `torca plan` shows the line with positions, likely hosts and times, and the cloud gets one `plan` record when the picture changes ([work queues](docs/queues.md#what-starts-next-and-where)). (QUEUES-FORECAST)
- After every intake pass torca keeps why each ready ticket waits, as a code with arguments, the text and since when; `torca ticket show` prints it as `waiting: <text> (since ...)` and the cloud ticket record sends it in `waiting_reason` ([work queues](docs/queues.md#why-a-ready-ticket-waits)). (QUEUES-PLAN-REASONS)
- Ticket queues decide which ticket starts: urgent tickets first, then by queue priority, queue share and project share inside the queue, with a limit per queue and a new pause scope `queue:<name>`; runs get the tag `torca-queue:<id>`, and `intake --dry-run`, `ticket show` and `queue list` show the queue. After an upgrade the order is unchanged until a person makes a queue or changes its priority, weight or limit ([ticket queues](docs/ticket-queues.md)). (QUEUES-PLANNER)
- Ticket queues: `torca queue list | show | add | set | rename | rm | restore | assign` make, name and change named lines of ready tickets, kept in the Bridge store; each configured route gets its queue on upgrade ([ticket queues](docs/ticket-queues.md)). (QUEUES-STORE)
- `torca ticket hold`, `torca ticket set --priority urgent|high|normal|low|N` and `torca ticket move --top|--before` change a held or ready ticket's place in its project's line without cancelling it; each change is recorded with who made it, and `ticket show` prints the priority band and who set it. (QUEUES-TICKET-CONTROL)
- A Bridge works with workers of the previous minor release and every patch release since, upgraded first while jobs run; docs/upgrade.md says what can be rolled back without a backup, and a CI test runs the newest release's worker against each change. A worker below the Bridge's minimum version now says so in `torca worker check` (row `version`) and in `torca status` (``too old: 1.5.1 < 1.6.0; run `torca worker upgrade` ``). (VERSION-COMPAT)

## Changed

- For authors of stream runner plug-ins: a `StreamRunner` now names its `evidence_model` (a `StreamEvidence` model), and `map_events` gets that model instead of a dict. See `docs/runners-stream.md`. (RUNNER-EVIDENCE)
- torca's own tests use at most 4 processes with `-n auto` inside a torca job, so that one job no longer takes a whole worker's CPU. (TEST-WORKERS-CAP)
- For contributors: new code may not use an explicit `Any` or `typing.cast`; `mypy` and `ruff` fail on them. The modules that still do are listed in `pyproject.toml`, and that list may only shrink. (TYPING-GATE)

## Fixed

- When the agent's `console.log` shrank while console lines were still held back for the second redaction pass, those lines reached the run log after `[console forwarding stopped] console file shrank`, so the reason was no longer the last line. The held-back lines now go out first and the reason always comes last. (CONSOLE-SHRINK-RACE)
- An outage of a Gitea or GitLab forge (no connection, 5xx, 429) is now noticed like one of GitHub, and its `forge_down` and `resumed` notices name Gitea or GitLab instead of GitHub ([GitHub outages](docs/outages.md)). A deleted GitHub issue is recognised by the client's error type rather than by its wording. An answer from GitHub Issues, Gitea or GitLab that lacks a field torca reads now fails only that ticket (the error names the request and the field) instead of ending the whole pass, and a merge the forge reports without a commit id is an error rather than a merge with no commit. A busy ticket store is recognised by SQLite's error code. (FORGE-ERRORS)
- A blocked ticket whose rebuild found nothing to change now becomes `done` when its work is proven in the base branch, instead of staying blocked and failing the `landing_detect` step on every pass; tickets already stuck repair themselves on the first pass. (LANDED-BLOCKED-DONE)
- A finished agent no longer keeps its slot while a background command it started still hangs: 3 minutes of silence after a successful result, torca stops the leftover commands and the Claude process, ends the run with that result and names the stopped command in `console.log`. A command that wakes the agent within those 3 minutes lets it go on working as before. (LEFTOVER-BACKGROUND)
- A used-up GitHub rate limit, a secondary limit, a server error or no connection while a job publishes no longer fails the job with `infra_failure`: the job waits until GitHub's reset time (or a growing pause) and publishes again, with no new agent run and no new verify, for at most 65 minutes in all. The phase stays `publishing`, the job's log says why and when the next try is, a cancel ends the wait, and the fencing check runs before each try. A used-up limit no longer reads as a missing right in a merge or in `torca worker check` ([GitHub outages](docs/outages.md#jobs-that-publish)). (PUBLISH-RATE-LIMIT)
- Fair share: when two projects are equally far behind, the one with the larger `weight` goes first. Before, the project with the older tickets won every tie, so on few slots a 2:1 weight could come out as 1:1. (QUEUES-TICKET-CONTROL)
- A streamed log is now redacted exactly like the same text redacted at once, also where tokens touch without a space: the stream no longer takes a word glued to the text before it (such as `Bearer` right after a secret value) for the start of a token, which made it redact a long run from there while the part already sent stayed readable. (REDACT-STREAM-ADJACENT)
- A stream runner's `result.json` is now read into a model its child also writes (`claude_agent`, `codex_cli`, `gemini_cli`). A result file whose `result` is not an object (a list, a string) is treated like a missing result, the runner's `no_result` row, instead of crashing the job after the agent had finished. (RUNNER-EVIDENCE)
- A test run on a worker no longer marks that machine's Claude login as failed: tests never use the real state folder. (TEST-STATE-LEAK)
- A run that a worker had just taken when a hard host check failed (a full scratch disk, for example) no longer stays Pending for `pending_timeout_s` (10 minutes): the Watchkeeper now stops its worker child only once no run the child may be starting is left, as a drain does, and until then the child takes no new run. Before, the retry of a job that filled the disk could be killed while it started and the ticket stayed `claimed`. (C5-RETRY-STUCK)


# torca 1.5.3 (2026-12-21)

## Changed

- `slots = "auto"` counts each job at its typical memory (the 80th percentile of its project's average use, now recorded in `usage.json`) plus room for the two largest peaks at once, instead of every job at its peak, so workers no longer sit idle with far fewer jobs than they can run; projects without history still count with the whole 4 GB. (SLOTS-TYPICAL)

## Fixed

- The `claude_agent` console log no longer shows terminal colour codes or cursor moves as `?[32m`: escape sequences are removed whole before redaction, so a secret split by a colour code is still redacted. Cut text is now marked by its own line `[cut] <n> bytes of output <N> not kept` (was `[out N] [cut]`); the caps are unchanged. (CONSOLE-WRITER-FIXES)
- A draining worker takes no queued job any more, so `torca worker drain --wait` and `torca worker upgrade` finish on a busy pool too. (DRAIN-TAKES-NOTHING)
- Routes served by the same machines no longer count those machines' free slots twice: intake counts each host's free slots once per pass, shares them (and `lookahead`) between the routes on it in fair-share order, and so submits no more runs than those machines can take. (QUEUES-FIX-DOUBLECOUNT)
- A project with more ready tickets than one intake pass reads (500) no longer hides every other project: the window now holds each project's best ready tickets first, so the fair share and the route-starved notice see them too. (QUEUES-FIX-WINDOW)


# torca 1.5.2 (2026-12-19)

## Changed

- The worker deletes `logs/console.log` of a finished job after 7 days (new `[janitor] console_keep_days` in `host.toml`) and leaves it out of the archive. Other job files keep their retention. (LOG-PURGE-WORKER) (LOG-PURGE-WORKER)

## Fixed

- Run records sent to the web now carry `started_at`. A running run takes Prefect's start time, a finished run the `started_at` of its result (now kept in the `job.finished` event); an older finished run takes the start of its Prefect flow run while Prefect still lists it (the newest 200 ended runs). A run that has not started has none. Runs already sent are corrected by the normal sync, which sends a record again when it changed. `torca status --json` lists `started_at` for each job too. (RUN-STARTED) (RUN-STARTED)


# torca 1.5.1 (2026-12-19)

## Added

- The web app can stop new work reaching one worker and resume it (`pause_host` and `resume_host`, the same code as `torca pause host:H` and `torca resume host:H`). It is off unless the Bridge's owner sets `host_actions = true` in `[cloud]` (and accepts the `tickets` scope). Each request is signed, checked against the Bridge, the epoch and an expiry, runs at most once (also after a restart), is reported in the next `sync`, and writes a `cloud.host_paused` or `cloud.host_resumed` event naming who asked. `resume_host` lifts only the pause on that host. Nothing else the service sends is run. The messages are in `docs/cloud-protocol.md`. (HOST-ACTIONS)
- The agent's console is sent to the run log while the job runs (second redaction pass, batched records), so `torca logs <ticket> --follow` (which reads once more after the run has ended, for the last batch) and, with `logs` shared, the web show it; the web log no longer skips a late burst larger than its 50-line overlap. With `logs` shared the console, and so source code, reaches the web. If forwarding stops early (not for a full run log), the run log says so and `result.json` records `console_forward_error`. (SESSION-LOG-SEND)

## Fixed

- A running run's log lines are sent to the web at once: every complete line read to the end of the log goes out in the same sync pass, not held back until the run ends. What later lines could still complete is held: lines that end with the first part of a registered secret (also wrapped over several lines, or cut after one or two characters at the start of a word or after a space or line start), an unfinished private key, a `Bearer` followed only by blank lines. A secret wrapped over several lines keeps one line break for each in its `[REDACTED]`, so the log keeps its line count. (RUN-LOG-LIVE)


# torca 1.5.0 (2026-12-18)

## Added

- The `claude_agent` runner writes the agent's session to `logs/console.log`: `[agent]` text, `[tool N]` calls with their input, `[out N]` / `[err N]` results and `[cut]` where text was removed (thinking blocks and images are not written). Caps: 8 KiB per tool input or message, 8 KiB per output (first and last 4 KiB), 2 KiB per line (longer lines continue on the next), 2 MiB per run, then headers only. The text is redacted before it is cut or split, with every secret the job resolved, and the finished file once more in the job process (if that fails, the file is replaced by a `[cut] not redacted` line; no symlink is followed). A failure to write the log never fails the job; `result.json` then records `console_error`. `redact.py` also knows PEM private keys, Slack, Google and Stripe live keys and passwords in URLs. `result.json` records `console_bytes_seen` and `console_bytes_kept`. Secrets with no known shape (database passwords, `.env` values) can still get through, see `docs/security.md`. (SESSION-LOG-FILE)


# torca 1.4.0 (2026-12-18)

## Added

- The host report, `torca status --json` and the cloud `host` record now carry the worker's effective settings (`settings`: `limit`, slots mode, `busy_above_pct`, `resume_below_pct`, disk and memory reserves, `start_step`, `start_settle_s`, capabilities declared in `host.toml`, allowed repositories as ids without credentials or local paths) and `from_file`, the settings that `host.toml` sets (the others are defaults). Never secrets. Older workers have no `settings`. The web screen (torca-ui) is a separate change. (WORKER-CONFIG-SHOW)

## Changed

- A ticket whose result already reached the base branch another way (a batch pull request, also a squashed one, a cherry-pick, a squash) now ends as `done` instead of getting a merge run or a rebuild, and its old pull request is closed as superseded where the publisher can. A rebuild that ends in `no_changes` repeats the check against the old result once; if the work is not proven to be in the base, the ticket stays blocked with a note. Proof is only: the result's head is in the base, a pull request merged into the base contains the result's head commit, or every file the result changed is identical in the base. (LAND-ELSEWHERE)


# torca 1.3.0 (2026-12-18)

## Added

- Each worker now records the peak memory, CPU time and duration of every job its agent ran (agent and verify commands, per project) in `usage.json` in its state folder; `slots = "auto"` sizes a worker from these records. (JOB-USAGE)
- Workers measure the CPU and memory use of their whole machine and put both in the host report, so `torca status` shows free memory. New `[guards]` settings `busy_above_pct` (default 70, or `"off"`) and `resume_below_pct` (default 60) say when a machine counts as busy. (LOAD-MEASURE)
- `torca status` shows each host's CPU and memory use, its slots as used/effective/max and why it takes no job (`busy: CPU 72 %`, `full`, `paused`, `draining`, `broken`, `stale`); `status --json`, new `torca_host_*` metrics and the cloud `host` record carry the same facts, and `docs/hosts.md` explains each load setting and how to turn it off. (LOAD-SHOW)
- New `host.toml` setting `slots = "auto"` (the default): a worker runs as many jobs as fit in its memory and CPUs, from the memory the jobs of each project really used, never more than `limit`; the host report's `slots.limit` is that number and the new `slots.max` is `limit`. `slots = "fixed"` always uses `limit`, as before. (SLOTS-AUTO)
- On a busy host verify commands now take turns: one goes on, the others wait (longest waiting first) and all go on once the machine is no longer busy. The wait does not count towards `verify.timeout_s`; new `[guards] verify_wait_max_s` (default `20m`) caps it, after which the command runs anyway. (VERIFY-TURNS)

## Changed

- A worker now looks at its machine before it takes a job: while CPU or memory use is above `busy_above_pct` it takes none (the jobs wait in their queue for another worker; a worker that runs nothing still takes one), and otherwise it starts at most `start_step` jobs at once (default 2), each counting for `start_settle_s` (60 s) before more start. A busy host gets no share of the waiting jobs. `busy_above_pct = "off"` turns this off. (LOAD-GATE)
- Measuring what a job uses costs the worker far less: the exact memory count, which makes the kernel walk every page of every process, is read only when a job's memory grew, not at every sample. On a worker with 12 jobs it went from 44 % to 7 % of one CPU core. (USAGE-CHEAP)

## Fixed

- The gateway records which host took a job before it passes Prefect's answer on. It did so afterwards, and a worker that hung up at once could cancel the record; the Bridge then refused that job its GitHub tokens. (CLAIM-FIRST)
- On Linux hosts with ZFS, the part of the ZFS cache that ZFS gives back under memory pressure now counts as available memory, so a full cache no longer makes an idle host decline jobs (`min_free_ram_gb`) or count as busy (`busy_above_pct`). (ZFS-CACHE)


# torca 1.2.0 (2026-12-18)

## Added

- A `type = "github"`, `auth = "app"` publisher may now be a project's own `publisher`: workers hold no GitHub token, and the Bridge's gateway lends each job a one-hour token per repository (`POST /torca/v1/github-token`; contents and pull requests write for the project's repository, contents read for its context repositories) only to the host that runs the job, while it runs. `torca worker check` and `torca doctor` know the new mode; every lend is logged on the Bridge. (GH-LEASE)

## Changed

- Waiting jobs are shared between free workers: when several workers serve a queue, each one takes only its share of a batch (the least busy worker first), instead of the first worker to poll taking all of it. A run left for a worker that does not take it is taken by any free worker after about two poll intervals (20 s by default). Nothing to configure; workers of an older torca keep taking what they see. (SPREAD)

## Fixed

- An overloaded host no longer pauses a project: a verify step that timed out or was killed (out of memory) does not count as a broken base branch. (PAUSE-TIMEOUT)


# torca 1.1.0 (2026-12-18)

## Added

- A ticket can name a `group` (such as a story) and a `release`: in `ticket add`, JSON lines, story files, `ticket list --group/--release`, `ticket show`, `--json` and cloud records. `torca group list|show` and `torca release list|show` give progress ("7 of 9 done", counting only tickets torca has), cost and open pull requests. (KBO-PARENT)
- A ticket can say where it came from: an optional `source` with `system`, `id`, `key`, `type`, `parent`, `url` and `rev`, in `ticket add` (`--source`, JSON lines, story files), `ticket list --source/--source-type`, `ticket show`, `--json` and cloud records. Imported GitHub issues fill it in, older tickets get what their `external_ref` says, and `[projects.<p>] pr_title` and `branch_slug` may use `{source_key}`. `external_ref` is still the only thing that keeps a ticket unique. (KBO-SOURCE)
- `[routes.<name>] tools` lists the commands a route's jobs need. Each worker on the route reports the ones it lacks as the check `tools` ("missing: bun, psql (route web)"), a warning that does not stop intake. (worker-tools)


# torca 1.0.1 (2026-12-18)

## Added

- `prefect_io.read_run_logs(run_id, offset=0, limit=None)` reads a run's log from a line offset, and
  `prefect_io.read_run_log_tail(run_id, lines)` reads its last lines (the fake Prefect double has both). With the
  defaults `read_run_logs` returns every line, as before. Prefect orders lines by time, so a line that arrives late
  can shift later offsets; a reader that follows a log re-reads `LOG_OVERLAP` lines and drops those it has. (R3-LOGPAGE)
- `torca cloud run` answers `log:<run key>` topics: with `logs` shared, it sends the Prefect log of a run someone
  watches in the UI from the offset the service asks for, in chunks of at most 64 KB and at most four calls per run and
  sync, and marks the end of a finished run. It also sends the last 200 lines of each run that ends badly, once (the
  runs sent are kept in `cloud-state.json`). Runs of another installation are refused, every line passes the stream
  redactor (secrets split across lines or chunks included), and without `logs` shared topics are logged once and
  ignored. Requests are still never run. (R3-LOGS)

## Changed

- The release workflow publishes to PyPI only when the repository variable `PYPI_PUBLISH` is `true`; without it a tag still makes the GitHub release and its wheelhouses. (release-publish-optional)
- `torca cloud run` now opens the Bridge's store read-only (SQLite `mode=ro` and `query_only`): it never creates,
  migrates or writes it. A missing store, or one with another schema version, is a clear error; run the same torca
  version as the Bridge. (R3-CONNECTOR-READ-ONLY)

## Fixed

- Two fetches into the same torca repos entry (the landing step and `torca review --merged`, for example) now take turns instead of failing with "cannot lock ref". (codestore-fetch-lock)
- `torca cloud connect` says bye after its token check, so `torca cloud run` started right after it is not refused as another connector. (R3-CONNECT-BYE)


# torca 1.0.0 (2026-12-17)

## Added

- The merge gate now runs: the reconcile step `gate` merges the pull requests of each project with `[projects.<p>.gate] enabled = true` one at a time, once their CI checks are green, and blocks a ticket whose checks are red, naming the failing checks. The forge is the project's `promote_via` publisher. (gate-step)
- `[prefect].ui_url` sets the address of the Prefect UI for run links (`torca ticket show`), for a UI reached at another address than the API; without it the link is built from `api_url` as before. (prefect-ui-url)
- `torca worker upgrade [--version V]` drains the host, installs the version with `uv tool install` from the same source, runs `torca worker check` with the newly installed command (not the one that started the upgrade), rolls back to the recorded version if that fails, then restarts the worker service and undrains. It refuses hosts without a worker service (and prints the manual steps) and versions below the Bridge's `min_worker_version`. Credentials in index and git URLs are left out of the step details. (worker-upgrade)
- Project skeleton: the `torca` package and command (no commands yet), with lint, type, test and secret-scanning setup. (M0-E1-S1)
- Versioned wire contracts (`torca.jobspec/1`, `torca.jobresult/1`, `torca.hostreport/1`, `torca.pauses/1`, `torca.event/1`), domain types and the ticket and job state machines. (M1-E1-S1)
- Prefect compatibility: CI runs integration and chaos tests on the lowest supported and the locked Prefect, unit tests also on Python 3.14, and a weekly check reports when the newest Prefect release breaks the integration tests. (M2-E1-S1)
- Every pull request is checked in CI (lint, types, tests on Python 3.12 and 3.13, secret scan, changelog), summed up in one `ci-ok` check. (M0-E1-S2)
- `torca.toml` and `host.toml` are validated on load, with errors that name the offending key; see `examples/`. (M1-E1-S2)
- Release tags publish torca to PyPI (release candidates to TestPyPI) and attach Linux wheelhouses for offline installs to the GitHub release; `torca --version` prints the installed version. (M2-E1-S2)
- Tickets are resolved into a job specification: project, `[defaults]` and per-ticket overrides in that order, the prompt template, the branch name and the runner options (including `repo_settings` and `permission_mode`). (M1-E1-S3)
- `docs/configuration.md` is now a complete reference: every key of `torca.toml`, `host.toml` and the built-in plug-ins, with type, default and meaning. (M2-E10-S1c)
- An operations guide now covers installing and running torca on a Bridge, a Linux worker and a WSL2 worker, with a configuration reference and a release checklist. (M1-E10-S4)
- Per-host gateway tokens: `torca hosts token add | list | revoke` creates, lists and revokes the token each worker host will use to call the Bridge gateway. The Bridge store keeps only a prefix and a salted hash of each token. (M2-E11-S1a)
- `torca gateway run`: the Bridge's one inbound service. It checks each worker host's gateway token (`Authorization: Bearer`) and forwards the Prefect API, HTTP and websockets, to the Prefect server on localhost. Configured in `[gateway]`; the server packages are the `gateway` extra. (M2-E11-S1b)
- Gateway mode in `torca up`: with `[gateway] enabled = true`, `torca up` starts `torca gateway run` next to Prefect, refuses a Prefect bind that is not loopback, and prints the next steps; `torca down` stops the gateway. A worker host's `host.toml [bridge] token` (a secret reference) is sent as `PREFECT_API_KEY` by its Prefect worker and torca's own Prefect calls (including `worker upgrade` and `worker service uninstall --purge`), never to a job's agent or verify commands, and `torca worker check` shows a `gateway` row. (M2-E11-S1c)
- Gateway: torca repos are served over git smart HTTP at `/git/<name>.git`, behind the host token check, so remote workers can clone and push result branches without SSH (`docs/gateway-git.md`). (M2-E11-S2a)
- `torca worker join URL --token TOKEN|-` joins a host through the gateway: it stores the token in a 0600 file named by `host.toml [bridge] token` and runs the gateway check. On such a host, torca repos are cloned and pushed over HTTP(S) at `<gateway>/git/<project>.git` (the JobSpec carries `repo.http_path`), with the token passed to git as an `http.<gateway>/.extraHeader` (sent to the gateway only, never to context-repo hosts) through `GIT_CONFIG_*` variables; `allowed_repos` is checked against that URL. `torca up` with the gateway prints the join line with `--token`. (M2-E11-S2b)
- Plug-in Protocols (`TrackerAdapter`, `Runner`, `Publisher`, `Notifier`, `Guard`) and the built-in table that finds plug-ins by type name; `forges/` is now `publishers/`. (M1-E2-S1)
- Fair share between projects: `[projects.<p>] weight` and `max_running`, `[intake] max_running_total` and `urgent_priority`. The Bridge takes urgent tickets first, then the next ticket of the project furthest behind its weight ([Fair share](docs/configuration.md#fair-share)). (M2-E2-S1)
- `torca.budget` computes the jobs and money a budget has used in its day or month (in the installation's time zone) from the `job.finished` events, with the reason text and the time the budget resumes; nothing uses it yet. (M2-E2-S2a)
- Budgets: `[budget]` and `[projects.<p>.budget]` cap the jobs and US dollars per day or month; a reached budget pauses its scope until the window ends, sends one `budget_reached` notice, and `torca status --budgets` shows the usage. (M2-E2-S2b)
- `torca events export` prints the event history as JSON lines (with `--actor` for audit), and `torca bridge upgrade` backs up, migrates and applies in one step. (M2-E2-S3)
- Added the Prefect integration test harness (`torca.testing.prefect_harness`) and a CI `integration` job. (M1-E2-S4)
- Tiers may name a chain of up to five `{ runner, model }` steps, with a `budget_factor` per step and the new `allow_downgrade` and `retry_on_next` keys; the resolver lists every step of a ticket (Tier chains). Jobs still run on the first step. (M2-E2-S5a)
- Intake now falls back along a tier's chain at hand-out: a ticket runs on the first step whose runner is not paused, has a logged-in host with a free slot and is under its account's caps; steps of lower tiers come last and leave one ticket comment. `retry_on_next` starts the next run after a counted failure on the next step (with the same comment when that step is a lower tier's), and `job.submitted` records `tier`, `tier_step` and `runner` (Tier chains). (M2-E2-S5b)
- One module, `torca.prefect_io`, makes every Prefect call (submit, find, cancel, variables, pauses under a file lock, host reports, worker heartbeats) with torca's own Prefect settings, and `torca.testing.fake_prefect_io` is its in-memory double. (M1-E3-S1)
- When GitHub fails the issue feeder or `promote = "on_pass"` three passes in a row, torca sends one `feeder_down` or `forge_down` notice, and one `resumed` notice when GitHub answers again. (M2-E3-S1)
- The Bridge can now set up its Prefect server in one idempotent step: the `torca` work pool, one work queue per route, the `job` deployment and the `torca_pauses` and `torca_install` variables, with a dry run that only lists the changes. Routes that were removed from the config are reported and their queues are kept. (M1-E3-S2)
- The GitHub Issues feeder now waits to import an issue whose `Depends on #n` issues are still open, and makes the ticket come after the ones that are tickets. See "Dependencies between issues" in `docs/github-issues.md`. (M2-E3-S3)
- The conformance suites are now a versioned public API (`torca.testing.conformance`, `SUITE_VERSION = "1"`), with a feeder test kit (`torca.testing.feeder`), an example plug-in package (`examples/plugin`) and a guide (`docs/writing-plugins.md`). (M2-E3-S4)
- The `Forge` protocol (`torca.forges`: pull requests, CI check status and merge), the scripted `torca.testing.fake_forge.FakeForge` and the forge conformance suite `torca.testing.conformance.forge.ForgeConformance` for plug-in authors; promote now builds its forge from the plug-in table and refuses a `promote_via` publisher that is not a forge. See `docs/forges.md`. (M2-E4-S1a)
- The `github` publisher is a full forge: `check_status` (check runs and commit statuses, judged by the new
  `required_checks` key or the base branch's protection) and `merge`. See `docs/forges.md`. (M2-E4-S1b)
- Each job gets its own workspace with a credential-free clone (optionally sped up by a local mirror), checked out at the ticket's start ref; pushes are allowed only under the branch prefix or to the ticket's `push_to` (fast-forward only, never `main`, `stage`, `dev` or the base branch); uncommitted agent changes are committed as `torca: uncommitted agent changes`; the project's `after_job` commands run after every job; clean-up stage 1 removes rebuildable folders, the job's `home/` and `tmp/`, and the clone for the configured outcomes. (M1-E4-S2)
- A `gitlab` publisher type as a promote target (`promote_via`): merge requests, pipeline status and merge on gitlab.com or a self-hosted GitLab, from the Bridge only. See `docs/forge-gitlab.md`. (M2-E4-S2)
- Workers check themselves before taking work: free disk and memory, a logged-in runner, pauses and the contract version; detected and declared capabilities decide which routes a worker serves. (M1-E4-S3)
- The `gitea` publisher (Gitea and Forgejo) as a promote target: name it in a project's `promote_via` to have results opened as pull requests on your own server, with commit status and merge. See `docs/forge-gitea.md`. (M2-E4-S3)
- `torca worker run` joins a host to the pool: it keeps one Prefect worker running only while the host's checks pass, publishes the host's state every 30 seconds, cleans up after a crash (surviving agent processes, orphaned runs, old kept checkouts) and stops taking work while a runner's login has failed. `--once` does the clean-up, checks and one report, then exits. (M1-E4-S4)
- Merge gate core: `torca.core.gate.gate_step` waits for CI and merges the pull requests of a gated project one at a time, oldest promotion first, blocking a ticket on red checks, a CI timeout or a refused merge; new keys `[gate]` and `[projects.<p>.gate]` (see `docs/gate.md`). The reconcile step that runs it comes separately. (M2-E4-S4a)
- `torca.codestore_batch.build_batch` builds a batch branch in a torca repos entry by merging result branches in order in a temporary worktree, and reports the first conflict with its ticket and files (see `docs/repos.md`). (M2-E4-S5a)
- `torca promote --batch NAME` promotes every ticket of a story-file batch as one integration branch (`torca/batch/<name>`) and one pull request; the reconcile pass marks every ticket `done` when it is merged, and removes the link (tickets stay `in_review`) when it is closed without a merge. (M2-E4-S5b)
- The `shell` runner runs any command as the agent ("bring your own agent"): it gets the prompt, workspace and result file through `TORCA_*` variables, and its outcome comes from an optional `torca.shellresult/1` result file or, without one, from its exit code and output patterns. See `docs/runners-shell.md` and `examples/agents/echo_agent.py`. (M1-E5-S1)
- New `codex_cli` runner (not yet verified against a real Codex, and selectable only once runner plug-in discovery is in place): jobs run with `codex exec` on the service user's own `codex login` or an API key reference; see `docs/runner-codex.md`. (M2-E5-S1b)
- The `claude_agent` runner: jobs run with Claude through the Claude Agent SDK on the host's existing login (or an API key reference), in a child process with a scrubbed environment; outcome, cost, turns and quota come from typed SDK messages, progress is reported once per agent turn, and `repo_settings = "instructions_only"` passes the repository's `CLAUDE.md` files without its hooks or settings. Install with `torca[claude]`. (M1-E5-S3)
- Maintainers can run a manual `live` workflow that runs one tiny real job and the runner's deep probe with a logged-in agent (`docs/live-tests.md`). (M2-E5-S4)
- Jobs can run with Gemini CLI (the `gemini_cli` runner) on the host's own login or a paid API key, with a tool allow-list and `repo_settings` support; see `docs/runner-gemini.md`. (M2-E5-S6)
- The promote core (`torca.promote`), for the Bridge: it pushes one `torca/…` result branch of an `in_review` ticket to GitHub with the Bridge's token, opens or reuses its pull request (a draft when verify failed), stores the link on the ticket and records one `item.promoted` event. The `job.finished` event now also keeps the verify result and the run's summary. (M1-E6-S10a)
- Add `torca promote ID… | --all [--project P] [--dry-run]`: it pushes waiting results from torca repos to GitHub and opens their pull requests. `torca ticket show` now lists who promoted a ticket and when (also as `promotions` in `--json`). (M1-E6-S10b)
- Reconcile promotes the passing results of `promote = "on_pass"` projects to GitHub, marks promoted tickets `done` (or `blocked`) from their pull request, and marks a `torca repos` result `done` when it was merged into the base branch without a pull request. (M1-E6-S10c)
- Add `docs/repos-migration.md`, the operator's steps for moving a project from the worker-side `github` publisher to torca repos and promote, and an end-to-end test of the no-worker-token path (repos, promote, squash merge, `done`). (M1-E6-S10d)
- A ticket can be added `held` (`torca ticket add --held`, or `"held": true` in a `--json -` line); it does not run until `torca ticket approve` makes it `ready`. (M1-E6-S11a)
- `torca ticket add --from FILE` adds the tickets of a story file, all or none, as `held` tickets of one batch (`--dry-run` shows what would run, `--approve` adds them ready), and `torca ticket approve --batch B` approves a batch. (M1-E6-S11b)
- A story file format for writing many tickets at once (`torca.tickets/1`, schema in `docs/schemas/tickets-1.json`), `torca ticket guide` to describe it for your configuration, and a `[tickets]` table for the required sections; see `docs/writing-tickets.md`. (M1-E6-S11c)
- `torca mcp`, an MCP server on stdio for a planning agent: read the story file guide, validate a story file, add its tickets (always held), list and show tickets and see capacity; `torca mcp setup-line --on HOST` prints the `claude mcp add` line. Needs the `torca[mcp]` extra; see `docs/mcp.md`. (M1-E6-S12)
- Sandbox wrappers for jobs (`torca.host.sandbox`): the exact `bwrap` (read-only root, writable workspace) and `systemd-run --user --scope` (memory, CPU and task limits) command lines, and checks that tell whether either works on a host; jobs do not use them yet (see `docs/sandbox.md`). (M2-E6-S1a)
- Sandboxing: `host.toml [sandbox] mode` (`bwrap`, `systemd` or `bwrap+systemd`) runs every agent and verify command inside that sandbox, publishes the capability `sandbox:<mode>` while it works, and declines jobs when it does not. A `sandbox:…` declared by hand in `host.toml capabilities` is ignored. (M2-E6-S1b)
- The host janitor archives `meta.json`, `logs/` and `out/` of a job folder before deleting it (`[janitor] archive`, `archive_dir`, `archive_keep_days`; a folder already archived is not archived again), and when scratch drops below `min_free_disk_gb` it deletes finished job folders oldest first (without an archive if the archive cannot be written), then the `evict_mirrors` folders, never a running job and never outside scratch. The host report has a new `disk_pressure` field, and the Bridge sends one `disk_pressure` notice per host and day while it is set. (M2-E6-S2a)
- A host can cap the size of each job's workspace with `[guards] max_workspace_gb` in `host.toml`: the workspace is measured every 30 seconds while the agent runs, and a job that grows past the limit is cancelled and ends `infra_failure` (`workspace over <n> GB`) without publishing. (M2-E6-S2b)
- Contributors can test GitHub features end to end against a stateful GitHub REST API emulator, with no network or token. (M1-E6-S3)
- `torca worker drain [--wait] [--undrain]` takes a host out of service: it gets no new jobs, the running ones finish, and then its worker stops. (M2-E6-S3a)
- `torca hosts forget NAME` removes a worker host that left, hosts silent for 7 days are forgotten automatically (`[reconcile] host_forget_after_s`), and new `load` and `clock` guards make an overloaded host or one with a wrong clock decline jobs. (M2-E6-S3b)
- A GitHub REST client for issues (listing, label events, permissions, comments, labels) is in place for the coming import of labelled issues; nothing uses it yet. (M1-E6-S4a)
- A `github_issues` tracker imports trusted, labelled GitHub issues as torca tickets: `torca bridge run` serves the `github_issues` flow on the intake interval when one is configured. See "Importing issues" in `docs/github-issues.md`. (M1-E6-S4b)
- A `github_issues` tracker now shows each imported ticket's progress on its issue: a `torca:*` state label, and a comment for the pull request, a block and done. See "Progress on the issue" in `docs/github-issues.md`. (M1-E6-S4c)
- `torca worker service install` and `uninstall [--purge]` run the worker as a systemd user service on Linux and WSL2, or as a LaunchAgent on macOS. (M2-E6-S5a)
- macOS hosts report their CPUs, memory and architecture and guard free memory; new guides for WSL2 and macOS workers. (M2-E6-S5b)
- The host-side `github` publisher pushes the job branch, opens or finds its pull request (draft, labels) or fast-forwards `push_to`, and reports pull-request state; tokens are repo-scoped `file:`/`env:` secrets that never touch the disk or a URL. (M1-E6-S6)
- The worker now deletes the folders of finished jobs (with their logs and results) after 14 days; set `[janitor] job_keep_days` in `host.toml` to change that, or run `torca janitor [--dry-run]` by hand. (M2-E6-S6a)
- torca repos now deletes the result branches of `done` and `cancelled` tickets after `[repos] keep_days` (default 30, `0` never), in the reconcile pass at most once a day per entry or by hand with `torca repos prune [--project P] [--dry-run]`. (M2-E6-S6b)
- torca tickets, the built-in tracker: tickets, their history, lifecycle events and notification dedup are kept in one SQLite file (`<data_dir>/torca.db`, backed up before an upgrade), and adding the same external reference twice creates one ticket. (M1-E6-S7)
- `torca.codestore` adds torca repos, the code store on the Bridge: bare entries that accept only new and fast-forward result branches, a base refresh that never prunes, and an exact-refspec push for promotion (see `docs/repos.md`). (M1-E6-S8a)
- New `repos` publisher: a worker pushes its result branch into the project's torca repos entry on the Bridge over SSH (or `file://` on the Bridge itself), with no forge token and no pull request; not yet selectable in config. (M1-E6-S8b)
- `torca repos serve` and `torca repos authorize`: a worker SSH key on the Bridge can be pinned to git fetch and push on torca repos (and only those), with one `authorized_keys` line; see docs/repos-ssh.md. (M1-E6-S8c)
- Configuration for torca repos: `[repos]`, publisher `type = "repos"`, project `promote` and `promote_via`, host
  `[repos]`; the JobSpec gains the optional `repo.local_path` and `publish.type`. (M1-E6-S8d)
- Workers run `repos` jobs: the job clones from the Bridge's torca repos entry (`file://` on the Bridge machine, SSH elsewhere) and pushes its result branch back, with no token. (M1-E6-S8e)
- Intake now refreshes the base branch of a project that publishes to torca repos right before it submits the project's jobs, creating the entry if needed; when the entry has no base branch, the tickets wait with the reason `code store: …`. (M1-E6-S8f)
- `torca repos list`, `torca repos fetch` and `torca repos url` show, refresh and give the address of the torca repos entries. (M1-E6-S8g)
- `torca review` lists the results waiting in torca repos, shows one with its diffstat and summary, and marks it merged or rejects it. (M1-E6-S8h)
- `torca worker join` and `worker check` warn (`code_store`) when this host cannot reach a torca repos URL in `allowed_repos` over SSH. (M1-E6-S8j)
- `torca backup` now also saves the result branches waiting in torca repos, as one git bundle per entry, and `torca restore` prints the command that fetches each bundle back. (M1-E6-S8k)
- torca tickets can depend on other tickets (by id or external reference) and are not handed out until those are done, and each ticket can carry its own model, time limit, turn cap, budget, route and runner. (M1-E6-S9)
- `torca.plan`: the pure `plan()` function that orders ready items by priority and decides which start, given per-route capacity (fresh host reports plus look-ahead), pauses and the per-pass claim cap, with one waiting reason for every other item. (M1-E7-S1)
- A conformance suite for notification channels (`torca.testing.conformance.notifier`) that third-party channels can import and run with pytest. (M2-E7-S1a)
- A `smtp` notification channel sends notices by e-mail through any SMTP server, with STARTTLS or TLS and the password as a secret reference; see `docs/notify-smtp.md`. (M2-E7-S1b)
- A `slack` notification channel posts notices to a Slack incoming webhook, whose URL is given as a secret reference (see `docs/notify-slack.md`). (M2-E7-S1c)
- Outcome policy (`torca.policy`): one table decides retry, release, block, pause and notices after each job outcome; pause operations (`torca.pauses`) merge, expire and match pauses by scope. (M1-E7-S2)
- `torca metrics` prints pool health, queue depth, tickets, pauses and quota in the Prometheus text format, or writes them to a file for the node_exporter textfile collector (see `docs/metrics.md`). (M2-E7-S2a)
- `torca gateway run` serves the text of `torca metrics` at `/metrics`, behind a gateway token (`torca hosts token add scraper-<name>`), cached for 15 seconds (see `docs/metrics.md`). (M2-E7-S2b)
- The Bridge's intake pass claims ready tickets and submits each as one job run on its route's queue, exactly once per run number; a dry run shows why every other ticket waits. (M1-E7-S3)
- Quota accounts are keyed by provider: a `quota_exhausted` run pauses `account:<provider>/<label>` (for example `account:anthropic/main`), so runners on one subscription share the pause and the usage windows, and other providers keep working. New `[runners.<r>] account` and `max_concurrent` cap the unfinished runs of an account ([Quota accounts](docs/accounts.md)).
  Account pauses are counted in `torca_pauses_active{scope_kind="account"}`; workers need torca 1.0.0 to read `account:` pauses. (M2-E7-S3)
- `torca dev run-job SPEC.json` runs one job by hand from a JobSpec file, with no intake and no Prefect: it checks the host's guards and `allowed_repos`, takes a per-host slot (`TORCA_JOB_SLOT`), clones a fresh workspace, runs the agent, runs `after_job` and cleans up, then prints the redacted `JobResult` as JSON and exits 0 only on `success`. Nothing is pushed yet. (M1-E7-S4)
- A `ntfy` notification channel: push torca's notices to your phone through an ntfy server (see `docs/notify-ntfy.md`). (M2-E7-S4a)
- A `webhook` notification channel that POSTs each notice as JSON, with an optional bearer token (see `docs/notify-webhook.md`). (M2-E7-S4b)
- Jobs now run as a Prefect flow on the worker and publish their result: verify commands run after the agent, a successful job pushes its branch and opens a pull request (or fast-forwards an existing `push_to` branch), a failed verify can open a draft pull request with the test output, and a host that lost its run never pushes. (M1-E7-S5)
- torca can forward its lifecycle events to webhooks: add `[[events.sinks]]` to `torca.toml` (see `docs/event-sinks.md`). (M2-E7-S5)
- Every finished job is now written back once, even when its report is replayed: the ticket gets a summary comment, its pull request, cost and new state; retries are claimed and scheduled with their backoff, quota limits pause the runner and notify you, and summary lines starting with `DECIDE:` or `GAP:` flag the ticket for `ticket list --attention`. (M1-E7-S6)
- The Bridge now repairs what a crash leaves behind on every reconcile pass: jobs on a host that went silent are retried elsewhere (with one `host_offline` notice per host), finished jobs without a report get one, stuck Pending runs and claims without a job are resubmitted, and a ticket becomes `done` when its pull request is merged (or `blocked` when it is closed without a merge). (M1-E7-S7)
- Quota pauses now lift by themselves when their time is up, and runs of cancelled tickets are stopped. You get one notice when a runner's login is rejected on a host, and one when a route has had no host for a while. (M1-E7-S8)
- New `[quota] reserve` setting: torca stops starting jobs while a Claude usage window is used up to that fraction, so part of the subscription stays free for your own work. `torca intake --dry-run` shows why tickets wait. (M1-E7-S9)
- Notifications: a fixed list of notices (blocked, flag, quota pause, resumed, expired login, host offline, route starved) sent to `stdout` and `command` channels, at most once per cooldown, with secrets redacted. (M1-E8-S1)
- `torca config validate` refuses config files written by a newer torca, and the new `torca config migrate [--write]` converts files from an older one, keeping comments and a backup. (M2-E8-S1)
- Add `torca jobs list | show | cancel | logs` to see job runs (host, state, duration, Prefect link, result, logs) and to stop one, with `--release` to put its ticket back to `ready`. (M2-E8-S2)
- Added the `torca` command groups, the global options `--config`, `--host-config`, `--json`, `-v`/`-q`, fixed exit codes and `torca config validate` / `config show`. (M1-E9-S1)
- Chaos tests C2 and C9: a worker cut off from Prefect has its job fenced (no push, workspace kept) while another worker finishes the ticket, and reports of jobs that finish while the Bridge is down are processed once after it restarts. `torca.testing.net_proxy.TcpProxy` cuts one process off from a server. (M2-E9-S1)
- `torca ticket` adds, lists, shows, cancels and requeues tickets, and `ticket add --json -` imports a batch from JSON lines without adding the same `external_ref` twice. (M1-E9-S10)
- `torca --on HOST …` (or `TORCA_BRIDGE=ssh://HOST`) runs a command on the Bridge over SSH, sending a local story file along; see `docs/remote-cli.md`. (M1-E9-S11)
- `torca backup` writes a dated backup of the Bridge's store and config folder (`secrets/` included) and keeps the newest 14 (`--to`, `--keep`). (M1-E9-S12a)
- `torca restore DIR --yes` restores the store from a backup folder (stop the Bridge first), and `torca bridge run` now refuses to start while another Bridge runs on the same data folder. (M1-E9-S12b)
- Added `torca doctor`, which checks the Bridge installation (configuration, Prefect, work queues, repository access and hosts per route) and says why it is not ready. (M1-E9-S2a)
- Chaos tests C8 (a worker dies right after pushing the result branch; expected to fail until the reconciler's synthesised report links the pushed branch) and C10 (a worker that speaks another contract major declines the job and another worker completes it). (M2-E9-S2a)
- `torca worker check` warns when no `[secrets]` token on this host can read a GitHub repository in `allowed_repos`. (M1-E9-S2b)
- Chaos test C3, re-thought as "GitHub is down": while GitHub answers 502 or refuses connections, the feeder imports every issue once and promote on pass opens one pull request per finished ticket after GitHub is back, with one `feeder_down` or `forge_down` notice and one `resumed` notice. Workers keep running torca repos jobs during the outage. (M2-E9-S2b)
- `torca doctor` now warns when there is no backup or the last one is older than 2 days. (M1-E9-S2c)
- The Bridge now has two commands: `torca bridge apply [--dry-run]` sets up the Prefect pool, queues and job deployment (the dry run only lists the changes), and `torca bridge run` applies and then serves the intake, reconcile and report flows in one foreground process. Example systemd user units for the Prefect server, the Bridge and a worker are in `docs/examples/systemd/`. (M1-E9-S3)
- Chaos test C12 checks that a worker which declines every run causes no busy loop, and that the ticket is released after `max_declines`. (M2-E9-S3a)
- Chaos test C5: when a job fills the scratch disk, the size watch ends it `infra_failure`, the disk guard stops the host from accepting work, the janitor evicts the finished job folder, and the retry succeeds. The test mounts a small tmpfs (or a loopback image) and is skipped where it cannot. (M2-E9-S3b)
- A new machine joins the pool with `torca worker join URL --no-service`, which writes `host.toml` and checks the machine, and `torca worker check [--probe]` shows its checks and clears an expired-login flag once a real model call works. (M1-E9-S4)
- `torca pause` and `torca resume` stop and restart new work for everything, a project, a host or a runner; `torca status` shows the pauses, every unfinished job and every host; `torca intake --dry-run` says why each ticket waits, and `torca intake --now` starts a pass at once. (M1-E9-S5)
- A library module, `torca.prefect_server`, starts, checks and stops a Prefect server of torca's own (SQLite, its own `PREFECT_HOME`, no inherited `PREFECT_*` settings), for the coming `torca up`. (M1-E9-S8a)
- `torca up` starts torca's own Prefect server, the Bridge and a worker on one machine with one command (writing a minimal `torca.toml` on a fresh machine), and `torca down` stops them. (M1-E9-S8b)
- `torca connect github` checks a GitHub token, stores it for the Bridge and adds the publisher to `torca.toml`. (M1-E9-S9)
- Chaos test C11 checks that a secret the agent prints reaches no Prefect parameter or log, report, `torca.db` row, ticket comment, pull request or kept job file. (R11-C11)
- `torca connect github --app` creates a private GitHub App with GitHub's manifest flow; with `auth = "app"` the Bridge's publisher, promote, the base-branch fetch of torca repos (intake, `torca repos fetch`, `torca review --merged --commit`), the GitHub Issues feeder and `torca doctor` use short-lived installation tokens scoped to one repository, so no personal token is needed on any machine. (R2-GHAPP)
- Secret refs can be `keyring:<service>/<name>`, and `torca connect github --keyring` stores the token in the OS keyring (extra `torca[keyring]`). (R2-KEYRING)
- Ticket kinds: a `kind:<name>` label gives a ticket the default tier set in `[tickets.kinds]`; `torca ticket guide` lists the kinds (see `docs/kinds.md`). (R2-KINDS)
- The reconcile pass now acts on a detected conflict: it first queues a `merge` run on the result branch, then rebuilds the ticket on the current base with the old branch and the conflicting paths in its task (at most `max_rebuilds` times), then blocks it with `merge_conflict: <paths>`; after `torca ticket requeue` the rebuild count starts again. A rebuild's new pull request supersedes and closes the old one. New `[projects.<p>.landing] auto_resolve` (default `true`) ([landing](docs/landing.md#acting-on-a-conflict)). (R2-LAND-ACT)
- Each result now records the files it really changed (`changed_files`, at most 500), and `torca ticket show <id> --json` lists those of the latest run. (R2-LAND-CHANGED)
- The reconcile pass now notices when a result waiting in review stops merging into its moved base branch: it records `landing.conflict`, comments `CONFLICT: <paths>` on the ticket and sends a `merge_conflict` notice, once per base commit (`docs/landing.md`). (R2-LAND-DETECT)
- End-to-end test of landing on torca repos under a real Prefect server: a ticket held on overlapping `touches`, a real conflict rebuilt on the new base, and a ticket blocked after `max_rebuilds`. The additive-conflict scenario (a `merge` run resolving `CHANGELOG.md` with `keep_both`) is marked `xfail`: the merge run does not get the project's `keep_both`, and the `repos` publisher refuses its `push_to`. (R2-LAND-E2E)
- Intake now holds a ticket whose `touches` overlap the files of another in-flight ticket of the same repository, with the reason `overlaps ticket <id>: <path>`; `[projects.<p>.landing]` sets `hold_on_overlap` and the `shared` files that never count (see `docs/landing.md`). (R2-LAND-HOLD)
- New `merge` runner: a job without an agent that merges the moved base branch into a result branch, keeps both sides of purely additive conflicts in `keep_both` files, and fails with `merge_conflict: <paths>` otherwise (see `docs/landing.md`). (R2-LAND-MERGE)
- A ticket can say which files it will change: `touches` in story files and `--json -` input, or `torca ticket add --touches PATH`; `torca ticket show` prints it (see `docs/landing.md`). (R2-LAND-TOUCH)
- New batch landing train: with `[projects.<p>.gate] mode = "batch"` the gate builds one candidate from every approved result (base plus each result as a merge commit, results that conflict with the base handed to the landing actions), tests it once as a job on a worker, and fast-forwards the base to it; on a failure it halves the set until it finds the failing results, which stay in review until a new push. New keys `mode`, `max_batch` and `test`, events `gate.batch_started`, `gate.batch_landed` and `gate.batch_failed`, and the `merge` runner option `empty_commit` (gate). (R2-LAND-TRAIN)
- `torca bridge apply` publishes the minimum worker version from the features in use (`0.2.0` once a project uses a `repos` publisher), and a running worker that is too old stops its Prefect worker child and reports the host check `version`; running jobs carry on. (R2-MINVER)
- `torca up` can use PostgreSQL (local, Neon or any other) for its Prefect server: set `[prefect] database_url` to a secret reference such as `env:TORCA_PREFECT_DATABASE_URL`, see `docs/up.md`. (R2-PGDB)
- Plug-ins validate their own config keys: a notifier or publisher class may declare a nested `Config` model, and the
  plug-in tables are discovered from `PLUGIN_NAME` (see `docs/plugin-config.md`). `Notification.kind` gains the
  Release 2 notice kinds. (R2-PLUGCFG)
- The reconcile pass runs extra steps: every module in the new package `torca.core.steps` that defines `step(ctx)` runs once per pass, sorted by name, after the built-in checks. A step that fails is logged and listed in the pass's `skipped` as `step <module>: <reason>`; it never stops the pass. (R2-RECSTEPS)
- Tiers and sizes: `[tiers.<name>]` maps a tier to a runner and model, `[sizes.<name>]` maps a size to limits, and `[defaults]`, projects and tickets may name them (one-step chains only; see `docs/configuration.md`). (R11-TIERSa)
- `torca ticket add` takes `--tier` and `--size` (also as `--json -` keys), `ticket show` prints the resolved tier, size, runner, model and limits, and `ticket list --json` includes `tier` and `size`. (R11-TIERSb)
- A project is paused (until `torca resume project:<name>`) with one `verify_pause` notice when 3 of its tickets fail verify with the same failing command on the same base commit; `JobResult` now carries the job's `base_commit`. (R11-VERIFYPAUSE)
- Documentation: operations runbooks for every Release 2 command and a new security guide. (M2-E10-S1a)
- Added a team quickstart, an example team configuration in `examples/team/`, and a README for v1.0 with the install paths and the supported agents and forges. (M2-E10-S1b)
- `[cloud]` table and `torca cloud connect`, `status`, `accept`, `share` and `disconnect`: check a torca Cloud connection token, store it in `cloud-token` (0600) with a `file:` reference in `torca.toml`, pin the service's signing keys, and decide on the Bridge alone what the service may do and see. Connection tokens (`torca_c_…`) and host tokens (`torca_h_…`) are redacted (see `docs/cloud.md`). (R3-CLOUDCFG)
- `torca.testing.fake_cloud`: an in-memory fake torca Cloud for connector tests. It speaks `torca.cloud/1` with tokens, scopes, positions, signed requests, topics, logs and rotation, checks every message against the JSON Schema, and fails on demand with 401, 409, 426, 429, 500, a slow answer or an answer dropped after storing. `docs/cloud-protocol.md` shows how to write another receiver. (R3-FAKECLOUD)
- Collectors for the push-only torca Cloud connector (`torca.cloud.collect`): one per record kind (host, project, ticket, ticket_text, run, pause, budget, quota) plus event reduction, read through `torca.control` and the store only. `torca.cloud.allowlist` lists the fields each kind and event type may send; ticket texts need the `tickets` share, unknown event types are reduced to type, time and ids, and everything is redacted before it leaves. Without Prefect, tickets, projects and quota still collect. (R3-ONE-COLLECT)
- `torca cloud run`: the push-only connector. It says `hello`, sends only the records whose `rev` changed and the events of `torca.db` after the last stored position at the interval the service sets, and says `bye` when stopped. One instance per state folder; state (epoch, position, revs) in `cloud-state.json` (0600); a lost state file or a restored store starts a new epoch. Retries with back-off, honours `429`, stops on `401` until `torca cloud connect` runs again, on `409` and on `426`. HTTPS only (http for loopback), no redirects, and nothing the service sends back is ever run (see `docs/cloud.md`). (R3-ONE-RUN)
- Protocol `torca.cloud/1` for the torca Cloud connector: message models, one module per record kind, canonical JSON and signed bytes, the JSON Schema `docs/schemas/cloud-1.json`, golden examples and the plug-in seams in `torca.cloud.registry` (see `docs/cloud-protocol.md`). (R3-PROTO)

## Changed

- A project may now name the built-in `fake` publisher (local bare repositories, no token) without a `[publishers.fake]` table, and `torca-fake: crash(runs=N)` makes the fake runner crash only in a ticket's first N runs; both are for tests and demos. (M1-E10-S1)
- Runners whose agent writes JSON event files now share one base, `StreamRunner` (`torca.runners.stream`); `claude_agent` is its first subclass and behaves as before, except that `probe` adds a soft warning when the SDK version is outside the tested range. `CredentialPlan` gains `binds` (`HomeBind`) for the sandbox; see `docs/runners-stream.md`. (M2-E5-S1a)
- Database migrations are now one file each, so changes that add one no longer conflict; existing databases need nothing. (R2-LAND-MIGR)
- Work queues are now `<route>@<runner>`: `torca bridge apply` creates one per route and configured runner, and a worker polls only the queues of the runners available on it, so a ticket for one agent only reaches machines that have that agent. The bare `<route>` queue of older releases is kept while it has waiting runs (upgraded workers still take them) and retired (its route description cleared, never deleted) once it is empty; route names cannot contain `@`; workers older than this release no longer get new runs. See [Work queues](docs/queues.md). (R2-QUEUES)

## Fixed

- The reconciler's lease check now reads the workers of the configured `[prefect].pool`; it used the default pool `torca`, so with any other pool name a live worker's heartbeat was never seen. A quota-paused ticket now goes back to `ready` only after its runner pause is written, so intake no longer claims a run that the worker then declines. (M1-E10-S2)
- A job run lost because its worker died no longer reads as `cancelled`: only a cancel torca asked for (`torca ticket cancel`, a withdrawn ticket) cancels the ticket. A SIGTERM without one, or a `Cancelling` state Prefect set by itself, now counts as an infra failure and the ticket is requeued. (R11-FIX-C1)
- `torca down` (and stopping the embedded Prefect server) no longer waits the whole grace period on macOS: a server that exited but was not reaped yet now counts as stopped there too. Where there is no `/proc` (macOS), the server's command line is read with `ps -ww`, so a narrow or missing terminal no longer cuts it short and makes `stop`/`status` miss a running server, and every `ps` call has a timeout. The server's health check ignores proxy settings from the environment, and a start that times out now says why the last health probe failed. (R2-FIX-MACPS)
- A worker whose gateway token is revoked now stops at once and says why: the Watchkeeper checks the host as soon as the worker child exits on its first 401, its `prefect` check reports "the gateway refuses this host's token (401); is it revoked?", and the child is not started again (before, it was restarted with backoff until the next 30 s check called the refusal "Prefect unreachable"). The Watchkeeper keeps one round of calls per check interval, all refused. (R2-FIX-REVOKE)
- A run declined because of a pause no longer counts toward blocking its ticket: the ticket waits and starts when the pause is lifted. (R2-PAUSEDECL)
- A result that changes `.github/workflows/` now blocks its ticket after one run with a clear reason, instead of being retried; set the project's `workflow_push = true` only if the worker's token may push such files. (R2-WFPUSH)
- A worker built from a shallow clone without tags (version `0.0.1.devN`, as in CI) is treated as an untagged build: it warns about the Bridge's minimum worker version instead of refusing to start. (fix-untagged-shallow)

## Security

- The local mirror is refreshed with the job's git token only when its config holds nothing but known-safe keys (core basics, `remote.origin.*`, `branch.*.remote/merge`, `fetch.prune`, `extensions.objectFormat`); the git directory is named explicitly, and a `.git` file pointing elsewhere is refused. Other mirrors are still used as a clone reference, without a refresh. (mirror-config-allowlist)
- `allowed_repos` is now checked against the URLs a job actually clones or fetches: the main repository, every context repository and the origin of the local mirror. The JobSpec's `repo.slug` no longer counts. Matching keeps the transport and port: `owner/name` (GitHub) and `host/owner/name` entries allow HTTPS and SSH only; `http://`, `git://` or another port need an entry with that exact URL. The mirror refresh fetches the job's checked clone URL instead of the mirror's own remote, and skips mirrors whose config rewrites URLs. (repo-allowlist-url)
- Agent, verify and hook processes run in their own process group with a timeout that also stops escaped descendants, an allow-list environment without forge, tracker or Prefect settings, and redacted logs; secrets can be referenced as `env:NAME` or `file:PATH` (mode 0600). (M1-E4-S1)
- GitHub issues can only trigger work when the ready label was last applied by someone with write, maintain or admin permission or listed in `allowed_actors`; anyone else gets one comment explaining how a maintainer can start it (see `docs/github-issues.md`). (M1-E6-S5)
- Jobs now commit with a configured identity (`[defaults.git]`, `[projects.<p>.git]`: `name`, `email`, `allowed_emails`; default `torca <torca@localhost>`), set in every clone and in the agent's environment, and a result with a commit by any other e-mail is not pushed (`task_failed`, `identity_refused: <n> commit(s)`); `torca doctor` warns about a public repository without an identity. (R2-GITID)
