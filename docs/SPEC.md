# torca — specification

Run tracker tickets as AI coding-agent jobs on a pull-based pool of machines, orchestrated by Prefect 3.

| | |
|---|---|
| Spec version | 0.1 (draft for implementation) |
| Config version | `torca/1` |
| Proposed name | `torca` (PyPI package and CLI; availability not checked, see OPEN_QUESTIONS Q1) |
| Licence | Apache-2.0 (same as Prefect) |
| Runtime | Python ≥ 3.11, Prefect ≥ 3.4 (exact floor fixed by the M0 spike, §13) |

Items marked **[verify]** are Prefect behaviours this spec relies on but that must be confirmed against the pinned
Prefect version in the M0 spike. Each has a fallback, collected in §8.9.

---

## 1. Problem, goals, non-goals

### 1.1 Problem

Teams that run headless coding agents (`claude -p …`, `codex exec …`, `aider --message …`) against tickets usually
start with a push dispatcher: a script picks a host by name and starts the job over SSH. That fails in predictable
ways:

- Adding or removing a machine is a code or config change in the dispatcher.
- If the named host is offline, all work stops, even if other machines are idle.
- The dispatcher has to know every host's disk, memory, credentials and quirks.
- Provider quota runs out mid-batch; jobs fail, retries burn more quota and tickets are marked failed.
- Job workspaces fill disks.

### 1.2 Goals

1. Machines **join a pool by running a worker**. The orchestrator decides where a job runs. No host names in
   dispatch logic.
2. Tickets come from **any tracker** through a small adapter; jobs run **any agent CLI** through a small runner.
3. A ticket is **never dispatched twice** and **never lost** when a worker, host, dispatcher or tracker fails.
4. **Quota exhaustion pauses intake** and releases the ticket; it is never recorded as a ticket failure.
5. Jobs are **host-neutral**: fresh clone, per-job workspace, nothing shared between hosts except git, the tracker
   and Prefect.
6. Everything is **configuration as code**, validated, and checkable with one `doctor` command.
7. The whole pipeline runs in CI with **fake tracker and fake runner**, no quota and no network.

### 1.3 Non-goals

- **Not a new orchestrator.** Scheduling, run state, retries, the UI and worker liveness are Prefect's. torca
  adds only what Prefect lacks (§8.8).
- **Not a tracker.** It reads and updates tickets; it does not store, rank or plan them. Dependency ordering between
  tickets is the tracker's or the adapter's job (an adapter simply does not list an item as ready until it is).
- **Not an agent.** It starts agent CLIs and classifies their outcome. It does not prompt-engineer beyond a template.
- **No multi-tenant SaaS.** One installation serves one trust domain (a person or a team). No user accounts, no
  tenant isolation, no billing.
- Not a CI system: it runs a project's verify commands once per job, but the merge decision belongs to the forge's CI.

### 1.4 Users

| User | Wants |
|---|---|
| **Operator** (installs and runs the pool) | add/remove hosts with one command, see what runs where, be told when something needs attention, cap spend |
| **Contributor** (files tickets) | label a ticket, get a PR and a summary comment, understand why a ticket did not run |
| **Adapter author** | add a tracker, runner, forge or notification channel without touching the core |

### 1.5 User journeys

**J1 — solo developer, two machines.**
1. On the always-on machine: `uv tool install torca`, `torca init` (writes config, starts a local Prefect
   server unit, creates pool, queues and deployments), `torca controller install`.
2. On the same machine and on the second one: `torca worker install --api-url http://<controller>:4200/api`.
   The command detects capabilities, runs `doctor --host`, installs a service.
3. Adds the label `agent` to a GitHub issue. Within one poll interval the issue is claimed, a job runs on whichever
   machine has a free slot, a PR appears and is linked on the issue.
4. The subscription quota runs out at night. The running job is stopped, the issue goes back to ready with a comment,
   intake pauses, a notification is sent. At the reset time intake resumes on its own.
5. The second machine is switched off mid-job. After the lease timeout the job is requeued and runs on the first one.

**J2 — small team, ten hosts, three projects.**
1. One controller VM runs Prefect server (PostgreSQL) and the torca controller. Config lives in a git repo.
2. Hosts are heterogeneous: two have GPUs, three have large RAM, one is macOS. Each runs `worker install`; routing
   rules send `needs-gpu` tickets only to GPU hosts.
3. Each project has a weight and a daily budget. When project A floods the tracker, B and C still get their share.
4. A host's disk fills. Its guard stops it from taking work; the operator is notified; other hosts continue.
5. An operator upgrades hosts one at a time (`torca worker upgrade`); mixed versions run during the roll.
6. PRs enter an optional serial merge gate that waits for CI and merges one at a time.

---

## 2. Design summary

Seven decisions shape the rest of the document.

| # | Decision | Reason |
|---|---|---|
| D1 | **One Prefect work pool of type `process`; one work queue per route** (a route is a named set of required capabilities). A worker polls every route queue its host satisfies. | Prefect has no label matching; queues are its routing primitive. Routes keep the queue count small and explicit. |
| D2 | **Late binding.** The backlog stays in the tracker. The dispatcher submits to Prefect only enough runs to keep a small look-ahead per route queue. | Priority and fair sharing are decided at the last moment by a pure function; a quota pause leaves nothing queued; tickets edited or withdrawn before start cost nothing. Prefect has no fair-share scheduler. |
| D3 | **Claim before submit, deterministic idempotency key.** The key is `torca:<tracker>:<item>:r<run>`; the run number is derived from tracker-visible state (run markers). | Two dispatchers, or one that crashed and restarted, compute the same key; Prefect returns the same flow run. |
| D4 | **The controller owns ticket state; workers own code.** Workers hold repo-scoped forge tokens and agent credentials. Tracker tokens stay on the controller. Results travel as parameters of a small `report` flow run. | Least privilege; no shared result storage; the Prefect database is the only channel. |
| D5 | **The agent never sees forge or tracker tokens.** The job flow clones, then runs the agent with a scrubbed environment, then pushes. | A prompt-injected agent cannot exfiltrate or misuse push credentials. |
| D6 | **A reconciler closes every gap.** One periodic flow compares tracker claims, Prefect runs and host reports and repairs differences (orphan claims, dead leases, missing reports). | Crash safety by convergence instead of distributed transactions. |
| D7 | **Outcome classes, not exit codes.** Every job ends in exactly one of nine outcomes; the retry table (§9) is keyed by outcome. | Quota and auth problems must not look like task failures. |

---

## 3. Architecture

### 3.1 Components

```mermaid
flowchart LR
  subgraph External
    TR[(Tracker<br/>GitHub Issues, file queue, ...)]
    FG[(Git forge<br/>GitHub, GitLab, Gitea)]
    AP[(Agent provider<br/>API or subscription)]
    NC[(Notification channels)]
  end

  subgraph Controller["Controller host (one)"]
    PS[Prefect server<br/>API + UI + DB]
    CW[Controller worker<br/>queue: control]
    DI[[intake flow<br/>dispatcher]]
    RP[[report flow]]
    RC[[reconcile flow]]
    GT[[gate flow, optional]]
    LG[(Ledger<br/>SQLite)]
    CW --- DI & RP & RC & GT
    DI & RP & RC --- LG
  end

  subgraph HostA["Pool host (N of these)"]
    SV[torca supervisor<br/>guards + host report]
    PW[Prefect process worker<br/>queues: routes it satisfies]
    JB[[job flow]]
    RN[Runner -> agent CLI]
    WS[(Scratch workspace)]
    JN[Janitor timer]
    SV --> PW --> JB --> RN
    JB --- WS
    JN --- WS
  end

  DI <-->|list, claim, release| TR
  RP -->|status, comment, link PR| TR
  DI -->|run_deployment + idempotency key| PS
  PW <-->|poll, heartbeat| PS
  JB -->|state, logs, report run| PS
  SV -->|host report variable| PS
  RC <-->|runs, workers, variables| PS
  JB <-->|clone, push, open PR| FG
  GT <-->|checks, merge| FG
  RN <--> AP
  RP & RC --> NC
```

### 3.2 Responsibilities

| Component | Runs on | Responsibility | Holds secrets |
|---|---|---|---|
| **Prefect server** | controller (or Prefect Cloud) | run state, queues, worker heartbeats, logs, UI, variables, automations | none of torca's |
| **Controller worker** | controller | executes the control flows from queue `control`, limit 4 | — |
| **intake flow** (dispatcher) | controller, every `poll_interval` | list ready items, apply budgets/pauses/fairness, claim, submit job runs | tracker tokens |
| **report flow** | controller, one per finished job | write outcome to tracker and ledger, apply retry policy, notify, trigger pauses | tracker tokens, notifier secrets |
| **reconcile flow** | controller, every 60 s | repair orphan claims, expired leases, missing reports; host-offline and disk notifications; auto-resume | same as report |
| **gate flow** (optional) | controller, serial | wait for CI on a PR, merge, close ticket | forge token with merge right |
| **Ledger** | controller | SQLite: jobs, attempts, cost, pauses history, audit log, notification dedup. Derived data; tracker and Prefect remain the sources of truth | none |
| **Supervisor** (`torca worker run`) | each pool host | start/stop the Prefect worker child, run guards, publish host report, orphan sweep at start | reads host secret sources |
| **Prefect process worker** | each pool host | poll route queues, start one subprocess per flow run, heartbeat | — |
| **job flow** | each pool host | pre-flight, workspace, clone, run agent, verify, push, open PR, classify, submit report run, cleanup | forge token (repo-scoped), agent credentials |
| **Runner** | inside job flow | build agent command line, run it, parse and classify output | agent credentials only |
| **Janitor** | each pool host, timer | retention, archive, disk-pressure eviction, orphan workspace removal | none |

Only the controller is a single point of coordination. If it is down, running jobs finish and their report runs wait
in the `control` queue; no new work starts; nothing is lost (§9.3).

### 3.3 Sequence: normal job

```mermaid
sequenceDiagram
  autonumber
  participant T as Tracker
  participant D as intake (controller)
  participant P as Prefect server
  participant W as Worker + job flow (host)
  participant F as Forge
  participant R as report (controller)

  D->>T: list_ready()
  D->>D: plan(): pauses, budgets, fairness, look-ahead
  D->>T: claim(item, claim_id, run)
  T-->>D: claimed
  D->>P: run_deployment(job/pool, params, idempotency_key, work_queue=route)
  D->>D: ledger: job submitted
  W->>P: poll route queues
  P-->>W: flow run (Pending)
  W->>W: pre-flight guards pass
  W->>P: tag run host:<name>, state Running
  W->>F: git clone (token via askpass)
  W->>W: runner.run(): agent CLI in workspace, scrubbed env
  W->>W: verify commands
  W->>F: push branch, open PR
  W->>P: run_deployment(report/control, {result}, key=report:<job_key>)
  W->>W: cleanup stage 1
  W->>P: state Completed
  R->>T: comment summary, link PR, status in_review
  R->>R: ledger: cost, outcome, audit
```

### 3.4 Sequence: worker dies mid-job

```mermaid
sequenceDiagram
  autonumber
  participant P as Prefect server
  participant H1 as Host 1 (dies)
  participant C as reconcile (controller)
  participant T as Tracker
  participant H2 as Host 2

  H1->>P: job run Running, tagged torca-host:host-1
  Note over H1: power loss or network cut
  P->>P: worker heartbeats stop, worker OFFLINE
  C->>P: list active job runs and worker status
  C->>C: host-1 offline longer than lease_timeout
  C->>P: set run state Crashed (force)
  C->>C: outcome infra_failure, infra attempts left
  C->>T: end run 1 (counted as infra), claim run 2, comment "host lost, requeued"
  C->>P: run_deployment(job, idempotency_key=...:r2)
  H2->>P: poll
  P-->>H2: flow run r2
  H2->>H2: runs job on branch tp/<item>/r2
  Note over H1: if host 1 was only partitioned
  H1->>P: fencing check before push: run is not Running
  H1->>H1: abort, keep workspace for salvage, do not push
```

If only the worker service dies and restarts (host stays up), the supervisor's **orphan sweep** at start marks
that host's own Running/Pending job runs Crashed immediately, without waiting for the lease timeout (§9.2).

### 3.5 Sequence: quota exhausted

```mermaid
sequenceDiagram
  autonumber
  participant W as job flow (host)
  participant P as Prefect server
  participant R as report (controller)
  participant T as Tracker
  participant N as Notifier
  participant D as intake
  participant C as reconcile

  W->>W: runner sees "usage limit" pattern, resets_at parsed
  W->>W: optional: push WIP branch
  W->>P: report run {outcome: quota_exhausted, account, resets_at}
  W->>P: state Cancelled, name "Deferred"
  R->>P: variable torca_pauses += {scope: account:<a>, until}
  R->>T: release(item): back to ready, comment "paused for quota"
  R->>N: quota pause notification
  D->>P: read pauses
  D->>D: skip items whose runner account is paused
  Note over W: other jobs on the paused account that hit quota end the same way
  C->>C: now >= until
  C->>P: remove pause
  C->>N: resumed
  D->>T: claim again, run 2, counted attempts unchanged
```

Every run of an item gets the next **run number** (`r1`, `r2`, …), which makes its idempotency key and branch
unique. Separately, each ended run is recorded as counted `attempt`, `infra` or `none`. Quota, auth and decline
outcomes are `none`: they never use up the ticket's attempts.

Quota cannot be probed without spending it, so auto-resume is optimistic: the pause is lifted at `until`, and if the
next job hits quota again the pause is renewed with doubled duration (capped at `quota.max_pause`, default 6 h).
Auth pauses are lifted when a host report shows the runner authenticated again.

### 3.6 Sequence: duplicate-claim race

```mermaid
sequenceDiagram
  autonumber
  participant D1 as intake pass A
  participant D2 as intake pass B (stray second controller)
  participant T as Tracker
  participant P as Prefect server

  D1->>T: list_ready() -> item 42, next run 1
  D2->>T: list_ready() -> item 42, next run 1
  D1->>T: claim(42, claim_id=A)
  D2->>T: claim(42, claim_id=B)
  Note over T: tracker without compare-and-swap accepts both writes
  D1->>T: confirm_claim(42): earliest marker is A
  D2->>T: confirm_claim(42): earliest marker is A, not B
  D2->>D2: lost the claim, skip item
  D1->>P: run_deployment(key=torca:gh:42:r1)
  Note over D2,P: even if confirm were skipped, B would send the same key
  D2-->>P: run_deployment(key=torca:gh:42:r1)
  P-->>D2: existing flow run returned, no second run
```

Three independent barriers: (1) the intake deployment has concurrency limit 1, so two passes of the same controller
cannot overlap; (2) claim-then-confirm in the adapter; (3) Prefect's unique `(flow, idempotency_key)`.

---

## 4. Data model

All models are Pydantic v2 classes in `torca.model`. Field lists below are normative.

### 4.1 WorkItem (from a tracker)

| Field | Type | Notes |
|---|---|---|
| `ref` | `ItemRef{tracker: str, id: str}` | `tracker` is the config name of the tracker instance; `id` is opaque |
| `project` | str | config project this item belongs to |
| `title`, `body` | str | body truncated to `intake.max_body_bytes` (default 48 kB) |
| `url` | str \| None | human link |
| `labels` | list[str] | raw tracker labels; routing rules match on these |
| `priority` | int | 0–100, higher first; adapter maps tracker-native priority |
| `created_at`, `updated_at` | datetime | |
| `runs` | int | runs started so far (from run markers); the next run number is `runs + 1` |
| `attempts` | int | ended runs counted as task attempts |
| `infra_failures` | int | ended runs counted as infra failures since the last counted attempt |
| `state` | ItemState | see §4.6 |
| `extra` | dict | adapter-specific, passed back to the adapter unchanged |

### 4.2 JobSpec (payload of one job run; the only thing sent to a worker)

| Field | Type | Notes |
|---|---|---|
| `job_key` | str | `torca:<tracker>:<id>:r<run>`; also the Prefect idempotency key |
| `protocol` | int | payload protocol version (starts at 1); workers decline unknown majors |
| `item` | ItemRef + title, body, url | task text is in the payload; **no secrets** |
| `project` | str | |
| `repo` | `{forge: str, slug: str, clone_url: str, base_branch: str}` | URL without credentials |
| `branch` | str | `<branch_prefix>/<item-id>/r<run>` |
| `runner` | `{type, model, account, budget_usd, max_turns, timeout_s, allowed_tools, extra}` | |
| `prompt` | str | rendered from the project's template |
| `verify` | `{commands: list[str], timeout_s, on_fail}` | |
| `route` | str | queue name |
| `requires` | list[str] | capabilities, re-checked by the host guard |
| `publish` | `{open_pr: bool, draft: bool, labels: list[str]}` | |
| `cleanup` | CleanupPolicy | resolved policy |

Size limit: 256 kB serialised (Prefect's default flow-run parameter limit is larger **[verify]**; torca
enforces its own).

### 4.3 JobResult (payload of the report run)

| Field | Type | Notes |
|---|---|---|
| `job_key`, `flow_run_id` | str | |
| `outcome` | Outcome | §4.5 |
| `detail` | str | ≤ 2 kB, human-readable, secrets redacted |
| `host`, `worker_version` | str | |
| `started_at`, `ended_at` | datetime | |
| `branch`, `commit`, `pr_url` | str \| None | |
| `summary_md` | str | ≤ 8 kB, agent's final message, redacted |
| `cost_usd`, `tokens_in`, `tokens_out`, `turns` | number \| None | as reported by the runner |
| `verify` | `{ran: bool, passed: bool, tail: str}` | |
| `quota` | `{account, resets_at}` \| None | set for `quota_exhausted` |
| `wip_branch` | str \| None | when partial work was pushed |
| `log_path` | str | path on the host; not fetched centrally |

### 4.4 Host report (capabilities and health)

Published by each supervisor every `host_report_interval` (30 s) as Prefect Variable `torca_host_<name>`
(name normalised to `[a-z0-9_]`). JSON, ≤ 4 kB **[verify]** (variable value size limit).

| Field | Notes |
|---|---|
| `name`, `version`, `protocol`, `ts` | `ts` is the freshness signal torca controls |
| `capabilities` | list of strings: detected (`os:linux`, `arch:x86_64`, `cpu:24`, `ram_gb:125`, `gpu`, `gpu:nvidia`, `wsl`) plus declared (`large-ram`, `fast-scratch`, any custom string) |
| `runners` | per runner type: `{present, version, authenticated, account}` |
| `routes` | queue names this worker polls |
| `limit`, `running` | slot limit and current job count |
| `guards` | list of `{name, ok, detail}` |
| `scratch` | `{path, free_gb, total_gb}` |
| `accepting` | bool: worker child is running and guards pass |
| `draining` | bool |

`large-ram` and similar soft classes are derived by rule (`ram_gb >= 64`, configurable under `[capabilities.rules]`)
or declared by the operator; torca does not hard-code thresholds.

### 4.5 Outcome (exactly one per job run)

| Outcome | Meaning | Counts as attempt | Prefect terminal state |
|---|---|---|---|
| `success` | agent finished, verify passed (or not configured), branch pushed, PR opened if configured | yes | Completed |
| `no_changes` | agent finished without producing a diff | yes | Completed, name `NoChanges` |
| `task_failed` | agent reported failure, hit max turns/budget, or verify failed with `on_fail = "fail"` | yes | Failed |
| `timeout` | job exceeded `timeout_s`; process group killed | yes | Failed, name `TimedOut` |
| `infra_failure` | clone/push failed, disk full, runner binary crashed, host lost, unknown exception | no (separate infra counter) | Crashed or Failed |
| `quota_exhausted` | provider quota or rate limit that will not clear within `quota.inline_wait_s` | no | Cancelled, name `Deferred` |
| `auth_expired` | agent or forge credentials rejected | no | Cancelled, name `Deferred` |
| `declined` | host guard failed or protocol mismatch before any work | no | Scheduled again (§8.5) or Cancelled, name `Declined` |
| `cancelled` | operator or tracker cancelled | no | Cancelled |

### 4.6 Work item state machine

The adapter maps these to tracker-native states (labels, columns, statuses). Owner = the component allowed to make
the transition.

```mermaid
stateDiagram-v2
  [*] --> ready
  ready --> claimed: T1 claim
  claimed --> running: T2 job accepted
  claimed --> ready: T3 release
  running --> in_review: T4 success with PR
  running --> done: T5 success without gate or PR
  running --> ready: T6 deferred
  running --> claimed: T7 requeue
  running --> blocked: T8 gave up
  in_review --> done: T9 merged
  in_review --> blocked: T10 gate failed
  blocked --> ready: T11 human re-queues
  ready --> [*]: withdrawn by human
  done --> [*]
```

| # | Trigger | Owner | Notes |
|---|---|---|---|
| T1 | intake plan selects the item | intake flow via `TrackerAdapter.claim` + `confirm_claim` | writes run marker with `claim_id` and run number |
| T2 | job flow passed pre-flight (first report event `started`) | report flow | optional for trackers with no separate "running" state |
| T3 | submit failed permanently, or claim is orphaned and the item is no longer eligible, or operator `release` | intake / reconcile / CLI | |
| T4 | outcome `success`, `pr_url` set | report flow | links PR, posts summary |
| T5 | outcome `success` and project has `publish.open_pr = false`, or `no_changes` with `on_no_changes = "done"` | report flow | |
| T6 | outcome `quota_exhausted`, `auth_expired`, `declined` (after max declines → infra) or `cancelled` by operator with `--release` | report flow | run ended with `counted = none`; comment explains |
| T7 | outcome `infra_failure` or retryable `task_failed`/`timeout` with retries left | report / reconcile | `release(to="retry")` ends the run, then `claim` with the next run number; the item never passes through `ready` |
| T8 | retries exhausted, or non-retryable failure | report / reconcile | **a held item is `blocked`, never `ready`**; comment says why and how to re-queue |
| T9 | gate merged the PR, or forge reports PR merged (reconcile) | gate / reconcile | |
| T10 | CI red after gate retries, or merge conflict | gate flow | |
| T11 | a person removes the blocked marker / re-adds the ready label | human, in the tracker | torca never does this on its own; counters restart only with `torca requeue --reset` (writes a reset marker) |

### 4.7 Job state machine

One job = one Prefect flow run of the `job` flow. `phase` is recorded in the ledger and as a Prefect log line.

```mermaid
stateDiagram-v2
  [*] --> submitted
  submitted --> accepted: J1 worker pulled, guards pass
  submitted --> submitted: J2 declined, rescheduled
  submitted --> lost: J3 pending too long
  accepted --> preparing: J4 workspace + clone
  preparing --> agent_running: J5 runner started
  agent_running --> verifying: J6 agent exit ok
  verifying --> publishing: J7 verify done
  publishing --> reported: J8 report run created
  reported --> [*]
  preparing --> reported: J9 failure classified
  agent_running --> reported: J9 failure classified
  verifying --> reported: J9 failure classified
  publishing --> reported: J9 failure classified
  accepted --> lost: J10 lease expired
  preparing --> lost: J10 lease expired
  agent_running --> lost: J10 lease expired
  verifying --> lost: J10 lease expired
  publishing --> lost: J10 lease expired
  lost --> [*]: J11 reconciler reports for it
```

| # | Trigger | Owner | Prefect state |
|---|---|---|---|
| J1 | worker picks run from route queue; job flow's first task runs guards | job flow | Pending → Running |
| J2 | guard fails or protocol mismatch | job flow | Running → Scheduled (`AwaitingRetry`, +`decline_delay_s` with jitter); after `max_declines` → J9 `infra_failure` |
| J3 | run in Pending (claimed by a worker, never started) longer than `pending_timeout_s` (600) | reconcile | set back to Scheduled; counted as a decline |
| J4–J8 | step completion | job flow | Running |
| J9 | any step raises; `classify()` maps to an Outcome | job flow | terminal per §4.5, after creating the report run |
| J10 | host offline > `lease_timeout_s`, or orphan sweep at supervisor start, or Prefect marks the run Crashed (process exited) | reconcile / supervisor / Prefect worker | Crashed |
| J11 | terminal job run without a report run older than `report_grace_s` (120) | reconcile | creates the report run with a synthesised `infra_failure` result |

### 4.8 Budgets and pauses

**Budget** (config, §6.2): scope `global` or `project:<name>`; any of `usd_per_day`, `jobs_per_day`,
`usd_per_month`; `window_tz`. Usage is summed from the ledger (`cost_usd` from reports; jobs counted at submit).
A job whose runner reports no cost is charged `runner.assumed_cost_usd` (default 0) so that job-count budgets still
work for subscriptions. Reaching a budget creates a pause with scope `budget:<scope>` until the window rolls over.

**Pause** (Prefect Variable `torca_pauses`, JSON list; mirrored in ledger history):

| Field | Notes |
|---|---|
| `scope` | `all` \| `project:<p>` \| `runner:<type>` \| `account:<name>` \| `route:<r>` \| `budget:<scope>` |
| `reason` | `quota`, `auth`, `budget`, `manual`, `tracker_down`, `forge_down` |
| `since`, `until` | `until` null = manual resume only |
| `set_by` | `report`, `reconcile`, `cli:<user>@<host>` |
| `auto_resume` | bool; if true, reconcile removes it after `until` (quota, budget) or when a host report shows the runner authenticated (auth) |

A scope `all` pause is also applied as a Prefect work-pool pause so it is visible in the UI and stops workers from
pulling the look-ahead runs. Narrower scopes are enforced by the dispatcher (does not submit) and by the host guard
(declines look-ahead runs already queued).

### 4.9 Ledger (SQLite on the controller)

Tables: `jobs(job_key PK, item_tracker, item_id, project, run, counted, flow_run_id, route, runner, account,
host, phase, outcome, cost_usd, tokens_in, tokens_out, submitted_at, started_at, ended_at, pr_url)`,
`claims(claim_id PK, item…, run, created_at, confirmed, released_at)`,
`pauses_history(…)`, `notifications(dedup_key, last_sent_at, count)`, `audit(ts, actor, action, subject, detail_json)`,
`schema_version`. WAL mode. Rebuildable from Prefect runs (tags + report run parameters) with
`torca ledger rebuild` for as long as Prefect retains those runs.

---

## 5. Interfaces

All plug-ins are discovered through Python entry points (`torca.trackers`, `torca.runners`,
`torca.forges`, `torca.notifiers`, `torca.guards`). A third party ships Linear, Jira or Kanbo support
as a separate package that declares an entry point; config then refers to it by `type = "<entry point name>"`.
Every interface has a conformance test suite in `torca.testing` that an adapter author runs against their
implementation (§12.2).

### 5.1 TrackerAdapter

```python
class ClaimResult(BaseModel):
    ok: bool
    reason: str = ""           # why not, when ok is False (already claimed, not ready, withdrawn)

class TrackerAdapter(Protocol):
    """Access to one tracker instance. Runs only on the controller.

    Implementations must be safe to call again after a crash at any point: every
    write method is idempotent for the same arguments.
    Raise TrackerUnavailable for transport/5xx/rate-limit errors (retried, never
    treated as an answer); raise TrackerError for permanent errors (bad config, 4xx).
    """

    name: str                  # config name of this instance

    def __init__(self, name: str, config: dict, secrets: SecretResolver) -> None: ...

    def list_ready(self, limit: int) -> list[WorkItem]:
        """Items that may start now, best first. Must not return items that carry an
        active torca claim or a blocked marker. Must fill runs, attempts and
        infra_failures from the item's markers."""

    def list_claimed(self) -> list[WorkItem]:
        """Items currently claimed by torca (states claimed, running, in_review).
        Used by reconcile. Must include the active claim_id in item.extra['claim_id']."""

    def get(self, ref: ItemRef) -> WorkItem | None:
        """Current view of one item, or None if it no longer exists."""

    def claim(self, item: WorkItem, claim_id: str, run: int) -> ClaimResult:
        """Move the item to 'claimed' and record a run marker containing claim_id and
        the run number. Allowed from 'ready' and from the retry hold left by
        release(to='retry'). Use the tracker's compare-and-swap if it has one.
        Calling again with the same claim_id returns ok=True without a second marker."""

    def confirm_claim(self, ref: ItemRef, claim_id: str) -> bool:
        """Re-read the item and return True only if claim_id is the winning active
        claim (for trackers without CAS: the earliest marker for this run number).
        Losers must remove their own marker."""

    def set_state(self, ref: ItemRef, state: ItemState, note: str = "") -> None:
        """Map a torca state to the tracker's own (label, column, status)."""

    def comment(self, ref: ItemRef, body_md: str, dedup_key: str) -> None:
        """Post a comment once per dedup_key (embed the key as a hidden marker and
        skip if a comment with it exists)."""

    def link_pr(self, ref: ItemRef, pr_url: str) -> None:
        """Attach the PR to the item (native link if available, else a comment)."""

    def release(self, ref: ItemRef, claim_id: str,
                to: Literal["ready", "blocked", "retry"], reason_md: str,
                counted: Literal["attempt", "infra", "none"]) -> None:
        """End the run that holds claim_id and record how it counts.
        to='ready' for deferrals, to='blocked' when giving up, to='retry' to keep the
        item held by torca (not listed as ready) until the next claim()."""

    def healthcheck(self) -> CheckResult:
        """Cheap authenticated call; used by doctor and by the tracker_down pause."""
```

**Shipped adapters**

| Type | Ready means | Claim | Markers |
|---|---|---|---|
| `github_issues` | open issue with `ready_label` (default `agent`), without `torca:claimed`/`torca:blocked` | add label `torca:claimed`, post marker comment; confirm = lowest comment id among markers of this run number | hidden HTML comments `<!-- torca run=<r> claim=<id> -->` and `<!-- torca end claim=<id> counted=attempt\|infra\|none -->`; counters are derived by counting markers after the last reset marker |
| `file_queue` | entry with `state: ready` in a YAML file (or a directory of YAML files) | rewrite under an exclusive `flock` with a state check (true CAS) | fields in the entry |
| `rest` | generic: `GET {base}/items?state=ready`, `POST {base}/items/{id}/claim` (409 = lost), `POST …/state`, `…/comments`, `…/release`; paths and field mapping configurable; an OpenAPI file ships with the package | server-side CAS expected | server-side |
| `fake` | in-memory or JSON file; scriptable faults | CAS | — |

Webhooks: the controller needs no public ingress. `torca intake --now` (or a Prefect deployment run of `intake`)
triggers an immediate pass; a tracker webhook receiver is optional and out of the core (a 20-line example using
Prefect's `run_deployment` is documented).

### 5.2 Runner

```python
class RunnerRequest(BaseModel):
    job_key: str
    workspace: Path            # repo checkout; the only writable tree the agent should need
    prompt: str
    model: str | None
    budget_usd: float | None
    max_turns: int | None
    timeout_s: int
    allowed_tools: list[str] | None
    env: dict[str, str]        # already scrubbed; runner adds only its own credentials
    log_dir: Path
    extra: dict                # runner-specific options from config

class RunnerResult(BaseModel):
    outcome: Outcome           # success | task_failed | timeout | infra_failure |
                               # quota_exhausted | auth_expired
    detail: str
    summary_md: str = ""
    cost_usd: float | None = None
    tokens_in: int | None = None
    tokens_out: int | None = None
    turns: int | None = None
    quota_resets_at: datetime | None = None
    session_id: str | None = None

class Runner(Protocol):
    """Starts one agent CLI process and classifies how it ended. Runs on pool hosts."""

    type: str                  # "claude_code", "codex_cli", "aider", "openhands", "shell", "fake"

    def __init__(self, config: dict, secrets: SecretResolver) -> None: ...

    def probe(self) -> RunnerProbe:
        """Without spending meaningful quota: is the binary present (version), is it
        authenticated, which account label applies. Result is cached by the caller for
        probe_ttl_s. Used by guards and doctor. It does not report quota state."""

    def build_command(self, req: RunnerRequest) -> Command:
        """argv, stdin text, env additions, cwd. Pure; unit-tested with golden files."""

    def run(self, req: RunnerRequest, proc: ProcessHost) -> RunnerResult:
        """Run the command through proc (which owns process-group creation, timeout,
        kill, sandbox wrapper and log capture), then call classify()."""

    def classify(self, exit_code: int | None, timed_out: bool,
                 stdout_tail: str, stderr_tail: str, parsed: dict | None) -> RunnerResult:
        """Pure function from process evidence to an outcome. Uses the runner's
        pattern table (config-overridable) for quota and auth detection."""
```

`ProcessHost` is provided by the core: starts the command in a new session/process group, streams stdout/stderr to
`log_dir`, enforces `timeout_s` (SIGTERM, 10 s, SIGKILL to the group), applies the sandbox wrapper (§10.3), and
redacts known secret values from captured text.

**Shipped runners**

| Type | Command shape (defaults; all argv templates are config) | Result parsing | Per-job controls |
|---|---|---|---|
| `claude_code` | `claude -p --model {model} --permission-mode {mode} --output-format json [--max-turns N] [--max-budget-usd B] [--allowedTools …]`, prompt on stdin | last JSON object: `is_error`, `subtype`, `result`, `total_cost_usd`, `session_id` | model, budget, turns, tools, permission mode |
| `codex_cli` | `codex exec --model {model} --sandbox workspace-write {prompt}` | exit code + JSON events if enabled | model, sandbox mode |
| `aider` | `aider --yes --no-auto-commits? --model {model} --message-file {file}` | exit code; cost line regex | model |
| `openhands` | headless entry point with task file | exit code; trajectory file | model, max iterations |
| `shell` | `bash -c {cmd}` with `TP_PROMPT_FILE`, `TP_WORKSPACE` in env | exit code; optional last-line JSON `{"outcome": …}` | timeout |
| `fake` | no process; scripted outcomes, sleeps, file writes | script | all |

Flag names of third-party CLIs change; the shipped templates are pinned to tested CLI versions listed in the runner's
docs, and `doctor` warns when the installed version is outside the tested range. Only `claude_code` and `shell` are in
the MVP.

**Classification rules (order matters; first match wins)**

1. `timed_out` → `timeout`.
2. Auth pattern in output or parsed error (e.g. `401`, `invalid api key`, `please run /login`, `authentication`) →
   `auth_expired`.
3. Quota pattern (e.g. `usage limit`, `rate limit`, `429`, `quota`, `overloaded` with no progress) → if a
   retry-after ≤ `quota.inline_wait_s` (default 120) is given, the runner may wait and resume once; else
   `quota_exhausted` with `quota_resets_at` if a time can be parsed.
4. Binary missing, exit 126/127, signal other than ours, unparseable output with non-zero exit → `infra_failure`.
5. Parsed result says error (max turns, budget exceeded, agent-declared failure) or non-zero exit → `task_failed`.
6. Otherwise → `success` (the job flow may still downgrade to `no_changes` or `task_failed` after verify).

Pattern tables live in `torca/runners/patterns/<type>.toml`, are versioned, and can be extended in config
without a release. Every pattern has a fixture in the test suite.

### 5.3 ResultPublisher (forge adapter)

```python
class ResultPublisher(Protocol):
    """Git forge operations. clone/push/open_pr run on pool hosts with a repo-scoped
    token; check_status/merge run on the controller in the gate flow."""

    type: str                  # "github", "gitlab", "gitea", "fake"

    def git_auth(self, repo: RepoRef) -> GitAuth:
        """Credentials for git as an askpass helper or extra header. Must never be
        written into the workspace or its .git/config."""

    def find_pr(self, repo: RepoRef, branch: str) -> PullRequest | None:
        """Existing PR for this head branch (makes open_pr idempotent)."""

    def open_pr(self, repo: RepoRef, branch: str, base: str, title: str,
                body_md: str, draft: bool, labels: list[str]) -> PullRequest:
        """Create the PR, or return the existing one for the same head branch."""

    def comment_pr(self, pr: PullRequest, body_md: str, dedup_key: str) -> None: ...

    def check_status(self, pr: PullRequest) -> ChecksStatus:
        """pending | green | red, plus mergeable flag and failing check names."""

    def merge(self, pr: PullRequest, method: Literal["merge", "squash", "rebase"]) -> MergeResult: ...

    def healthcheck(self, repo: RepoRef) -> CheckResult:
        """Token valid and has exactly the needed rights on this repo."""
```

### 5.4 Notifier

```python
class Notification(BaseModel):
    kind: Literal["job_failed", "item_blocked", "quota_pause", "auth_expired", "resumed",
                  "host_offline", "host_back", "disk_pressure", "budget_reached",
                  "tracker_down", "gate_failed", "doctor_failed"]
    severity: Literal["info", "warning", "error"]
    title: str
    body_md: str
    links: dict[str, str]      # e.g. {"run": "<Prefect UI url>", "item": "...", "pr": "..."}
    dedup_key: str             # same key within cooldown is sent once
    facts: dict[str, str]      # host, project, job_key, ...

class Notifier(Protocol):
    """One delivery channel. Must not raise for delivery failures: return False;
    the caller logs and continues (a broken channel never fails a flow)."""

    type: str                  # "smtp", "ntfy", "slack", "webhook", "stdout", "fake"

    def __init__(self, config: dict, secrets: SecretResolver) -> None: ...
    def send(self, n: Notification) -> bool: ...
    def healthcheck(self) -> CheckResult: ...
```

Routing: `[[notify.rules]]` map `kind`/`severity`/`project` to channels. Dedup and cooldown (default 30 min per
`dedup_key`) are done by the core using the ledger.

### 5.5 Guard

```python
class GuardContext(BaseModel):
    host: HostConfig
    scratch_path: Path
    running_jobs: int
    job: JobSpec | None        # None for the periodic check; set for the per-job pre-flight
    pauses: list[Pause]

class GuardResult(BaseModel):
    name: str
    ok: bool
    detail: str
    hard: bool = True          # hard failure stops intake on this host; soft is reported only

class Guard(Protocol):
    """A local, fast (< 2 s), side-effect-free check on a pool host."""

    name: str
    def check(self, ctx: GuardContext) -> GuardResult: ...
```

**Shipped guards**

| Guard | Fails when | Default |
|---|---|---|
| `disk_free` | free space on scratch < `min_free_gb`, or < `min_free_pct` | 20 GB / 10 % |
| `memory_free` | `MemAvailable` < `min_free_ram_gb` | 4 GB |
| `load` | 1-min load / cores > `max_load_per_core` | 1.5 |
| `runner_present` | binary for a configured runner missing or outside tested versions (soft) | — |
| `runner_auth` | `Runner.probe()` not authenticated (hard for that runner type only) | — |
| `pause` | a pause covers this host's runner account, the job's project or `all` | — |
| `capabilities` | job `requires` ⊄ host capabilities (job only) | — |
| `protocol` | job `protocol` major not supported (job only) | — |
| `stop_file` | `<state_dir>/stop` exists (local manual drain) | — |
| `clock` | clock differs from Prefect server by > 60 s (soft) | — |

Guards run at two points: **periodically** in the supervisor (every 30 s; a hard failure with no running jobs stops
the Prefect worker child so the host stops pulling, and restarts it when guards pass) and **per job** as the first
task of the job flow (failure → decline, §8.5).

---

## 6. Configuration

### 6.1 Format: TOML

TOML is chosen over YAML because: a parser is in the standard library (`tomllib`); values are typed without YAML's
implicit conversions (`no`, `on`, `1.10`); it is the format Python users already edit (`pyproject.toml`); and
duplicate keys are an error. Its weakness, verbose deep nesting, is avoided by keeping the schema at most three
levels deep. The schema is a set of Pydantic models; `torca config schema` prints JSON Schema for editors.

Files:

| File | Where | Purpose |
|---|---|---|
| `torca.toml` | controller: `/etc/torca/` or `~/.config/torca/`; ideally a git repo | the installation: Prefect, trackers, forges, runners, routes, projects, budgets, notifications |
| `projects/*.toml` | next to it | optional one file per project, merged into `[projects.<name>]` |
| `host.toml` | each pool host | host-local facts only: name, scratch path, slot limit, declared capabilities, secret sources, runner accounts |
| `.torca.toml` | in a target repo (optional) | repo-level hints. Only keys on the allow-list `repo_overridable` are read (default: `verify.commands`, `cleanup.rebuildable`, `prompt.append`). Budgets, runners, tools, secrets and routing can never be set from a repo. |

Pool hosts do not need `torca.toml`: everything a job needs is in the JobSpec. Precedence for a job:
built-in defaults < `[defaults]` < `[projects.<p>]` < matching `[[projects.<p>.rules]]` in order < allow-listed
`.torca.toml` keys.

Secrets are never values in these files; they are **secret references** (§10.2): `env:NAME`, `file:/path`,
`keyring:service/user`, `prefect:secret/<block-name>`, `cmd:<command>`.

### 6.2 Full example: `torca.toml`

```toml
version = "torca/1"            # required; migrations key off this

[prefect]
api_url   = "http://controller.internal:4200/api"   # env PREFECT_API_URL wins
api_key   = ""                      # secret ref; only for Prefect Cloud or an auth proxy
pool      = "torca"            # one work pool, type "process"
ui_url    = "http://controller.internal:4200"       # used in notification links

[controller]
poll_interval_s      = 30           # intake pass schedule
reconcile_interval_s = 60
lookahead            = 2            # unstarted runs kept per route queue (D2)
max_claims_per_pass  = 10
ledger_path          = "/var/lib/torca/ledger.db"
lease_timeout_s      = 300          # host offline this long => its runs are requeued
pending_timeout_s    = 600
report_grace_s       = 120
claim_grace_s        = 120          # orphan claim older than this is repaired

# ---------------------------------------------------------------- trackers
[trackers.gh]
type        = "github_issues"
repos       = ["example-org/api", "example-org/web"]
ready_label = "agent"
token       = "env:TP_GITHUB_TRACKER_TOKEN"   # issues:write on those repos only

[trackers.local]
type = "file_queue"
path = "/var/lib/torca/queue.yaml"

# ---------------------------------------------------------------- forges
[forges.github]
type  = "github"
token = "host:forge_github"         # resolved from each host's [secrets] table

# ---------------------------------------------------------------- runners
[runners.claude]
type             = "claude_code"
default_model    = "sonnet"
permission_mode  = "auto"
max_turns        = 200
assumed_cost_usd = 0.0              # charged to budgets when the CLI reports no cost
probe_ttl_s      = 600
# extra quota patterns in addition to the shipped table
quota_patterns   = []

[runners.sh]
type = "shell"

[quota]
inline_wait_s      = 120            # wait in place for short rate limits
default_pause      = "30m"          # when no reset time can be parsed
max_pause          = "6h"           # cap for doubled pauses
auto_resume        = true
on_quota_partial   = "wip_branch"   # or "discard"

# ---------------------------------------------------------------- routes (one Prefect work queue each)
[routes.default]
requires = ["os:linux"]
priority = 10                       # Prefect queue priority: lower number is polled first

[routes.gpu]
requires = ["os:linux", "gpu"]
priority = 1

[routes.large-ram]
requires = ["os:linux", "large-ram"]
priority = 2

[capabilities.rules]                # derive soft capabilities from detected facts
large-ram    = "ram_gb >= 64"
many-cores   = "cpu >= 16"

# ---------------------------------------------------------------- defaults for every job
[defaults]
runner        = "claude"
route         = "default"
priority      = 50
timeout_s     = 7200
budget_usd    = 5.0
allowed_tools = []                  # empty = runner default

[defaults.retry]
task_attempts   = 1                 # total counted attempts per ticket (1 = no retry)
infra_attempts  = 3
infra_backoff_s = [60, 300, 900]
max_declines    = 5
decline_delay_s = 90

[defaults.verify]
commands  = []                      # e.g. ["make test"]
timeout_s = 1800
on_fail   = "draft_pr"              # "draft_pr" | "fail" | "ignore"

[defaults.publish]
open_pr       = true
draft         = false
branch_prefix = "tp"
pr_labels     = ["agent"]
on_no_changes = "blocked"           # "blocked" | "done"

[defaults.cleanup]
rebuildable       = ["node_modules", ".venv", "venv", "target", "dist", "build",
                     ".next", ".tox", "__pycache__", ".gradle", ".cache"]
delete_repo_on    = ["success", "no_changes"]   # other outcomes keep the checkout for keep_failed_h
keep_failed_h     = 48
keep_logs_days    = 14
archive_path      = ""              # e.g. "/tank/torca-archive"; empty = no archive
archive_after_days = 2
max_workspace_gb  = 40              # a job exceeding this is killed (infra_failure)

[defaults.prompt]
template = """
You are working on ticket {item.id}: {item.title}

{item.body}

Work in the current directory (a fresh clone of {repo.slug}, branch {branch}).
Commit your changes locally. Do not push. Do not open a pull request.
Finish with a short summary of what you changed and how you tested it.
"""
append = ""

# ---------------------------------------------------------------- projects
[projects.api]
tracker     = "gh"
match       = { repo = "example-org/api" }     # which tracker items belong here
forge       = "github"
repo        = "example-org/api"
base_branch = "main"
weight      = 2                     # fair-share weight (default 1)
max_running = 4

[projects.api.budget]
usd_per_day  = 40
jobs_per_day = 30

[projects.api.verify]
commands = ["uv sync", "uv run pytest -q"]

[[projects.api.rules]]              # first-to-last; later rules override earlier
when   = { labels_any = ["needs-gpu"] }
set    = { route = "gpu" }

[[projects.api.rules]]
when   = { labels_any = ["hard", "architecture"] }
set    = { model = "opus", budget_usd = 15, timeout_s = 14400 }

[[projects.api.rules]]
when   = { labels_any = ["p0"] }
set    = { priority = 90 }

[projects.web]
tracker = "gh"
match   = { repo = "example-org/web" }
forge   = "github"
repo    = "example-org/web"

[projects.web.cleanup]
rebuildable = ["node_modules", ".next", "dist"]

# ---------------------------------------------------------------- budgets
[budget.global]
usd_per_day  = 100
jobs_per_day = 80
window_tz    = "UTC"

# ---------------------------------------------------------------- gate (optional stage)
[gate]
enabled        = false
merge_method   = "squash"
required       = "forge"            # "forge" = branch protection decides; or a list of check names
ci_timeout_s   = 3600
on_red         = "blocked"          # or "rerun_agent" (later)

# ---------------------------------------------------------------- notifications
[notify.channels.phone]
type  = "ntfy"
url   = "https://ntfy.example.internal/agents"
token = "env:TP_NTFY_TOKEN"

[notify.channels.mail]
type     = "smtp"
host     = "smtp.example.internal"
port     = 587
from     = "torca@example.internal"
to       = ["ops@example.internal"]
password = "file:/etc/torca/secrets/smtp"

[[notify.rules]]
kinds    = ["quota_pause", "auth_expired", "host_offline", "disk_pressure", "budget_reached", "tracker_down"]
channels = ["phone", "mail"]

[[notify.rules]]
kinds    = ["item_blocked", "gate_failed"]
channels = ["mail"]
cooldown = "30m"

[metrics]
listen = "127.0.0.1:9108"           # Prometheus text endpoint on the controller; "" = off
```

### 6.3 Full example: `host.toml`

```toml
version = "torca/1"
name    = "cpu-host-1"              # default: hostname; must be unique in the pool

[prefect]
api_url = "http://controller.internal:4200/api"

[worker]
limit        = 4                    # concurrent jobs on this host
scratch      = "/scratch/torca"     # per-job workspaces live here
state_dir    = "~/.local/state/torca"
routes       = "auto"               # or an explicit list of route names
capabilities = ["fast-scratch"]     # declared, added to detected ones
deny_capabilities = []              # remove a detected capability (e.g. keep a GPU for other use)

[guards]
min_free_gb       = 30
min_free_pct      = 10
min_free_ram_gb   = 6
max_load_per_core = 1.5

[runners.claude]
account = "main"                    # quota scope label; hosts sharing a subscription share the label
credentials = "login"               # "login" = CLI's own stored login; or a secret ref for an API key

[secrets]                           # names referenced as "host:<name>" from torca.toml
forge_github = "file:~/.config/torca/secrets/github_token"

[sandbox]
mode = "runner"                     # "none" | "runner" | "bwrap" | "systemd" (see 10.3)

[archive]
path = "/tank/torca-archive"   # overrides defaults.cleanup.archive_path on this host
```

### 6.4 Validation and migrations

- `torca config validate` checks: schema; every reference resolves (tracker, forge, runner, route, channel);
  every project's default route is satisfiable in principle; rule keys are known; secret refs are syntactically
  valid (not resolved); unknown keys are errors.
- `version` is `torca/<n>`. Additive changes keep `n`. A breaking change raises `n` and ships a migration
  function `n → n+1`. `torca config migrate [--write]` prints a diff or rewrites the file, keeping a
  `.bak-<n>` copy. The tool refuses to run with a newer config version than it knows and offers to migrate an older
  one.
- The ledger has its own `schema_version` with forward migrations run by `torca controller upgrade`.

---

## 7. CLI

`torca [--config PATH] [--host-config PATH] [--json] [-v|-q] <command>`. All commands support `--json` for
machine-readable output.

**Exit codes (all commands)**

| Code | Meaning |
|---|---|
| 0 | success |
| 1 | operation failed (details on stderr) |
| 2 | usage error or invalid configuration |
| 3 | Prefect API unreachable or rejected credentials |
| 4 | one or more checks failed (`doctor`, `config validate`) |
| 5 | refused by policy: paused, over budget, or would duplicate an active job |
| 6 | named object not found (item, job, host) |
| 7 | partial success (some hosts/items failed) |
| 130 | interrupted |

**Commands**

| Command | Flags | What it does |
|---|---|---|
| `init` | `--dir PATH`, `--with-server` (install a local Prefect server unit, SQLite), `--api-url URL`, `--tracker github_issues\|file_queue`, `--non-interactive` | writes a commented `torca.toml`, validates, runs `controller apply` |
| `controller apply` | `--dry-run` | idempotently creates/updates the work pool, route queues, `control` queue, deployments, schedules, optional automations, the pauses variable (§8) |
| `controller install` / `uninstall` | `--user\|--system` | installs the controller worker unit (and server unit if `--with-server` was used) |
| `controller upgrade` | | migrates ledger, re-applies deployments |
| `worker install` | `--api-url URL` (required first time), `--name N`, `--limit N`, `--scratch PATH`, `--capability C` (repeatable), `--routes auto\|r1,r2`, `--user\|--system`, `--no-start`, `--print-unit` | the **one bootstrap command** for a new host: writes `host.toml`, detects capabilities, runs `doctor --host`, installs and starts `torca-worker.service` and `torca-janitor.timer` |
| `worker run` | `--once` (run guards and report once, for tests) | the supervisor foreground process (what the unit executes) |
| `worker drain` | `--wait [TIMEOUT]`, `--undrain` | stop taking work; with `--wait` return when running jobs are done |
| `worker uninstall` | `--purge` (delete scratch and state) | drain, stop, remove units, delete the host report variable |
| `worker upgrade` | `--version V` | drain → upgrade package → doctor → undrain; rolls back the package if doctor fails |
| `doctor` | `--host` (this host only), `--all` (controller: whole installation), `--fix` (safe fixes only: create dirs, queues), `--probe-runner` (spend one minimal agent call) | prints a check table; exit 4 on any failed hard check |
| `submit` | `--project P` (required), one of `--item TRACKER:ID` \| `--title T --body-file F` \| `--prompt-file F`; `--runner R`, `--model M`, `--route R`, `--budget USD`, `--timeout S`, `--priority N`, `--no-pr`, `--wait`, `--force` (ignore pause/budget) | `--item` claims and dispatches a tracker item now; the other forms create an ad-hoc item in the `file_queue` tracker named by `controller.adhoc_tracker`. With `--wait`, exit code reflects the outcome (0 success, 1 other, 5 deferred) |
| `pause` | `--scope all\|project:P\|runner:R\|account:A\|route:R` (default `all`), `--for DURATION`, `--reason TEXT` | adds a manual pause; running jobs continue |
| `resume` | `--scope …` (default: all pauses), `--force` | removes pauses; refuses (exit 5) to lift an `auth` pause while no host reports that runner authenticated, unless `--force` |
| `status` | `--watch`, `--project P`, `--hosts`, `--queue`, `--budgets` | pauses, per-route queue depth, running jobs (host, item, phase, age), hosts (accepting, slots, disk), budgets used |
| `jobs` | `list [--state S] [--since D]`, `show JOB`, `cancel JOB [--release]`, `logs JOB` (prints Prefect logs and the host log path) | |
| `requeue` | `ITEM`, `--reset` (clear attempt counter) | move a blocked item back to ready through the adapter |
| `release` | `ITEM` | drop an active claim without running |
| `intake` | `--now`, `--dry-run` (print the plan and the reason each item waits) | one dispatcher pass |
| `janitor` | `--dry-run`, `--aggressive` (ignore retention, keep only running jobs) | cleanup on this host |
| `config` | `validate`, `schema`, `migrate [--write]`, `show --resolved [--project P]` | |
| `ledger` | `rebuild`, `export --since D`, `audit --since D [--actor A]` | |

`intake --dry-run` is the answer to "why did my ticket not start": it prints, per item, the first blocking reason
(`paused: account:main until 15:00`, `budget: project api 30/30 jobs`, `no host online for route gpu`,
`look-ahead full`, `fair share: project web is behind`).

---

## 8. Prefect mapping

### 8.1 Objects created by `controller apply`

| Prefect object | Name | Settings | Why |
|---|---|---|---|
| Work pool | `torca` (type `process`) | optional pool concurrency limit = `controller.max_running_total` | one pool for everything; `process` needs no containers and exists in OSS. Paused for scope-`all` pauses. |
| Work queue | one per route: `default`, `gpu`, … | `priority` from `[routes.*]`; no queue concurrency limit | capability routing (D1). Scarce routes get a lower number so a GPU host takes GPU work before default work. |
| Work queue | `control` | priority 0 | controller-only flows; only the controller worker polls it |
| Deployment | `job/pool` | flow `torca.flows.job:job`; no schedule; parameters schema enforced; default queue `default` | one deployment for all jobs; the route is chosen per run with `work_queue_name` |
| Deployment | `intake/control` | interval schedule `poll_interval_s`; **deployment concurrency limit 1**, collision strategy `CANCEL_NEW` **[verify]** | exactly one dispatcher pass at a time |
| Deployment | `reconcile/control` | interval `reconcile_interval_s`; concurrency limit 1 | |
| Deployment | `report/control` | no schedule; flow retries 5 with backoff (tracker may be down) | one run per finished job |
| Deployment | `gate/control` | no schedule; concurrency limit 1, collision strategy `ENQUEUE` **[verify]** | serial merge gate |
| Variable | `torca_pauses` | JSON list | shared pause state readable by every host |
| Variable | `torca_host_<name>` | JSON, written by each supervisor | host registry and health |
| Variable | `torca_install` | `{config_version, protocol, min_worker_version}` | lets `doctor --host` detect version skew |
| Global concurrency limit (optional) | `torca-account-<name>` | limit = `runners.<r>.max_concurrent` | hard cap of simultaneous sessions per provider account, acquired in the job flow; off by default (§8.9) |
| Automations (optional) | `torca-zombie-runs`, `torca-pool-not-ready` | see 8.6 | defence in depth; never the only mechanism |

### 8.2 How code reaches hosts

There is no code storage and no image. Every host has the `torca` package installed; deployments reference
flows by **module entrypoint** (`torca.flows.job:job`) with no pull steps, so the worker's subprocess imports the
flow from the installed package **[verify]**. Consequences: hosts can run slightly different package versions during
an upgrade; compatibility is guarded by `JobSpec.protocol` (a host that does not support the payload's major version
declines). Fallback if module entrypoints are not usable for process pools in the pinned Prefect version: the
deployment's pull step is `prefect.deployments.steps.set_working_directory` to a fixed path
(`~/.local/share/torca/flows`) into which `worker install` writes a three-line shim file per flow.

### 8.3 Submitting a job

```python
flow_run = run_deployment(
    name="job/pool",
    parameters={"spec": spec.model_dump(mode="json")},
    idempotency_key=spec.job_key,              # D3
    work_queue_name=spec.route,                # D1
    flow_run_name=f"{spec.project}:{spec.item.id}:r{run}",
    tags=["torca", f"torca-project:{spec.project}", f"torca-item:{tracker}/{item_id}",
          f"torca-key:{spec.job_key}", f"torca-runner:{spec.runner.type}",
          f"torca-account:{account}", f"torca-route:{spec.route}"],
    timeout=0,                                 # do not wait
    as_subflow=False,
)
```

The job flow adds `torca-host:<name>` to its own run when it starts (`client.update_flow_run(tags=…)`) so that the UI
and the reconciler can filter by host. If updating tags on a running flow run is not possible in the pinned version
**[verify]**, the host is read from the supervisor's host report (`running: [job_key…]`) instead.

### 8.4 Dispatcher algorithm (the `plan()` pure function)

Inputs: ready items (from adapters), active pauses, budget usage, per-route counts of unstarted runs
(Scheduled/Pending) and running runs, host reports, project weights. Output: an ordered list of `(item, JobSpec)` to
claim and submit, and a wait reason for every other item.

1. Drop items covered by a pause (project, runner, account, route, all) or an exhausted budget → reason.
2. Resolve each item's JobSpec (rules), hence its route.
3. For each route: `capacity = lookahead − unstarted(route)`. If no fresh host report (`ts` within 3 intervals,
   `accepting`) lists the route, `capacity = 0` and the reason is `no host online for route` (items stay ready in
   the tracker; a notification fires once if this lasts longer than `route_starved_after_s`).
4. Fill capacity per route by **weighted fair share with priority**: repeatedly take the project with the lowest
   `(running + unstarted + picked) / weight` among projects that have candidates on this route and are below
   `max_running`; from that project take the highest `priority`, then the oldest `created_at`, then the lowest id.
   Items with `priority ≥ controller.urgent_priority` (default 90) are taken first regardless of share.
5. Cap the total at `max_claims_per_pass`.

`plan()` has no I/O and is covered by table-driven unit tests and a property test (never exceeds capacity; never
returns a paused item; deterministic for equal input).

Why look-ahead instead of submitting everything: workers pull when they have a free slot, so a queue holding
`lookahead` unstarted runs is enough to keep every host busy as long as the dispatcher refills each pass.
Throughput ceiling is `lookahead × routes / poll_interval`; the report flow also triggers an immediate intake pass
after each finished job so that freed slots are refilled within seconds. Operators with many hosts raise `lookahead`.

### 8.5 Worker side

- Unit `torca-worker.service` runs `torca worker run` (the supervisor). The supervisor starts
  `prefect worker start --pool torca --type process --name <host> --limit <limit> --work-queue <r1>
  --work-queue <r2> …` as a child and restarts it if it exits.
- **Per-worker concurrency** is the worker's `--limit`.
- **Liveness** is Prefect's worker heartbeat (worker `last_heartbeat_time`, status ONLINE/OFFLINE) plus the
  supervisor's host report `ts`. The reconciler treats a host as lost when both are older than `lease_timeout_s`.
- **Declining work.** A Prefect worker cannot refuse a run before pulling it. Therefore: (a) the supervisor stops the
  worker child when a hard guard fails and no job is running, so the host shows OFFLINE and pulls nothing; (b) if a
  run is pulled anyway, the job flow's first task runs the guards and on failure sets its own run back to a
  Scheduled state (`AwaitingRetry`, `scheduled_time = now + decline_delay_s ± 30 %`) and exits — the same transition
  the UI's Retry button performs **[verify]**. Declines are counted in a tag `torca-declines:<n>`; at `max_declines` the
  job ends as `infra_failure`.
- **Draining**: `worker drain` writes `<state_dir>/stop`; the `stop_file` guard fails; the supervisor stops the
  worker child once running jobs finish.
- **Orphan sweep** at supervisor start: any job run tagged `torca-host:<me>` that is Running or Pending cannot be alive
  (its process belonged to the previous service instance) and is set to Crashed.

### 8.6 Automations (optional, where available)

Automations and custom events exist in the OSS server in Prefect 3 **[verify exact trigger/action set]**.
torca does not depend on them; the reconciler implements the same logic by polling. When available,
`controller apply --with-automations` adds:

| Automation | Trigger | Action |
|---|---|---|
| `torca-zombie-runs` | proactive: no `prefect.flow-run.heartbeat` event for a Running `torca` run within 3 × heartbeat interval (requires `PREFECT_RUNNER_HEARTBEAT_FREQUENCY` on hosts) | change flow run state to Crashed |
| `torca-pool-not-ready` | work pool or `control` queue becomes not ready | run `reconcile/control` now |
| `torca-report-failed` | a `report` run enters Failed after retries | send notification via a Prefect notification block (independent path for "the notifier itself is broken") |

### 8.7 Retries, results, logs

- **Flow retries** are used only for the `report` flow (idempotent, depends on external services). The `job` flow
  has `retries=0`: re-running an agent is a policy decision made by the report flow from the outcome table (§9), not
  a blind retry in the same process on the same host.
- **Task retries** inside the job flow: `clone` and `push` (3 tries, exponential backoff, network errors only).
- **Result storage**: `persist_result=False` everywhere. Hosts share no filesystem, so Prefect result storage would
  need extra infrastructure. The JobResult is passed as the parameter of the `report` run (stored in the Prefect
  database), with idempotency key `report:<job_key>`.
- **Logs**: the job flow logs phase changes and a redacted tail (last 100 lines) of agent output to Prefect. Full
  agent output stays in the host workspace (`logs/agent.log`, `logs/job.jsonl`). A Markdown artifact per job carries
  the summary, PR link, cost and log path.

### 8.8 Where Prefect is not enough

| Gap | What torca adds |
|---|---|
| No capability matching between runs and workers | routes = queues; supervisor subscribes by capability; `capabilities` guard double-checks |
| No fair share or cross-queue priority policy | `plan()` in the dispatcher with late binding |
| A worker cannot refuse work based on local health | supervisor stops the worker child; in-flow decline |
| A run whose host vanished stays Running; crashed runs are not re-queued automatically | reconciler lease check, orphan sweep, requeue as a new attempt |
| No notion of external claims; idempotency keys only cover the Prefect side | claim/confirm protocol and orphan-claim repair |
| No money or quota awareness | budgets, pauses, outcome classification |
| No per-host disk management | janitor |
| Process workers give no isolation | sandbox wrapper, scrubbed environment (§10) |

### 8.9 Assumptions to verify in the M0 spike, with fallbacks

| # | Assumption | Fallback if false |
|---|---|---|
| V1 | Deployment entrypoint can be a module path with no pull steps on a process pool | shim directory + `set_working_directory` pull step (§8.2) |
| V2 | `run_deployment(work_queue_name=…, idempotency_key=…)` returns the existing run on a repeated key | query runs by tag `torca-key:` before submit (still racy across controllers, but claim/confirm covers it) |
| V3 | Deployment `concurrency_limit` with collision strategy is available in OSS | intake/reconcile take a Prefect global concurrency limit of 1 at flow start and exit if unavailable; gate uses the same with waiting |
| V4 | A flow can set its own run from Running to a Scheduled state and a worker will pick it up again | end the run as Cancelled/`Declined`, report `declined`, dispatcher resubmits under the next run number |
| V5 | `client.update_flow_run(tags=…)` works on a running flow run | host taken from host report |
| V6 | Variables accept JSON values of ≥ 4 kB | split host report into two variables, or store reports in the ledger via a `host-report` control flow |
| V7 | Worker list API exposes `last_heartbeat_time`/status per worker | rely on host report `ts` alone |
| V8 | Global concurrency slots are released when the holder dies (lease-based) | keep GCL off (default); dispatcher counting is the only cap |
| V9 | Flow-run heartbeat events + proactive automations in OSS | reconciler only (already the primary path) |
| V10 | Pausing a work pool stops workers from receiving scheduled runs | scope-`all` pause enforced by dispatcher + `pause` guard only |
| V11 | Process worker reports Crashed when the flow-run subprocess is killed | reconciler: Running run on a live host whose host report does not list the job for > 2 intervals → Crashed |

**Prefect Cloud** works unchanged (set `prefect.api_url` and `api_key`); push/managed pools are not used.

---

## 9. Failure handling

### 9.1 Retry policy

| Failure class (outcome) | Detected by | Retry? | Backoff | Counts as attempt | Ticket state after | Pause | Notify |
|---|---|---|---|---|---|---|---|
| `success` | job flow | — | — | yes | `in_review` / `done` | — | no |
| `no_changes` | job flow (`git status` clean, no new commits) | no | — | yes | `blocked` (or `done` per config), comment with agent summary | — | `item_blocked` |
| `task_failed` | runner classify, or verify with `on_fail="fail"` | until `task_attempts` used (default 1 = no retry) | none; new host preferred (previous host recorded in the JobSpec as a soft anti-affinity hint, ignored if it is the only host) | yes | retry: `claimed`; exhausted: `blocked` | — | `item_blocked` when exhausted |
| `timeout` | ProcessHost | same as `task_failed` | — | yes | same | — | same |
| verify failed, `on_fail="draft_pr"` | job flow | no | — | yes | `in_review` with draft PR, comment includes test tail | — | no |
| `infra_failure` (clone/push/network/disk/binary/unknown exception) | job flow classify | until `infra_attempts` (3) | 60 s, 5 min, 15 min | no | retry: `claimed`; exhausted: `blocked` | — | `job_failed` when exhausted |
| host lost / worker crashed (lease) | reconciler, orphan sweep | as `infra_failure` | immediate first time | no | `claimed` | — | `host_offline` once per host |
| `quota_exhausted` | runner classify | yes, unlimited | until `resets_at` or `default_pause`; doubled on each immediate repeat | no | `ready` (released) | `account:<a>` | `quota_pause`, later `resumed` |
| `auth_expired` (agent) | runner classify, `runner_auth` guard | after resume | until a host report shows `runner_auth` passing again (hosts re-probe every `probe_ttl_s`), or manual `resume` | no | `ready` (released) | `account:<a>` on that host only if credentials are per host (`login`), else account-wide | `auth_expired` |
| `auth_expired` (forge token) | clone/push 401/403 | after resume | manual | no | `ready`; if work exists, checkout is kept `keep_failed_h` | `project:<p>` | `auth_expired` |
| `declined` (guard/protocol) | job flow | yes, up to `max_declines` (5), then treated as `infra_failure` | `decline_delay_s` ±30 % | no | unchanged (`claimed`) | — | only via guard notifications |
| budget reached | dispatcher | when window rolls | — | — | stays `ready` | `budget:<scope>` | `budget_reached` once per window |
| tracker unavailable | adapter raises `TrackerUnavailable` | intake: next pass; report: flow retries 5× (30 s → 30 min), then the run stays Failed and reconcile re-creates it each hour | exponential | — | unchanged | `tracker_down` (intake for that tracker only) after 3 failed passes | `tracker_down` |
| forge unavailable at push | job flow | task retries 3×, then `infra_failure` | 10 s, 60 s, 5 min | no | per `infra_failure`; checkout kept | after 3 jobs in a row: `project:<p>` pause 15 min | `job_failed` |
| report run missing | reconciler | creates it | — | — | — | — | no |
| orphan claim (claimed, no run) | reconciler after `claim_grace_s` | resubmits with the same key | — | — | `claimed` | — | no |
| disk full during job | `max_workspace_gb` watcher or ENOSPC | as `infra_failure`, and the host's `disk_free` guard stops intake | — | no | `claimed` | host stops accepting | `disk_pressure` |
| `cancelled` by operator | CLI | no | — | no | `ready` with `--release`, else `blocked` | — | no |
| ticket withdrawn while running (label removed, closed) | reconciler compares `get()` | cancels the run | — | — | left as the human set it | — | no |

Rule that follows from the table: **only `task_failed`, `timeout` and `no_changes` can make a ticket `blocked` on their
own; quota, auth, decline, tracker and budget conditions never do.**

### 9.2 Lease and fencing

- A job's lease is held implicitly by its host being alive: worker heartbeat (Prefect) or host report `ts`
  (torca) newer than `lease_timeout_s`.
- When the lease expires the reconciler marks the run Crashed and requeues the item as a new run with the next run number, hence a new branch (`tp/42/r2`), so two runs never push
  to the same ref.
- **Fencing check**: immediately before `push` and before `open_pr`, the job flow reads its own flow-run state from
  the Prefect API. If the state is not Running, or the API cannot be reached within 60 s, it stops without pushing,
  keeps the workspace for `keep_failed_h`, and logs `fenced`. A partitioned host therefore cannot publish stale work
  after its job was reassigned.
- Remaining window: a host that is partitioned from the controller but can reach both the Prefect API and the forge
  is, by definition, not partitioned from Prefect; its heartbeat is fresh and its lease is not expired.

### 9.3 Controller and server failures

| Failure | Effect | Recovery |
|---|---|---|
| Controller worker down | no intake, no reports; running jobs continue and finish; report runs queue up | unit restarts; queued report runs execute; reconcile repairs the rest |
| Prefect server down | workers cannot poll; running agents continue; job flows retry API calls for up to `api_grace_s` (600) at the end, then keep the workspace and exit | on return: orphan sweep / reconciler classify unfinished runs; fenced jobs are re-run |
| Ledger lost | budgets and audit history lost | `ledger rebuild` from Prefect; restore from backup |
| Crash between `claim` and `run_deployment` | orphan claim | reconciler resubmits with the same idempotency key after `claim_grace_s` |
| Crash between `run_deployment` and ledger write | run exists, ledger row missing | reconciler inserts the row from run tags |

---

## 10. Security model

### 10.1 Trust boundaries

- **Trusted**: operators; the controller; pool hosts (any pool host can run arbitrary code as the worker user and can
  read that host's secrets).
- **Semi-trusted**: target repositories (their build and test scripts run on hosts).
- **Untrusted**: ticket text, repository content as seen by the agent, agent behaviour (prompt injection), agent
  output.
- The Prefect OSS server has no authentication. It must listen only on a private interface (LAN, VPN/tailnet, or
  localhost behind an authenticating reverse proxy). Anyone who can reach the API can submit jobs and read ticket
  text. `doctor` fails if the API URL resolves to a public address without `prefect.api_key` or
  `prefect.allow_public = true`.

### 10.2 Secrets

- A secret reference is resolved at the moment of use, on the machine that uses it, and never serialised.
  Sources: `env:`, `file:` (must be mode 0600 and owned by the service user, else refused), `keyring:` (Secret
  Service / macOS Keychain via the `keyring` package), `prefect:secret/<name>` (Secret block; note: readable by
  anyone with API access on OSS), `cmd:` (stdout of a command, e.g. a password manager CLI), and `host:<name>`
  (indirection to the host's own `[secrets]` table).
- JobSpec, JobResult, Prefect parameters, tags, logs, artifacts and the ledger contain no secrets. A unit test walks
  the models and fails on any field of type `SecretStr`; a runtime redactor replaces every resolved secret value (and
  common token shapes) in text leaving a host.
- Token scopes (documented per adapter and checked by `doctor` where the API allows):

| Token | Lives on | Minimum scope |
|---|---|---|
| Tracker | controller | read/write issues (labels, comments) on configured repos/projects only |
| Forge (job) | pool hosts | contents read/write and pull-request write on configured repos; no admin, no workflow edit, no merge |
| Forge (gate) | controller | pull-request merge on configured repos |
| Agent provider | pool hosts | the CLI's own login or an API key with a spend limit |
| Notifier | controller | send only |

- Workspaces never receive `.env*`, key files or credential helpers: the workspace is a fresh clone (only tracked
  files), git credentials are supplied per command via `GIT_ASKPASS`/`http.extraHeader` in the process environment,
  the remote URL is stored without credentials, and the job flow fails (`infra_failure`) if the clone step finds a
  credential in `.git/config`. Push refuses if the diff adds a file matching `secrets.deny_globs`
  (default `.env*`, `*.pem`, `id_*`, `*.key`, `credentials*.json`) unless the project allows it.

### 10.3 Agent sandboxing

The agent and the verify commands run through `ProcessHost` with:

- cwd = workspace; `HOME` = a per-job directory unless the runner needs the real home for its login (then only the
  runner's credential directory is exposed, read-only where the sandbox allows);
- an **allow-list environment**: `PATH`, `LANG`, `TERM`, `TMPDIR` (inside the job directory), runner credentials,
  and variables named in `runner.pass_env`. Everything else, including forge and tracker tokens, Prefect API
  settings and `SSH_AUTH_SOCK`, is removed;
- sandbox `mode`:

| Mode | Mechanism | Guarantees |
|---|---|---|
| `none` | cwd + scrubbed env only | no file-system isolation; for trusted repos only |
| `runner` (default) | the agent CLI's own sandbox/permission features, configured by the runner (permission mode, allowed tools, workspace-write sandbox) | as strong as the CLI; verify commands are **not** covered |
| `bwrap` | bubblewrap: read-only root, writable workspace and job tmp, runner credential dir bound read-only, new PID namespace, network on | file-system isolation for agent and verify commands; Linux only |
| `systemd` | `systemd-run --user --scope` with `MemoryMax`, `CPUQuota`, `TasksMax` | resource limits; combine with `bwrap` |

A container-per-job mode (Prefect `docker` pool type) is a later milestone. `doctor` reports the effective mode per
host; a project can demand a minimum with `projects.<p>.min_sandbox`, enforced by the `capabilities` guard
(`sandbox:bwrap` is a capability).

### 10.4 Threats and mitigations

| # | Threat | Mitigation |
|---|---|---|
| S1 | Prompt injection in a ticket or repo file makes the agent exfiltrate secrets | agent has no forge/tracker tokens (D5), scrubbed env, sandbox, no `.env*` in workspace; provider credential is the residual exposure — use spend-limited keys |
| S2 | Agent pushes malicious code straight to a protected branch | agent cannot push; job flow pushes only `tp/…` branches; forge token has no merge right; humans or the gate (with branch protection) merge |
| S3 | Untrusted person files a ticket to get code executed on hosts | adapters only list items whose **ready marker was applied by an allowed actor** (`trackers.<t>.allowed_actors` or "has write access"; GitHub: label events' actor); default deny for public repos |
| S4 | Malicious `.torca.toml` in a repo raises budget or changes commands | allow-list of overridable keys; verify commands from the repo are off unless `repo_overridable` includes them |
| S5 | Secrets leak into Prefect logs, PR text or tracker comments | redactor on every outbound text; summary size limits; deny-globs on push |
| S6 | Anyone on the network submits jobs through the unauthenticated Prefect API | private bind address; doctor check; optional reverse proxy with auth; job flow rejects specs whose `repo.slug` is not in the host's allow-list (`host.toml: allowed_repos`, default: any — set it on shared networks) |
| S7 | Compromised pool host | holds only repo-scoped forge token and provider credential; no tracker or merge rights; remove host and rotate those two |
| S8 | Agent or tests exhaust disk/RAM/CPU of a host | `max_workspace_gb` watcher, `systemd` limits, guards, per-host slot limit |
| S9 | Runaway spend | per-job budget passed to the runner, timeouts, global and project budgets, pauses |
| S10 | Stale host publishes after reassignment | fencing check, unique branch per run |
| S11 | Supply chain: plug-in packages run with full rights | plug-ins are explicit installs by the operator; `doctor` lists loaded entry points and versions |
| S12 | Tampering with audit data | ledger is append-only by convention, backed up; Prefect run history is an independent second record |

### 10.5 Audit

Every state-changing action writes an `audit` row and a structured log line:
`ts, actor (flow:<name>@<host> or cli:<os-user>@<host>), action (claim, submit, start, publish, release, block, pause,
resume, cancel, requeue, cleanup, config_apply), subject (item/job/host), detail`. "Who ran what where" is answered by
`torca ledger audit` or by filtering Prefect runs on `torca-item:` / `torca-host:` tags.

---

## 11. Operations

### 11.1 Install (controller)

1. `uv tool install torca` (or `pipx install`, or `pip install` in a venv). Offline: `uv tool install
   --find-links ./wheelhouse --offline torca`; a wheelhouse is published with each release.
2. `torca init --with-server` → writes config, installs `prefect-server.service` (SQLite; bind address asked,
   default the host's private address), validates.
3. Edit `torca.toml`; put tokens in the referenced secret sources.
4. `torca controller apply && torca controller install`.
5. `torca doctor --all`.

For more than ~5 hosts or ~20 concurrent jobs, run Prefect server on PostgreSQL (Prefect's own recommendation for
non-trivial load); `init` accepts `--database-url`.

### 11.2 Add a host

`uv tool install torca && torca worker install --api-url http://<controller>:4200/api`

What the command does, in order: (1) write `host.toml` (name, scratch path with the most free space among
candidates unless given, limit = `max(1, cores // 6)` unless given); (2) detect capabilities; (3) read
`torca_install` and check version compatibility; (4) read route definitions from the pool's queues'
descriptions (written by `controller apply`) and compute the queues this host satisfies; (5) `doctor --host`:
Prefect reachable, scratch writable, guards, git present, runner present and authenticated, forge token valid;
(6) install and start units; (7) wait until the host report appears and the worker is ONLINE. No controller change
is needed.

| Platform | Service mechanism |
|---|---|
| Linux with systemd | user unit + `loginctl enable-linger` (default) or system unit with a dedicated user (`--system`). `Restart=always`, `KillMode=control-group`, `TimeoutStopSec=30` |
| WSL2 | requires `systemd=true` in `/etc/wsl.conf` → same as Linux. WSL stops when idle: documented Windows scheduled task at logon/boot that runs `wsl.exe -d <distro> --exec /bin/true` and keeps the distro alive; scratch must be on the WSL ext4 file system, not `/mnt/c`; the `disk_free` guard can additionally watch the Windows drive that holds the virtual disk (`guards.extra_disk_paths`) |
| macOS | `launchd` LaunchAgent plist generated by `worker install`; `caffeinate` wrapper optional; guards use `sysctl`/`vm_stat` |
| No service manager | `torca worker run` under any supervisor (tmux, runit); `--print-unit` shows what would be installed |

### 11.3 Remove or lose a host

- Planned: `torca worker drain --wait && torca worker uninstall`.
- Unplanned: nothing to do. After `lease_timeout_s` its jobs are requeued; after `host_forget_after` (7 days) of
  silence the reconciler deletes its host report variable and stops notifying.

### 11.4 Upgrade and rollback

- Releases follow SemVer. `protocol` (JobSpec/JobResult major) changes only in major releases. Rule: **upgrade hosts
  first, the controller last.** A release that introduces protocol N still accepts N−1 on hosts and still sends N−1
  from the controller until `controller.protocol` is raised in config, which the operator does once every host
  report shows support for N.
- Host: `torca worker upgrade [--version V]` = drain, wait, `uv tool install torca==V`, `doctor --host`,
  undrain. On doctor failure it reinstalls the previous version (recorded in `<state_dir>/versions.json`) and
  undrains.
- Controller: `torca pause`, wait for report queue to empty, back up ledger and config, upgrade package,
  `torca config migrate --write` if needed, `torca controller upgrade`, `doctor --all`, `resume`.
- Rollback: reinstall the previous version, restore the `.bak` config and ledger backup, `controller apply`.
  Ledger migrations are forward-only; the backup taken by `controller upgrade` is the rollback path.
- Prefect itself: pinned as a compatible range (`prefect>=3.x,<3.y`), widened only after the integration suite
  passes on the new version. Server and workers should be on the same minor version; `doctor` warns on skew.

### 11.5 Backup

| What | How | Loss means |
|---|---|---|
| `torca.toml`, `projects/`, `host.toml` | git | reinstall from scratch |
| Ledger | `sqlite3 .backup` daily (timer installed by `controller install`), keep 14 | budgets/audit history; rebuildable in part |
| Prefect database | SQLite file copy while stopped or `.backup`; `pg_dump` for PostgreSQL | run history; active runs are reconciled against the tracker as orphan claims and resubmitted |
| Workspaces, logs | not backed up; optional archive | debugging material only |

The tracker and the forge hold the durable truth (tickets, branches, PRs). A total loss of the controller is
recovered by reinstalling, `controller apply`, and letting reconcile adopt items that carry claim markers.

### 11.6 Monitoring

- **Prefect UI** is the dashboard: Runs filtered by `torca-project:`, `torca-host:`, `torca-route:`; Work Pools → workers
  online and queue depth; Variables → pauses and host reports; Artifacts → per-job summary.
- **`torca status`** for a terminal overview.
- **Metrics** (Prometheus text at `metrics.listen`, also `torca status --json`):

| Metric | Labels |
|---|---|
| `tp_items_ready` | tracker, project |
| `tp_queue_unstarted` | route |
| `tp_jobs_running` | project, route, host, runner |
| `tp_jobs_total` | project, outcome, runner |
| `tp_job_duration_seconds` (histogram) | project, outcome |
| `tp_cost_usd_total` | project, runner, account |
| `tp_budget_used_ratio` | scope, kind |
| `tp_host_slots`, `tp_host_slots_used`, `tp_host_accepting`, `tp_host_scratch_free_bytes`, `tp_host_report_age_seconds` | host |
| `tp_pause_active` | scope, reason |
| `tp_intake_pass_seconds`, `tp_reconcile_repairs_total` | kind |

- **Structured logs**: JSON lines (`ts, level, event, job_key, item, project, host, phase, …`) to journald on every
  machine and to `<workspace>/logs/job.jsonl` per job.
- **Notifications**: §5.4; host offline after `lease_timeout_s`, disk pressure when the `disk_free` guard fails or
  free space < 2 × threshold (warning).

### 11.7 Workspace life cycle (per host)

```
<scratch>/jobs/<job_key_slug>/
  meta.json      # JobSpec (no secrets), phase, timestamps, outcome
  repo/          # fresh clone; agent cwd
  home/, tmp/    # per-job HOME and TMPDIR
  logs/          # agent.log, verify.log, job.jsonl
  out/           # result.json, summary.md, diff.patch
<scratch>/cache/git/<forge>/<slug>.git   # optional bare mirror used with --reference-if-able --dissociate
```

| Stage | When | Action |
|---|---|---|
| 1 | end of job flow (always, in `finally`) | delete `rebuildable` directories anywhere under `repo/`; delete `home/`, `tmp/`; write `out/diff.patch`; if outcome ∈ `delete_repo_on`, delete `repo/` |
| 2 | janitor, hourly | delete kept `repo/` older than `keep_failed_h` |
| 3 | janitor | after `archive_after_days`: if an archive path is set, write `<archive>/<host>/<yyyy-mm>/<job>.tar.zst` of `meta.json`, `logs/`, `out/`, verify the archive, then delete the job directory |
| 4 | janitor | without archive: delete job directory after `keep_logs_days`; delete archives older than `archive_keep_days` (default 180, 0 = forever) |
| 5 | janitor, on disk pressure | evict oldest finished job directories first, then the git cache, until above threshold; never touches a directory whose `meta.json` phase is non-terminal and whose job run is active |
| 6 | janitor | directories with no `meta.json` or with an active phase but no matching active run for > 1 h are orphans → treated as failed, stage 2 rules |

The janitor is a local timer, not a Prefect flow: it must work while Prefect is unreachable and must address one
specific host, which a shared pool cannot do.

### 11.8 Runbooks

**R1 — Quota pause.** *Signal*: `quota_pause` notification; `status` shows `pause account:<a> until T`.
*Check*: `torca status --budgets`; the last job's log tail for the provider message. *Act*: nothing if `until`
is plausible; to resume early after topping up: `torca resume --scope account:<a>`. To stop the
auto-resume: `torca pause --scope account:<a>` (manual pauses are never auto-removed). *Verify*: `intake
--dry-run` shows items planned.

**R2 — Host offline.** *Signal*: `host_offline`; worker OFFLINE in UI. *Check*: was it planned? `torca status
--hosts` shows which jobs were requeued. *Act*: none needed for the work. When the host returns the supervisor's
orphan sweep runs; fenced workspaces are listed by `torca janitor --dry-run` and can be inspected under
`<scratch>/jobs/` before retention deletes them. If the host is gone for good: nothing; or
`torca worker forget <name>` on the controller to drop its report now.

**R3 — Disk pressure on a host.** *Signal*: `disk_pressure`; host `accepting=false`, guard `disk_free` failing.
*Check*: `torca janitor --dry-run` on the host. *Act*: `torca janitor --aggressive`; if still low, look for
a runaway job (`du` under `jobs/`, `torca jobs cancel`), lower `limit`, add project-specific `rebuildable`
entries, or set an archive path on a larger volume. *Verify*: host report shows `accepting=true`.

**R4 — Agent credentials expired on a host.** *Signal*: `auth_expired` with host and runner; items were released,
not blocked. *Act*: log in again on the host as the service user (for example run the agent CLI's login command), or
replace the API key in the secret source; `torca doctor --host --probe-runner`; `torca resume --scope
account:<a>`. *Verify*: probe passes; pause removed.

**R5 — Tickets stuck in `claimed` / nothing starts.** *Check in order*: (1) `torca status`: any pause? (2)
`intake --dry-run`: reason per item; (3) UI: is the `intake` deployment running every interval, is the controller
worker ONLINE? (4) `status --queue`: unstarted runs per route vs. hosts accepting that route (`no host online for
route gpu` means the only GPU host is down — work waits by design); (5) `doctor --all`. *Act*: restart the
controller unit; `torca intake --now`; for one stuck item `torca release ITEM` then re-label. The
reconciler repairs orphan claims by itself after `claim_grace_s`; if it does not, its run logs in the UI say why.

---

## 12. Testability

### 12.1 Fakes (shipped in `torca.testing`, usable by adapter authors and in demos)

- **`fake` tracker**: in-memory or JSON-file backed, real CAS claim; fault script: `unavailable_for(n_calls)`,
  `lose_claim_once`, `no_cas` (accept concurrent claims to exercise confirm), `slow(ms)`.
- **`fake` runner**: no subprocess by default; per-item script selected by a marker in the prompt or item labels:
  `success` (writes a file and commits), `no_changes`, `task_failed`, `quota(resets_in=…)`, `auth_expired`,
  `hang(seconds)`, `crash(exit=137)`, `fill_disk(mb)`, `emit_secret` (prints a known fake token to test redaction).
- **`fake` forge**: bare git repositories in a temp dir as remotes; PRs stored as JSON; scriptable `checks`
  (pending → green/red) and `unavailable`.
- **`fake` notifier**: records notifications for assertions.
- `torca demo` runs the whole pipeline locally with these fakes and a temporary Prefect server; it is also the
  smoke test in the README.

### 12.2 Test plan

| Level | Scope | Needs | Examples |
|---|---|---|---|
| Unit | pure logic | nothing | `plan()` table and property tests; rule resolution; outcome classification against recorded output fixtures per runner; `build_command` golden files; config validation and migration; redactor; state-machine transition table (every transition in §4.6/4.7 has a test, every unlisted transition is rejected); cleanup path selection |
| Conformance | each adapter against its protocol | fakes or recorded HTTP (VCR-style cassettes) | claim idempotency, confirm picks earliest, comment dedup, release semantics; runs for `github_issues`, `file_queue`, `rest` (against a bundled reference server), and is importable by third-party adapters |
| Integration | full pipeline | a real local Prefect server (`prefect server start` on SQLite in a temp dir, or Prefect's test harness), controller worker, 1–2 pool workers as subprocesses with separate scratch dirs and host names, fakes for everything external | intake → dispatch → run → report → cleanup; routing to the only capable worker; fair share over two projects; budget stop; pause/resume CLI |
| Chaos | integration plus fault injection | same | see below |
| Live (manual / nightly, opt-in) | real GitHub sandbox repo, real Claude Code with a tiny budget | tokens | one issue end to end; one forced quota classification using a recorded transcript replayed through a stub binary named `claude` |

**Chaos cases (each is an automated integration test with a stated pass condition)**

| Case | Injection | Pass condition |
|---|---|---|
| C1 worker killed mid-job | `SIGKILL` the supervisor process group of host A during `hang` | within `lease_timeout_s` (set to 10 s in test) or at supervisor restart the run is Crashed; item runs to success on host B; exactly one PR; attempt counter unchanged |
| C2 host partitioned then returns | block host A's Prefect URL (proxy) during the job, unblock after requeue | A's job is fenced (no push); B's PR exists; A's workspace kept |
| C3 tracker down | fake tracker `unavailable_for(20)` | no claims lost or duplicated; report retries then succeeds; `tracker_down` sent once |
| C4 quota hit | runner script `quota(resets_in=5s)` on first run | item never `blocked`; pause appears then disappears; second run succeeds; attempt = 1; one `quota_pause` and one `resumed` notification |
| C5 disk full | `fill_disk` beyond `max_workspace_gb`; scratch on a small tmpfs | job ends `infra_failure`; host stops accepting; janitor frees space; host accepts again; item succeeds elsewhere or later |
| C6 double-claim race | two intake passes started concurrently against tracker in `no_cas` mode (deployment concurrency limit bypassed in test) | one flow run for the key; one active claim marker; loser logged `lost claim` |
| C7 crash between claim and submit | kill intake after `claim` (fault hook) | reconciler submits the job once; item completes |
| C8 crash after job, before report | kill job flow after push (fault hook) | reconciler synthesises the report; ticket shows the PR (found by `find_pr` on the branch) |
| C9 controller down during jobs | stop controller worker; jobs finish | on restart all reports are processed; no duplicates |
| C10 version skew | worker advertises unsupported protocol | job declined and completed by another worker |
| C11 secret leak attempt | runner `emit_secret` | token absent from Prefect logs, report parameters, tracker comment, PR body |
| C12 guard decline loop | only host has failing guard | after `max_declines` item is released per infra policy; no busy loop (decline delay respected) |

CI runs unit + conformance on every push (seconds), integration + chaos on every PR (target < 10 min, parallelised
by giving each test its own Prefect server port and temp dir), across the supported Prefect version range's minimum
and latest.

---

## 13. Milestones

### M0 — Spike (1 day, before the MVP week)

Verify V1–V11 (§8.9) against the pinned Prefect version with throwaway scripts; record results in
`docs/prefect-notes.md`; choose fallbacks. **Accept**: every row has "confirmed" or "fallback chosen" and the Prefect
version floor is set in `pyproject.toml`.

### M1 — MVP (one week): smallest end-to-end slice

Scope: `file_queue` and `github_issues` trackers; `claude_code`, `shell` and `fake` runners; `github` and `fake`
forges; one pool, routes with capability matching; intake with look-ahead (priority order only, no fair share);
job, report, reconcile flows; guards `disk_free`, `runner_present`, `runner_auth`, `pause`, `capabilities`;
outcome classification with quota pause and auto-resume; cleanup stage 1 and retention delete (no archive);
`stdout` and `ntfy`/`webhook` notifiers; CLI `init`, `controller apply/install`, `worker install/run`, `doctor`,
`submit`, `pause`, `resume`, `status`, `intake --dry-run`; systemd on Linux only; ledger with `jobs` and `audit`.

Suggested order: day 1 models, config, fakes, `plan()`; day 2 job flow + ProcessHost + claude/shell runners;
day 3 intake, claim protocol, report; day 4 reconcile, pauses, guards, supervisor; day 5 CLI, units, doctor,
cleanup; days 6–7 integration + chaos C1, C4, C6, C7, docs.

**Acceptance (each is an automated test unless marked manual)**

1. `torca demo` exits 0: a fake item goes ready → claimed → in_review, a PR record exists in the fake forge, the
   workspace has no `rebuildable` directories and no `repo/`.
2. With two workers where only one has capability `gpu`, ten items routed to `gpu` all run on that worker; ten
   `default` items run on both.
3. Running `intake` twice concurrently for the same ready item produces exactly one flow run (C6).
4. C1 passes: killing a worker mid-job leads to exactly one successful run elsewhere and one PR.
5. C4 passes: a quota outcome never sets `blocked`, creates a pause, auto-resumes, and the item succeeds.
6. C7 passes: orphan claim is submitted once.
7. `torca doctor --host` exits 4 when scratch is not writable, when the runner binary is missing, and when the
   Prefect API is unreachable (exit 3), and 0 on a healthy host.
8. No test fixture secret appears in Prefect run parameters, logs or tracker comments (C11).
9. `torca pause` followed by `intake` submits nothing; `resume` restores intake.
10. *(manual)* On two real machines: an issue labelled `agent` in a sandbox GitHub repo yields a PR linked on the
    issue, using Claude Code, with the second machine added by a single `worker install` command.

### M2 — v1 (about four more weeks)

Fair share and per-project limits; budgets in money; `rest` tracker; `gitlab` and `gitea` forges; `codex_cli`,
`aider`, `openhands` runners; merge gate; archive stage and disk-pressure eviction; `smtp` and `slack` notifiers;
metrics endpoint; `bwrap`/`systemd` sandbox modes; `worker upgrade/drain/uninstall`; config migrations; WSL2 and
macOS service paths; conformance suite published; full chaos suite; `allowed_actors`; optional automations.

**Acceptance**

1. Two projects with weights 2:1 and unlimited ready items: over 60 completed fake jobs the split is within ±10 %
   of 40:20.
2. A project budget of 3 jobs/day stops the fourth with reason `budget`, sends one `budget_reached`, and resumes
   when the test clock crosses midnight in `window_tz`.
3. All chaos cases C1–C12 pass on the minimum and latest supported Prefect versions.
4. Gate: three PRs with fake checks green/red/green are processed strictly one at a time; first and third are merged
   and their items `done`; the second item is `blocked` with the failing check named.
5. Each shipped tracker, forge and notifier passes its conformance suite; each runner's classification fixtures pass.
6. `worker upgrade` to a build whose doctor fails leaves the previous version installed and the worker accepting.
7. `config migrate` converts every `torca/<n-1>` example file in `tests/migrations/` to a valid current file.
8. With `sandbox.mode = "bwrap"`, a fake-runner script that writes outside the workspace fails and the file does not
   exist.
9. Janitor: with scratch artificially at 95 %, eviction frees space to below the threshold without deleting a
   running job's directory.
10. *(manual)* WSL2 and macOS hosts join the pool following the documented path and complete a job.

### M3 — Later (unordered)

Container-per-job isolation (Prefect `docker` pool); adapters for Linear, Jira, and others as separate packages;
webhook receiver; resuming agent sessions after quota on the same host; `on_red = "rerun_agent"` (feed CI failures
back to the agent); multiple controllers with leader election; cost estimation before dispatch; a small read-only web
status page; per-item dependency awareness in adapters (`depends on #n`); central log shipping.

---

## 14. Repository layout

```
torca/
├── pyproject.toml                  # package, entry points, prefect version range
├── README.md  LICENSE  CHANGELOG.md
├── SPEC.md  OPEN_QUESTIONS.md
├── src/torca/
│   ├── model.py                    # WorkItem, JobSpec, JobResult, Outcome, Pause, HostReport
│   ├── config/                     # schema.py, load.py, resolve.py (rules), migrate.py, secrets.py
│   ├── plan.py                     # pure dispatcher logic
│   ├── policy.py                   # outcome -> action table (retry, release, block, pause, notify)
│   ├── flows/                      # intake.py, job.py, report.py, reconcile.py, gate.py
│   ├── prefect_io.py               # the only module that calls the Prefect client; apply, submit, queries
│   ├── ledger.py                   # SQLite access, migrations
│   ├── host/                       # supervisor.py, guards.py, capabilities.py, workspace.py,
│   │                               # process.py (ProcessHost, sandbox), janitor.py, service.py (units)
│   ├── trackers/                   # base.py, github_issues.py, file_queue.py, rest.py
│   ├── runners/                    # base.py, claude_code.py, codex_cli.py, aider.py, openhands.py,
│   │                               # shell.py, patterns/*.toml
│   ├── forges/                     # base.py, github.py, gitlab.py, gitea.py
│   ├── notifiers/                  # base.py, smtp.py, ntfy.py, slack.py, webhook.py, stdout.py
│   ├── testing/                    # fakes, conformance suites, fault hooks, prefect harness helpers
│   ├── metrics.py  redact.py  audit.py
│   └── cli/                        # one module per command group
├── tests/
│   ├── unit/  conformance/  integration/  chaos/
│   ├── fixtures/runner_output/     # recorded CLI outputs per runner and outcome
│   └── migrations/
├── docs/
│   ├── quickstart.md  operations.md  security.md  writing-adapters.md
│   ├── platforms/{linux,wsl2,macos}.md
│   ├── prefect-notes.md            # M0 results, version-specific behaviour
│   └── rest-tracker.openapi.yaml
└── examples/
    ├── solo/torca.toml        # journey J1
    ├── team/                       # journey J2, with projects/*.toml
    └── demo/                       # config used by `torca demo`
```

`prefect_io.py` isolates every Prefect call so that version differences and the §8.9 fallbacks are handled in one
place and the rest of the code can be unit-tested without Prefect.

---

## Appendix A — Alternatives considered

| Alternative | What it gives | Why not chosen as the base |
|---|---|---|
| **GitHub Actions self-hosted runners** | pull-based runners with labels (real capability routing), per-job logs, secrets store, no server to run | tied to one forge and its tracker; needs github.com reachability (not LAN-only); concurrency and queueing rules are limited to workflow syntax; no global budget/quota pause; long agent jobs run into job time limits and offer no safe requeue on runner loss; state lives outside the operator's control. Reasonable for a GitHub-only team; torca's `github_issues` + `github` adapters cover that case while staying portable. |
| **Temporal** | durable execution with exactly-once semantics for workflows, task queues per capability, heartbeating activities with timeouts — technically the closest fit for leases | heavier to operate (server + persistence + UI services), a steeper programming model (deterministic workflows), and the owner already runs Prefect. The lease and requeue logic torca adds on Prefect is a few hundred lines; adopting Temporal to save them costs more than it returns at this scale. Revisit if the pool exceeds roughly a hundred hosts. |
| **Celery / RQ / Dramatiq** | simple pull workers, routing by queue, acks-late requeue | no run UI or history worth the name, no schedules/automations, visibility timeouts are awkward for multi-hour jobs, and a broker (Redis/RabbitMQ) must be run and secured. Everything in §8 would have to be rebuilt. |
| **Dagster / Airflow** | mature orchestration and UIs | both are built around data assets or scheduled DAGs, not ad-hoc event-driven jobs on heterogeneous machines; worker pools mean Celery or Kubernetes executors; much heavier install than one Prefect process per host. |
| **OpenHands resolver / SWE-agent / similar issue resolvers** | issue → PR out of the box, good prompts | each is one agent with one tracker (mostly GitHub) and runs in CI or one container; none manages a pool of hosts, quota pauses, budgets or other agents. They fit **inside** torca as runners (`openhands`), not instead of it. |
| **Agentflow as is (push over SSH)** | exists, simple | the problem statement: host names in dispatch, a single job host, guards measured remotely over SSH |
| **Kubernetes Jobs (+ KEDA)** | strong isolation, bin-packing, node labels | a home farm with a WSL2 box and a laptop is not a cluster; subscription-login agent CLIs and local scratch disks do not map well onto pods. Left open as a later Prefect pool type. |
| **Prefect with one work pool per host** (the reference's latest state) | per-host visibility | still push: the dispatcher chooses the pool. Adding a host means new pool + deployment. |

Why Prefect 3 OSS: it is already in use; one `pip install` gives server, UI, workers, schedules, idempotency keys,
queues and pause controls; process workers run anywhere Python runs, including WSL2 and macOS; the gaps (§8.8) are
few and can be closed outside Prefect without forking it.

---

## Appendix B — Lessons from a predecessor dispatcher

torca replaces an earlier, single-project dispatcher that started agent jobs on one named host over SSH and used
Prefect only to follow them. These are the ideas kept, changed and dropped.

**Kept**

| Idea | Form in torca |
|---|---|
| Idempotency key per `(task, attempt)` passed to `run_deployment`; dispatcher pass is idempotent and overlays Prefect state | D3; key is tracker + item + run number; run markers added on the tracker side |
| Pure planning function (`make_plan`) separate from I/O, with a reason for every waiting task and a `plan` dry run | `plan()` and `intake --dry-run` |
| Guards before starting (free RAM, free disk, stop file) | Guard protocol; same checks plus load, auth, pause, capabilities |
| "A held task is `blocked`, never `ready`"; the tool never silently re-readies a failed task | T8/T11; the only automatic return to `ready` is for non-counting outcomes (quota, auth) |
| A refused start must not consume an attempt | `declined` and deferral outcomes do not count |
| Adapter roles source / runner / gate / sink as small interfaces; `cmd:` adapters speaking JSON | TrackerAdapter (source + sink), Runner, ResultPublisher, gate stage; `shell` runner and `rest` tracker replace `cmd:` |
| Claude runner: prompt on stdin, JSON output parsed for `is_error`/cost/session, API key removed from env when using a subscription login | `claude_code` runner; generalised to an allow-list environment |
| Timeouts kill the whole process group | ProcessHost |
| One folder and one log file per run | workspace layout §11.7 |
| Results travel through the Prefect database, not shared storage | report-run parameters instead of state messages |
| Tags per project/task for UI filtering | `torca-*` tags |
| Start in chunks; do not flood a host | `lookahead`, `max_claims_per_pass`, worker `--limit` |
| A transient "cannot see the job" is not "the job ended" (seen twice, spaced apart) | lease timeout requires both heartbeat sources stale; fencing before publish |
| Serial merge gate as a separate optional stage | `gate` flow with concurrency 1 |
| Shadow mode before switching over | `--dry-run` on `intake` and `controller apply` |
| Fake source/runner for tests | `torca.testing` fakes and conformance suites |

**Changed**

| Reference | torca | Why |
|---|---|---|
| Dispatcher picks a host by name and starts jobs over SSH; Prefect only follows | workers pull from one pool; dispatcher never names a host | the core requirement: no code change to add a host, no single job host |
| Guards measured from the dispatcher over SSH | guards run on the host itself | each host knows its own disk and credentials; no SSH topology |
| One work pool and deployment per host | one pool, queues per route | routing by capability, not identity |
| Global concurrency limit as the slot counter | worker `--limit` per host + dispatcher counting; GCL optional | capacity is a property of each host; a global number hides imbalance and can leak slots on crashes |
| Follow flow polling a tmux session and parsing a log's `EXIT=` line | the job flow is the parent process of the agent | direct exit status; no polling or log scraping |
| Persistent workdir / mirrors on one host | fresh clone per job, optional local git cache | host neutrality, disk hygiene |
| Failed attempt needs the source to bump `attempt` | runs and attempts counted by markers on the item; policy table decides retries | works with trackers that have no attempt field |
| `prefect.serve()` in one process | work pool + workers | pull-based pool is the point |
| Config without schema library, hand-written validation | Pydantic models, JSON Schema, migrations | more surface, third-party adapters |
| Stop file as the only pause | scoped pauses in a shared Prefect variable (plus a local stop file for draining) | must be visible to all hosts and auto-resumable |
| Dependencies (`deps[]`) resolved by the dispatcher | left to the tracker/adapter | not a tracker (non-goal); keeps the core small |

**Dropped**

| Reference element | Why dropped |
|---|---|
| Host names, tunnel instructions, WSL/Windows SSH landing workarounds | environment-specific; replaced by the generic WSL2 service path |
| Project-specific dispatch policy (task bundling, priority fill rules, model lists, ranking scripts, direct tracker database access) | project-specific policy; expressible as routing rules or in a third-party adapter |
| `_busy_slots` records for jobs started outside the tool | no out-of-band jobs in a pull model; operators lower `limit` instead |
| SSH-based remote runner (`run.host`) | a job runs where its worker is |
| `inline` launch mode | `torca demo` and the fake runner cover local runs |
| Result parsing by first-line conventions (`PR:`, `BLOCKED:`) in agent output | outcome comes from the runner's structured result, git state and verify commands; the agent's text is only a summary |
