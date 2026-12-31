# Security guide

torca runs AI agents and project commands on your machines. This page says what protects what, and where the
protection ends. Report vulnerabilities as described in [SECURITY.md](../SECURITY.md).

**In short:** treat every worker user, and everything it can read, as exposed to whoever can put text in front of
the agent. Limit what that user holds.

## Trust boundaries

| Part | Trusted with |
|---|---|
| Bridge | everything: the store, the configuration, the Bridge's forge tokens, submitting jobs |
| Prefect server | submitting jobs, so running commands on workers. **It has no authentication** |
| Gateway | the only inbound service; it lets a host token through to Prefect |
| Worker | running jobs: what its user can read and write |
| Agent and verify commands | nothing by intent; in practice, what the worker's user can read |

### Networking is pull-only

The Bridge never connects to a worker. Workers connect out to the Bridge: to the [gateway](gateway.md) over HTTPS,
or, without it, to the Prefect API on a private network. Open no
inbound port on a worker.

The [remote CLI](remote-cli.md) and the [MCP server](mcp.md) reach the Bridge over your own SSH login.

### The gateway and TLS

- Keep the Prefect server on loopback and expose only the gateway. Without the gateway, anyone who reaches the
  Prefect port can run commands on your workers: use a private network or VPN, never a public or shared one.
- The gateway speaks plain HTTP. **Put TLS in front of it** (a reverse proxy or a tunnel) and keep `listen` on
  loopback unless that proxy runs on another machine. A token sent over plain HTTP can be read on the way.
- `/healthz` answers without a token; everything else needs one.

### Host tokens and revocation

One token per worker host ([tokens](gateway.md#tokens)). The store keeps a prefix and a salted hash; the token is
shown once.

```sh
torca hosts token add host-a
torca hosts token list
torca hosts token revoke host-a      # every token of the host, or give one prefix
```

A revoked token is refused within 10 seconds. A job already running carries on on its host: stop it with
`torca jobs cancel` or stop the worker. `torca hosts forget` does not revoke. A restore of an older backup makes
tokens revoked since then valid again ([R5](operations.md#r5-restore-the-bridge)).

**A host token is powerful.** It is not limited to its host:

- it opens the whole Prefect API through the gateway, which includes submitting runs that other workers execute;
- it reads `/metrics`. There is no separate scraper token: one you made for a scraper is a full host token,
  which can also submit runs.

torca keeps it out of the environment of agent and verify processes, but it is a file the worker's user owns, so a
job can read it. Treat a compromised worker as access to the Bridge's queue: revoke the token and check for runs
you did not expect.

A worker on the Bridge machine reaches Prefect directly, without a token. If it runs as the Bridge's user, its
jobs can also read the store and the Bridge's secrets. Keep agent jobs off the Bridge machine, or run that worker
as a separate user and accept that it can still reach the loopback API.

### What a host token gets from GitHub

With a project whose own publisher is a [GitHub App](github-app.md#workers-without-a-github-token) publisher, the
worker holds no GitHub token: the gateway lends one per job ([rules](gateway.md#github-tokens-for-jobs)). By
default the agent runs as the worker's user, so it can read the host token file and call that endpoint itself.
What that gives it:

- tokens **only for the repositories of jobs this host runs now**: the job's project repository (*Contents* and
  *Pull requests* write) and its context repositories on the app's GitHub (*Contents* read), for one hour each, and
  only while the job's run is Running and was taken by this host;
- that is what the job's own push could do anyway: push branches (the deny-globs and commit checks of the worker do
  not apply to a push the agent makes itself) and open or change pull requests of that repository.

What it does **not** give:

- no token for another project's repository, for a repository of a finished job, or for a job another host runs;
  the answer is the same `403` in all these cases, so it cannot probe which jobs exist;
- no *Workflows*, *Issues* or administration permission, and no token that outlives its hour;
- no long-lived secret: nothing GitHub-related is stored on the worker, and taking a host out of service is one
  `torca hosts token revoke`.

But a host token can still take a *Scheduled* job of any project through the Prefect API, and then borrow that
job's tokens like any worker that runs it; see [what rule 4 does not cover](gateway.md#github-tokens-for-jobs).
Keep the sandbox and the user boundary of [the sections below](#sandbox-modes) in mind, and revoke a token you no
longer trust. Lends are limited to 60 a minute per host and logged on the Bridge with job, host, repository and
access level.

### Agent tokens

An agent token (`torca_a_` and 43 characters, [MCP](mcp.md#agent-tokens)) is for an agent on another machine that
reaches the Bridge's MCP server without an SSH login. It is made, hashed, shown once, cached and revoked like a host
token, in its own table (`agent_tokens`), and a person makes, lists and revokes it with `torca mcp token`.

What it can do:

- be used for MCP and nothing else: read the guide, check a story file, look at tickets, repositories, queues, the
  plan and the changes, and add tickets **held** to the repositories named when it was made (`--repo`, else every
  repository known then);
- nothing more: a person approves what it added.

What it cannot do:

- open the gateway or Prefect: the `/api/...` routes and `/metrics` refuse it with `401`, as they refuse any
  token that is not a host token; a host token is refused where an agent token is asked for, so a job on a worker
  cannot use its host token to add work;
- approve, cancel, requeue, hold, pause, edit or configure anything;
- add a ticket to a repository outside its list, or to one made after the token (make a new token for that);
- make, list or revoke tokens: no MCP tool does that.

Over HTTP (`[gateway] mcp = true`, [MCP over HTTP](mcp.md#over-http)) every request is checked on its own: the
`Authorization: Bearer` header is needed each time, and no session, header or earlier request replaces it. A
missing, wrong, revoked or host token gets `401` without a body. A request with an `Origin` header of another
origin is refused (`403`), so a web page in a browser cannot use a token it does not hold. The repository limit
applies to **adding** (`tickets_validate` and `tickets_add` refuse a file that names another repository, whole
file, nothing added). **Reading is not limited:** every token, whatever its repositories, can read all tickets,
logs, plans, repositories and queues through the read tools. Give a token only to an agent that may read
everything on the Bridge. Access log lines name the token's name, never the token, the arguments or ticket text.
The gateway speaks plain HTTP: end TLS in front of it, or the token crosses the network in clear.

The token is a secret that adds held tickets to your repositories, and the text of those tickets is read by
people and agents: keep it as you keep a host token, revoke it when its agent is no longer yours, and read what
it added before you approve it. A revoked token is refused within the cache time (10 seconds). Its text is redacted
(`torca_a_…`) like other tokens. A restore of an older backup makes tokens revoked since then valid again.

## Secrets

Configuration files hold references, never secrets:

| Reference | Read from | Notes |
|---|---|---|
| `env:NAME` | an environment variable | services do not inherit your shell's variables |
| `file:PATH` | a file | must be owned by the reader, mode 0600 or 0400, else refused |
| `keyring:SERVICE/NAME` | the OS keyring | needs `torca-cli[keyring]` and an unlocked keyring; not in `torca backup` |

- Each reference is read on the machine that uses it. torca redacts the values it resolves from logs and reports;
  that does not help against a job that reads a file and encodes it.
- **The agent's console log** (`logs/console.log`, `claude_agent` runner) holds what the agent said, the tool calls
  with their input and the tool output, capped (8 KiB per input or message, first and last 4 KiB of an output,
  2 KiB per line, 2 MiB per run, then headers only). It is redacted in the child, before it is cut or split, with
  every secret the job process resolved (handed to the child on its standard input, never in a file or the
  environment), and again in the job process when the agent ends. If that second pass fails, or `console.log` is
  not a regular file of the worker user (a symlink, say), it is replaced by a `[cut] not redacted` line. No
  symlink is followed when the file is written. A failure to write the log never fails the job: the log stops and
  `result.json` records `console_error`. Redaction knows registered values and token shapes (GitHub,
  Anthropic and OpenAI-style keys, AWS, Slack, Google, Stripe live keys, JWTs, PEM private keys, `Bearer` tokens and
  passwords in URLs). **A secret with no known shape can still get through**: a database password, a `.env` value
  torca did not resolve, a secret the agent encoded or split on its own, a value split across two separate tool
  results or messages. Treat `console.log` like the repository the agent could read, not like a clean log.
  `result.json` has `console_bytes_seen` and `console_bytes_kept` to tune the caps.
  **While the job runs, the console is also sent to the run log** (Prefect), through a second redaction pass in
  the job process that holds back the newest 512 characters until more text arrives (or 1 s of quiet, or the
  end), so a secret written in two pieces is still replaced. The run log is what `torca logs` and
  `torca jobs logs` print, what the Prefect UI shows and, with `logs` shared, what the web shows
  ([cloud](cloud.md#run-logs)). So **with `logs` shared, the console, and with it source code and tool output,
  leaves the host for the web**, also in the automatic tail of a failed run. Share `logs` only if that is
  acceptable. The run log is not deleted: see [database growth](jobs.md#database-growth). If forwarding stops
  early (other than for a full run log), it says so in the run log and `result.json` records
  `console_forward_error`; the job goes on.
- **A web account can do two things to a worker, and only if you allow it.** With `[cloud] host_actions = true`
  (default `false`) and `tickets` accepted, the Bridge runs `pause_host` and `resume_host` for one named host,
  nothing else ([cloud](cloud.md#host-actions)). Requests are signed by the service key you pinned at connect and
  checked for this Bridge, its epoch, an expiry and a request id seen before; the host name must match a strict
  pattern and be a worker that reported; the scope is built by torca, never read from the request; and
  `resume_host` removes only the pause of that host. An `all`, project or runner pause is never lifted from the web.
  The owner of the service, or anyone who can sign with its key, can still pause every host: the Bridge's own
  limit is that it cannot be made to do more than that.
- **With `[cloud] ticket_actions = true` a web account can start work on your workers.** It can then approve,
  hold, reprioritise and move tickets ([cloud](cloud.md#ticket-actions)), under the same checks as host actions.
  An approval must name the digest of the text the person was shown, and the Bridge compares it with the text
  it holds in the transaction that makes the ticket ready, so a ticket changed after it was shown is never
  approved. Anyone who can sign with the service key can still approve any held ticket whose text they know.
- **With `[cloud] queue_actions = true` a web account can change what starts first.** It can then make, change,
  delete and pause ticket queues ([cloud](cloud.md#queue-actions)). Only administrators should; the Bridge cannot
  see a member's role and trusts the service to sign queue requests for administrators only.
- **torca stores no agent credentials.** The Claude, Codex or Gemini login stays where the agent's own tool put it,
  in the worker user's home. An API key you choose to use is again only a reference.
- **A worker needs a forge token only for a project whose own publisher is the forge,**
  and not even then with a GitHub App publisher: the Bridge lends each job a token for one hour
  ([above](#what-a-host-token-gets-from-github)).
- `torca backup` archives the config folder, **including secret files in clear text**. It is not encrypted.
- The environment of agent and verify processes is an allow list: `PATH`, `LANG`, `TERM`, a job `TMPDIR` and
  `HOME`, and what the runner or project passes on purpose.

## Sandbox modes

Set per host in `host.toml` `[sandbox] mode`; details in [sandbox.md](sandbox.md).

| Mode | Adds |
|---|---|
| `none` (default) | nothing: the worker's user is the boundary |
| `bwrap` | read-only file system except the workspace, job folders and writable credential folders; own PID namespace |
| `systemd` | memory, CPU and task limits |
| `bwrap+systemd` | both |

A host whose sandbox probe fails takes no work; it never falls back to `none`. A project that needs a sandbox uses
a [route that requires it](sandbox.md#requiring-a-sandbox). Linux only.

Limits:

- **Reading is not restricted.** The file system (except `/tmp`) is visible read-only, including token files and, with a host
  login, the agent's login.
- **The network is shared.** A job can send what it reads anywhere the host can reach.
- git (clone, commit, push) runs outside the sandbox.
- `systemd` alone restricts no file access.
- A member of the `docker` group can become root, which removes the user boundary.

The runner's `permission_mode` defaults to `bypassPermissions`. A stricter mode limits the agent's tools, not the
verify commands, and is not a sandbox. Verify commands run code from the repository, including code the agent just
wrote.

Report and review tickets push nothing, but torca cannot stop an agent from using credentials the worker can read: see [what "pushes nothing" means](reports.md#what-pushes-nothing-means).

## The forge token on the Bridge

The Bridge's token pushes result branches and opens pull requests; a person or the forge merges. Give
it only the repositories it needs, no admin rights, and no right to change CI workflows.

| Forge | Use | Scopes |
|---|---|---|
| GitHub App (recommended) | short-lived tokens, one repository each | Contents and Pull requests: read and write; Issues: read and write; Metadata: read ([permissions](github-app.md#permissions-and-why)) |
| GitHub App, lent to a worker | one job's repository for one hour | Contents and Pull requests: write (project repository); Contents: read (context repositories) |
| GitHub fine-grained token | `token` of the `promote_via` publisher | Contents and Pull requests: read and write ([connect](connect-github.md)) |
| GitHub `read_token` | reading pull requests, fetching the base | Contents and Pull requests: read |
| GitHub, landing watch | reading CI results | also read access to check runs and commit statuses ([required checks](forges.md#required-checks)) |
| GitHub issues feeder | import and mirror issues | Issues: read and write; enough access to read collaborator permissions ([feeder](../plugins/torca-tracker-github-issues/docs/github-issues.md)) |
| GitLab | `token` | a project access token with `api`, role Developer (Maintainer if only Maintainers may merge); `read_token`: `read_api` ([GitLab](../plugins/torca-forge-gitlab/docs/forge-gitlab.md#token)) |
| Gitea, Forgejo | `token` | `read:user`, `write:repository`, `write:issue`, on a user with write and no admin rights ([Gitea](../plugins/torca-forge-gitea/docs/forge-gitea.md)) |

- The GitHub App asks for no *Checks* or *Commit statuses* access, so GitHub may refuse the check
  reading with `auth = "app"`.
- Never give a worker's token the Workflows permission, and leave `workflow_push` off
  ([why](connect-github.md#workflow-files)).
- A job never pushes to the ticket's base branch, nor to the repository's default branch as the remote reports it. `protected_branches` (names and globs such as `release/*`, in a repository profile and in `[defaults]`) adds more. The worker checks this before it pushes, from the job spec. A job spec without the field (a Bridge older than this release) keeps `main`, `stage` and `dev`. If the remote's default branch cannot be read, a `push_to` of `main` or `master` is refused.
- Protect base branches on the forge and require your checks there. Whoever holds a token that can merge is bound
  by that protection, not by torca.
- The GitHub App's private key is a file in the Bridge's secrets folder, and therefore in every backup.

## `repo_settings`

A repository can carry agent settings: instructions, hooks, MCP servers, skills. `repo_settings` (a runner key,
overridden per project) says what is loaded:

| Value | Loaded from the repository |
|---|---|
| `ignore` (default) | none of its agent settings |
| `instructions_only` | its instruction files (`CLAUDE.md`, `AGENTS.md` or `GEMINI.md`, by runner) |
| `allow` | its settings, which can run commands: **only for repositories you trust** |

What each runner does in detail: [Codex](../plugins/torca-runner-codex/docs/runner-codex.md#repo_settings), [Gemini](../plugins/torca-runner-gemini/docs/runner-gemini.md). The Claude
runner option `setting_sources` wins over `repo_settings`. A `shell` runner runs your own command, which decides
for itself. `ignore` does not stop the agent from reading any file of the checkout.

## Untrusted text

Ticket text, issue text, comments, repository files and tool output can all carry instructions that steer an
agent. torca cannot tell them apart from your own; the limits above are what contain the result.

- **GitHub issues feeder.** A label alone runs nothing: the person who applied the ready label must have write
  access or be in `allowed_actors`, and an issue edited afterwards is not imported
  ([who may trigger work](../plugins/torca-tracker-github-issues/docs/github-issues.md#who-may-trigger-work)). Read the whole issue before you label it.
- **Other feeders and scripts.** Add their tickets with `--held` (or `"held": true`) and read them before
  `torca ticket approve` ([held tickets](operations.md#held-tickets)).
- **MCP.** `torca mcp` only adds held tickets and quotes ticket text as untrusted data
  ([MCP](mcp.md#untrusted-text)). A planning agent with a shell could still approve them: apply the
  [deny rules](mcp.md#deny-rules-for-the-planning-agents-shell).
- **Results.** The agent's summary, flags and commits are untrusted too. The summary goes into the pull request
  body, so it is as public as the repository. Review the diff before it is merged; torca never merges, so
  a person or the forge's own rules (required reviews) decide.
