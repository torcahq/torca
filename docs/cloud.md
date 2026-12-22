# torca Cloud: connecting a Bridge

torca Cloud is a hosted UI that shows what your Bridge is doing and, if you allow it, asks the Bridge
to do a few things (cancel a ticket, pause a project). The Bridge connects out to the service; it
never listens on a port. Without a `[cloud]` table in `torca.toml` nothing connects and no command
prints anything new.

This page covers the commands on the Bridge. The protocol is described in
[cloud-protocol.md](cloud-protocol.md).

## Connect

Create a connection token in the UI (Settings → Bridges → Add a Bridge). The page shows it once.
On the Bridge run:

```sh
torca cloud connect --url https://connect.example.org --token -
```

and paste the token. `connect`:

1. checks the token with the service (a `hello` call; nothing is accepted or shared yet),
2. shows the scopes of the token in plain words,
3. asks for each scope whether this Bridge accepts it (default no), and for each section whether
   it is shared (default yes, `prefect` no; `config` only when the `config` scope is accepted),
4. writes the token to `cloud-token` next to `torca.toml` (mode 0600), pins the service's signing
   keys in the state folder (`cloud-keys.json`), and adds a `[cloud]` table to `torca.toml`.

The service address can also come from `TORCA_CLOUD_URL`, or from an existing `[cloud]` table when
you connect again (after a revocation, say). Connecting again updates the table in place; its
comments stay.

Without a terminal (a script, a pipe) nothing is asked and **nothing is accepted or shared** unless
named:

```sh
printf '%s\n' "$TOKEN" | torca cloud connect --url https://connect.example.org --token - --accept tickets --share tickets,logs
```

A token given directly (`--token torca_c_…`) works, with a warning that it is now in your shell
history.

### What the token may do and what the Bridge accepts

A request from the service runs only if the token has the scope **and** `[cloud] accept` has it.
`accept = []` makes the Bridge read-only, whatever the token says.

| Scope | Allows |
|---|---|
| `tickets` | cancel, requeue and approve held tickets written on this Bridge, pause and resume, run intake now |
| `author` | add held tickets and story files written in the UI, and approve those |
| `config` | propose config changes; guarded keys still need approval on this Bridge |

Of the `tickets` requests this torca runs two groups, each only when its switch is on in `[cloud]`
(default `false`, set by hand in `torca.toml`; the service cannot change them):

- `host_actions = true`: `pause_host` and `resume_host`, for one named worker. See [Host actions](#host-actions).
- `ticket_actions = true`: `ticket.approve`, `ticket.hold`, `ticket.set_priority` and `ticket.move`. See
  [Ticket actions](#ticket-actions). **This lets web accounts start work on your workers.**

The two switches are independent: with only one on, a request of the other group is refused as
`unknown_request` and nothing runs.

Whoever may write and approve tickets (`author`) can make an agent run any instruction on your
workers.

### What is shared

`state` (hosts, queues, runs, outcomes, costs, pauses, ids, the name of the tracker a ticket came from and the item's
type there) is always shared. On top of it:

| Section | Contains |
|---|---|
| `tickets` | titles, bodies, labels, agent summaries, branch names, PR links, changed file names, and which item of another tracker a ticket came from (id, key, parent, link, version), its group and release |
| `logs` | a run's log while someone looks at it, and the last 200 lines of a failed run |
| `config` | the configuration without secret values |
| `prefect` | Prefect objects |

Logs are redacted on the Bridge, but redaction cannot catch every secret that an agent prints.

## The `[cloud]` table

```toml
[cloud]
url    = "https://connect.example.org"
token  = "file:/home/me/.config/torca/cloud-token"   # a secret reference, never the token
accept = ["tickets"]                                 # [] = read-only
share  = ["tickets", "logs"]                         # on top of state
```

- `url` must be `https://`. Plain `http://` is accepted only for a loopback address (`localhost`,
  `127.0.0.1`, `::1`), for tests.
- `token` is a secret reference: `file:PATH` (what `connect` writes) or `env:NAME`.
- `accept` and `share` list each name once.

## Change what the service may do

Only on the Bridge: the party that receives a permission cannot change it. These commands edit
`torca.toml` and never call the service; the connector sends the new policy with its next `hello`.

```sh
torca cloud accept tickets
torca cloud accept config --remove
torca cloud share logs
torca cloud share tickets --remove
```

Accepting a scope the token does not allow is written, with a warning: it takes effect when the
UI raises the token's scope.

## Status

```sh
torca cloud status
```

shows the service, the token reference, the scopes the token had at connect, `accept` and `share`.
It reads local files only. `--json` prints the same as JSON.

## Disconnect

```sh
torca cloud disconnect
```

says `bye` to the service, deletes `cloud-token` and the pinned keys, and removes the `[cloud]`
table; the rest of `torca.toml` stays as it is. If the service cannot be reached, the Bridge is
disconnected anyway and a warning says `bye` was not sent; revoke the token in the UI. A token held
in another file or in `env:` is not touched.

## Run the connector

```sh
torca cloud run
```

pushes this Bridge's state to the service until it is stopped (Ctrl-C or `SIGTERM`; it then says
`bye`). Only one runs per state folder; a second one exits at once. Under systemd, run it as a
service of its own with `Restart=on-failure`.

What it does:

1. `hello`: ties the token to this installation and gets the Bridge id, the limits and the sync
   interval from the service.
2. `sync` at the interval the service sets (30 s when idle): the records whose content (`rev`)
   changed since the service last stored them, the keys of records that are gone, and the events
   of `torca.db` after the last position the service holds, oldest first. A backlog is sent in
   pages of at most 500 events and 500 records, with no wait between pages.
3. `bye` when stopped.

It runs nothing the service sends back, except the host and ticket actions below when you turned them on:
other requests and token-rotation hints in an answer are logged once and dropped. Events go out as type, time and ids only.

### Run logs

With `logs` shared (and only then; otherwise a watched log is logged once and ignored):

- **Live log.** While someone looks at a run in the UI, the service lists the topic
  `log:<run key>` (the key of the `run` record, the job key) in its `sync` answers. After each
  `sync` the connector sends that run's Prefect log lines with `/connect/v1/logs`, from the offset
  the service asks for, in chunks of at most `max_log_chunk_bytes` (64 KB) and at most four calls
  per run and `sync`, so a long log never holds up the loop. When the run is finished and every
  line was sent the last chunk says `end`. The connector remembers in memory where each run stands;
  after a restart it first asks the service which offset it wants, so nothing is sent twice. A run
  that is not this installation's is refused and none of its lines are read.
- **Tail of a failed run.** When a run ends badly (task failed, timeout, infrastructure failure,
  quota exhausted, expired login), its last 200 lines are sent once, marked `tail`. The runs sent
  are kept in `cloud-state.json`, so a restart does not send them again. Runs that ended before
  `logs` was first shared are not sent.
- **Redaction.** Every line goes through the stream redactor first, so a secret split across two
  lines or two chunks is still replaced. When a sync has read to the current end of a running run's
  log, every complete line is sent at once, except what the next lines could still complete: the
  lines from where they end with the first part of a registered secret (also when it is wrapped
  over several lines), an unfinished private key, and a `Bearer` followed only by blank lines.
  Those wait for more lines or the end of the run. While a sync is still reading, the last 256
  characters wait.
- A line that reaches Prefect late with an older time is still sent (out of order), however many lines came
  with it: the connector notices that the log moved in front of what it read and reads back until it finds its
  place (up to 200,000 lines of a run are remembered; beyond that only the last 50 lines are checked).
- **What the log holds.** The agent's console (`logs/console.log`: what it said, its tool calls with input and
  output, so **source code**) is written to the run log while the job runs. With `logs` shared it reaches the web
  in the live log and in the 200-line tail of a failed run. The target is a line on screen within about 5 s while
  someone watches; torca's part is 3 to 4 s, the rest is the service's sync interval (see
  [timing](jobs.md#how-fast-a-line-arrives)). Do not share `logs` if that code must not leave
  the host.

The service address must be `https://`. On the Bridge host the local app is reached as
`http://127.0.0.1:<port>`; plain `http://` is refused for any other address. Redirects are never
followed.

### State

`cloud-state.json` in the state folder (mode 0600) keeps the epoch, the last event position the
service stored, the `rev` of each record it has and the runs whose log tail was sent. It holds no
token. If the file is lost, or
`torca.db` no longer holds the last event sent (a store restored from a backup), the connector
starts a new **epoch**: the service drops its copy and gets a full one. Connecting with another
token sends every record again.

### When the service says no

| Answer | The connector |
|---|---|
| network error, `5xx`, a redirect | retries after 2, 4, 8 … up to 300 s, with random spread |
| `429` | waits the `retry_after_s` the service gives, then goes on |
| `401` (token revoked or expired) | stops; it stays stopped, without calling the service, until `torca cloud connect` stores a token again |
| `409` | stops: another installation, or another running connector, uses this token |
| `426` | stops: upgrade torca |

It exits with status 1 and one line saying what to do; a requested stop exits with 0.

## Tokens in logs

Connection tokens (`torca_c_…`) and host tokens (`torca_h_…`) are replaced by `[REDACTED]` in every
log, report and event torca writes, like other known token shapes.

## Host actions

The web app can stop new work reaching one worker and let it start again, the same as
`torca pause host:H` and `torca resume host:H`. Nothing else: no other scope (`all`, a project, a
runner), no other action, no duration or free text.

```toml
[cloud]
accept = ["tickets"]
host_actions = true      # default false
```

A request runs only if **all** of these hold: `host_actions` is `true`; `tickets` is in `accept` and
in the token's scopes; the request is signed by a service key pinned at `torca cloud connect`; it is
for this Bridge and its current epoch; it has not expired (at most one hour of life); its id was
not seen before (ids are kept in `cloud-state.json`, so a request runs at most once, also after a
restart; one that was started when the connector stopped is reported as `unknown` and not run
again). Then:

- `pause_host` pauses `host:H` like the command, with no end (`torca resume host:H` lifts it). `H` must
  be a host that has sent a report. The pause is marked `set_by: cloud:<member>` (as the web app sent
  it) and its note names the member and the request id.
- `resume_host` removes the pause of scope `host:H` and no other: an `all`, project, runner or
  account pause stays. A host without a pause is `done` with `lifted: false`.
- Each action writes one Bridge event, `cloud.host_paused` or `cloud.host_resumed`, with the host,
  the request id and who asked. Like every event of an unknown type it reaches the web as type, time
  and ids only.

To do this, `torca cloud run` opens the Bridge's store for writing the first time a host or ticket action
runs (it only reads it otherwise). The result of each request (`done`, `refused`, `failed`,
`unknown`) goes to the service in the next `sync`; the protocol is in
[cloud-protocol.md](cloud-protocol.md#host-actions).

## Ticket actions

The web app can approve, hold, reprioritise and move tickets, the same as `torca ticket approve`,
`torca ticket hold`, `torca ticket set --priority` and `torca ticket move --top | --bottom | --before`.
Nothing else: no cancel, requeue, new tickets, queues or projects.

```toml
[cloud]
accept = ["tickets"]
ticket_actions = true    # default false
```

**This lets the members of the web account start work on your workers**: an approved ticket is
ready, and the next intake pass (within 30 s) hands it to an agent, which runs its text. Turn it on
only if everyone who can use the web account may do that here.

A request runs only under the same conditions as a host action (switch on, `tickets` in `accept`
and in the token's scopes, signed by a pinned key, this Bridge and epoch, not expired, an id not
seen before, arguments exactly as defined). Then:

- `ticket.approve` names, for each ticket, the digest of the title and text the person was shown
  (the `digest` of the `ticket` record). The Bridge compares it with the ticket's present text in
  the same store transaction that makes the ticket ready; a ticket whose text changed is skipped
  with a sentence, never approved. A ticket that is ready already is reported as unchanged.
- `ticket.hold` holds ready tickets again; held ones are unchanged.
- `ticket.set_priority` and `ticket.move` check what the person saw (the request's `expect`: state
  and last change), in the same transaction; a ticket that changed or started meanwhile is refused
  with `changed`. `urgent` is refused, with the command's sentence, while `[intake] urgent_priority`
  is not set.
- Each change is recorded in the ticket's history with `cloud:<member>` and the request id, and
  each request that ran writes one Bridge event (`cloud.tickets_approved`, `cloud.tickets_held`,
  `cloud.ticket_priority_set` or `cloud.ticket_moved`) with ids, the request id and who asked;
  never ticket text.

The connector does not start an intake pass: the next one takes the change into account by itself.
Results carry what the web app needs to undo a change; see
[cloud-protocol.md](cloud-protocol.md#ticket-actions).

**What the digest covers.** Title and text only. Everything else that decides what runs for a
ticket (project, repository, start branch, push target, prerequisites and its overrides such as
model, route or runner) is fixed when the ticket is added: no command changes it later. What can
change is the project's configuration in `torca.toml`, which applies to every ticket of the project.

**Keys.** Only the keys pinned at connect are trusted. After the service rotates its signing key,
run `torca cloud connect` again before host and ticket actions work.
