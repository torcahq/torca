# Connecting a web app: torca webOS and hosted ones

A web app shows what your Bridge is doing and, if you allow it, asks the Bridge to do a few things
(cancel a ticket, pause a project). There are two kinds:

1. **torca webOS, hosted by you.** It is free and optional, and its source is at
   <https://github.com/torcahq/torca-webos>. It has its own install guide. This is the way to start:
   nothing about your tickets leaves your machines.
2. **A hosted one**, run by somebody else. You connect to its address in the same way.

The Bridge connects out to the web app; it never listens on a port. Without a `[cloud]` table in
`torca.toml` nothing connects and no command prints anything new.

**The Bridge needs Linux or WSL2.** The web app itself also runs on macOS, but the machine that runs
`torca web run` is the Bridge's.

The commands are `torca web connect|status|accept|share|disconnect|run`. `torca cloud` is the older name of
the same group; it keeps working, without a warning. The `[cloud]` table, `TORCA_CLOUD_URL` and the protocol name
do not change.

This page covers the commands on the Bridge. The protocol is described in
[cloud-protocol.md](cloud-protocol.md).

## Which address

The address you give to `--url` is the address of the web app, as the Bridge reaches it:

- **`http://127.0.0.1:3310`** when the web app runs on the same machine as the Bridge (3310 is the port
  of a default install; use the port you chose). Nothing leaves the machine, so plain `http` is fine.
- **`https://web.example.org`** (your own address) for any other machine. Plain `http` is refused for every address but the
  machine's own (`localhost`, `127.0.0.1`, `::1`), and redirects are never followed.

The simplest setup is the same machine: install the web app next to the Bridge and use the first address.
Use another machine only when you want to see the UI from elsewhere, and put TLS in front of it.

## Connect

Create a connection token in the web app (Settings → Bridges → Add a Bridge). The page shows it once.
On the Bridge run:

```sh
torca web connect --url http://127.0.0.1:3310 --token -
```

and paste the token. `connect`:

1. checks the token with the service (a `hello` call; nothing is accepted or shared yet),
2. shows the scopes of the token in plain words,
3. asks for each scope whether this Bridge accepts it (default no), and for each section whether
   it is shared (default yes, `prefect` no; `config` only when the `config` scope is accepted),
4. writes the token to `cloud-token` next to `torca.toml` (mode 0600), pins the service's signing
   keys in the state folder (`cloud-keys.json`), and adds a `[cloud]` table to `torca.toml`.

After a successful `connect` the command prints (not with `--json` or `--quiet`):
`Next: start sending with 'torca web run', or run 'torca up', which starts it too.`

The service address can also come from `TORCA_CLOUD_URL`, or from an existing `[cloud]` table when
you connect again (after a revocation, say). Connecting again updates the table in place; its
comments stay.

Without a terminal (a script, a pipe) nothing is asked and **nothing is accepted or shared** unless
named:

```sh
printf '%s\n' "$TOKEN" | torca web connect --url http://127.0.0.1:3310 --token - --accept tickets --share tickets,logs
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

Of the `tickets` requests this torca runs two kinds, each only with its own switch in `[cloud]`
(default `false`, set by hand in `torca.toml`; the service cannot change it): with
`host_actions = true`, `pause_host` and `resume_host` for one named worker (see
[Host actions](#host-actions)); with `ticket_actions = true`, approve, hold, reprioritise and move
tickets (see [Ticket actions](#ticket-actions)); with `queue_actions = true`, make, change and pause
ticket queues (see [Queue actions](#queue-actions)). With one on, the requests of the others are
refused.

Whoever may write and approve tickets (`author`) can make an agent run any instruction on your
workers.

### What is shared

`state` (hosts, queues, runs, outcomes, costs, pauses, ids, the name of the tracker a ticket came from and the item's
type there) is always shared. On top of it:

| Section | Contains |
|---|---|
| `tickets` | titles, bodies, labels, agent summaries, branch names, PR links, changed file names, and which item of another tracker a ticket came from (id, key, parent, link, version), its group and release |
| `logs` | a run's log while someone looks at it, the last 200 lines of a failed run |
| `config` | the configuration without secret values |
| `prefect` | Prefect objects |

Logs are redacted on the Bridge, but redaction cannot catch every secret that an agent prints.

## The `[cloud]` table

```toml
[cloud]
url    = "http://127.0.0.1:3310"                    # the web app, see "Which address"
token  = "file:/home/me/.config/torca/cloud-token"   # a secret reference, never the token
accept = ["tickets"]                                 # [] = read-only
share  = ["tickets", "logs"]                         # on top of state
```

- `url` is `http://127.0.0.1:<port>` for a web app on this machine and `https://` for any other (see
  [Which address](#which-address)). Plain `http://` is accepted only for a loopback address (`localhost`,
  `127.0.0.1`, `::1`).
- `token` is a secret reference: `file:PATH` (what `connect` writes) or `env:NAME`.
- `accept` and `share` list each name once.

## Change what the service may do

Only on the Bridge: the party that receives a permission cannot change it. These commands edit
`torca.toml` and never call the service; the connector sends the new policy with its next `hello`.

```sh
torca web accept tickets
torca web accept config --remove
torca web share logs
torca web share tickets --remove
```

Accepting a scope the token does not allow is written, with a warning: it takes effect when the
UI raises the token's scope.

## Status

```sh
torca web status
```

shows the service, the token reference, the scopes the token had at connect, `accept` and `share`.
It reads local files only. `--json` prints the same as JSON.

## Disconnect

```sh
torca web disconnect
```

says `bye` to the service, deletes `cloud-token` and the pinned keys, and removes the `[cloud]`
table; the rest of `torca.toml` stays as it is. If the service cannot be reached, the Bridge is
disconnected anyway and a warning says `bye` was not sent; revoke the token in the UI. A token held
in another file or in `env:` is not touched.

## Run the connector

```sh
torca web run
```

pushes this Bridge's state to the service until it is stopped (Ctrl-C or `SIGTERM`; it then says
`bye`). Only one runs per state folder; a second one exits at once. Under systemd, run it as a
service of its own, [`torca-web.service`](examples/systemd/torca-web.service), with `Restart=on-failure` (see
[the connector unit](operations.md#the-web-connector-unit)); with `torca up` you do not need it.

What it does:

1. `hello`: ties the token to this installation and gets the Bridge id, the limits and the sync
   interval from the service.
2. `sync` at the interval the service sets (30 s when idle): the records whose content (`rev`)
   changed since the service last stored them, the keys of records that are gone, and the events
   of `torca.db` after the last position the service holds, oldest first. A backlog is sent in
   pages of at most 500 events and 500 records, with no wait between pages.
3. `bye` when stopped.

It runs nothing the service sends back, except the two host actions below when you turned them on:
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

The address rule is the one in [Which address](#which-address): `http://127.0.0.1:<port>` for a web app on this
machine, `https://` for any other, and redirects are never followed.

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
| `401` (token revoked or expired) | stops; it stays stopped, without calling the service, until `torca web connect` stores a token again |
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
in the token's scopes; the request is signed by a service key pinned at `torca web connect`; it is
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

To do this, `torca web run` opens the Bridge's store for writing the first time a host action
runs (it only reads it otherwise). The result of each request (`done`, `refused`, `failed`,
`unknown`) goes to the service in the next `sync`; the protocol is in
[cloud-protocol.md](cloud-protocol.md#host-actions).

**Keys.** Only the keys pinned at connect are trusted. After the service rotates its signing key,
run `torca web connect` again before host actions work. A key in `cloud-keys.json` that does not
read back (an expiry that is not a time with a zone, a field of the wrong type) is not used, and
the log names the file and the field; `torca web status` lists only the keys in use.

## Ticket actions

The web app can approve, hold, reprioritise and move tickets, the same as `torca ticket approve`,
`torca ticket hold`, `torca ticket set --priority` and `torca ticket move --top | --bottom | --before`.
Nothing else: no cancel, requeue or new tickets, no projects (queues have their own switch, see
[Queue actions](#queue-actions)).

```toml
[cloud]
accept = ["tickets"]
ticket_actions = true    # default false
```

**This lets web accounts start work on your workers.** An approval makes a held ticket ready, and
the next intake pass gives it to an agent that runs on a worker with the ticket's text as its
instructions. Turn it on only if everyone who can act on this Bridge in the web app may do that.

The checks are those of [host actions](#host-actions) (both settings are independent: `ticket_actions`
alone does not run `pause_host`). Then:

- `ticket.approve` names, for each ticket, the digest of the text the person saw. The Bridge compares
  it with the text it holds, in the same transaction that makes the ticket ready; a ticket whose text
  is not the one shown is skipped, never approved. A ticket already ready is reported unchanged.
- `ticket.hold` holds ready tickets again; started tickets are skipped with a reason.
- `ticket.set_priority` takes a band word or a number from 0 to 100, like the command; `urgent` is
  refused without `[intake] urgent_priority`. `ticket.move` moves to the top, the bottom (after the
  other tickets of the same priority, which does not change) or right before another ticket of the
  same project. Both are refused, and change nothing, when the ticket is no longer in the state or
  version the person saw, or was started meanwhile.
- The ticket's history says who asked (`cloud:<member>`) and the request id, and each request writes
  one Bridge event (`cloud.tickets_approved`, `cloud.tickets_held`, `cloud.ticket_priority_set`,
  `cloud.ticket_moved`) with ids only. The next intake pass (every 30 s) acts on the change.

To do this, `torca web run` opens the Bridge's store for writing while a ticket request runs. The
protocol, results and what the service must do are in
[cloud-protocol.md](cloud-protocol.md#ticket-requests).

## Queue actions

The web app shows the [ticket queues](ticket-queues.md) (record `tqueue`, and each ticket's and
project's queue) whenever the Bridge is connected. To let it change them as well:

```toml
[cloud]
accept = ["tickets"]
queue_actions = true    # default false
```

It can then make, change, delete, restore and assign queues (a rename is refused) and pause and resume them, the
same as `torca queue add | set | rm | restore | assign` and `torca pause | resume
queue:<q>`. Nothing else. (`project.set` of older web apps is refused: the share, limit and queue are settings of the queue.)

**Only administrators may change queues, and the Bridge cannot check that.** It cannot see a
member's role: it runs any `queue.*` or `project.set` request that the service signed. Whoever
turns this setting on trusts the service to sign them only for the account's administrators. A
queue or project change decides what starts first on every worker, for every project.

The checks are those of [host actions](#host-actions); the three settings are independent. Then:

- Queues are named by id only; a name, or a queue that is deleted or unknown, is refused.
- A change whose `expect.changed_at` is not the queue's `changed_at` now is refused and changes
  nothing; so are deleting a queue that has a ticket not done or cancelled, or the one that
  holds tickets without a queue of their own, renaming a queue and
  choosing a default queue, with the command's sentence.
- The queue's history names who asked (`cloud:<member>`), and each request writes one Bridge event
  (`cloud.queue_added`, `cloud.queue_set`, … `cloud.queue_resumed`) with the queue id, the request
  id and who asked. The result carries what the web app needs to undo the change.
- `project.set` is always refused, with a result that says the setting moved to the queue (`queue.set`,
  `queue.assign`); nothing is written.

The protocol, results and what the service must do are in
[cloud-protocol.md](cloud-protocol.md#queue-requests).
