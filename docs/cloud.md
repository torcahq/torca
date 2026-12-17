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

Whoever may write and approve tickets (`author`) can make an agent run any instruction on your
workers.

### What is shared

`state` (hosts, queues, runs, outcomes, costs, pauses, ids) is always shared. On top of it:

| Section | Contains |
|---|---|
| `tickets` | titles, bodies, labels, agent summaries, branch names, PR links, changed file names |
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

## Tokens in logs

Connection tokens (`torca_c_…`) and host tokens (`torca_h_…`) are replaced by `[REDACTED]` in every
log, report and event torca writes, like other known token shapes.
