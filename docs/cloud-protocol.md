# The torca Cloud protocol, `torca.cloud/1`

The connector on a Bridge (`torca cloud run`) talks to torca Cloud with this protocol. This page is for
people who build or check another side of it: the service, a fake, a proxy. The models live in
`src/torca/contracts/cloud/`, the JSON Schema in [`schemas/cloud-1.json`](schemas/cloud-1.json), and
golden examples for every message in `tests/contracts/cloud/`.

## Calls

All calls are HTTPS `POST` from the connector to the service, JSON (gzip allowed), with
`Authorization: Bearer <connection token>`. The connector never listens on a port.

| Path | Sends | Answer |
|---|---|---|
| `/connect/v1/hello` | `hello` | `hello_answer` |
| `/connect/v1/sync` | `sync` | `sync_answer` |
| `/connect/v1/logs` | `logs` | `logs_answer` |
| `/connect/v1/rotate` | `rotate` | `rotate_answer` |
| `/connect/v1/bye` | `bye` | `bye_answer` |

Every message is a JSON object with two fixed members:

```json
{"schema": "torca.cloud/1", "message": "sync", "...": "..."}
```

`schema` names the protocol and its major; `message` names the message. A message of another major is
a version error, not a validation error.

### Refusals

Any call the service does not carry out is answered with a `refusal` and an HTTP error status:

```json
{"schema": "torca.cloud/1", "message": "refusal",
 "refusal": {"code": "upgrade_required", "reason": "…", "retry_after_s": null,
             "protocols": ["torca.cloud/2"]}}
```

The same `refusal` object is used when a Bridge does not run a request (inside a `RequestResult`) and
when a topic may not be answered. Codes (`RefusalCode`):

| Code | HTTP | Meaning |
|---|---|---|
| `bad_request` | 400 | the body does not match the schema |
| `unauthorized` | 401 | token unknown, revoked or expired |
| `other_instance` | 409 | another connector instance uses this token |
| `other_installation` | 409 | the token belongs to another installation |
| `too_large` | 413 | over a limit sent in `hello_answer.limits` |
| `upgrade_required` | 426 | no common major; `protocols` lists what the service speaks |
| `rate_limited` | 429 | wait `retry_after_s` |
| `unavailable` | 500, 503 | retry with back-off |
| `unknown_request` | — | the Bridge has no handler of that name, or the arguments do not fit |
| `bad_signature` | — | the signature does not verify under a pinned key |
| `wrong_bridge` | — | the request names another Bridge or epoch |
| `expired` | — | outside `not_before` … `expires_at` in corrected Bridge time |
| `replay` | — | the request id was seen before |
| `scope_not_accepted` | — | the scope is not in `[cloud] accept` |
| `changed` | — | what the person saw is no longer true |
| `not_shared` | — | a topic needs a section the Bridge does not share |
| `foreign` | — | the subject (a run) is not this installation's |
| `failed` | — | the handler ran and gave an error; `reason` is its message, redacted |

A receiver keeps a code it does not know as text.

## Forward compatibility

Within major 1 changes are additive only.

- A receiver **ignores fields it does not know**, at every level. Nothing fails.
- A record of a **kind it does not know** is kept as an untyped record and ignored; it never enters
  typed data.
- An **event type it does not know** parses like any other event.
- Enumerated values (ticket states, phases, outcomes, refusal codes) are strings; an unknown value is
  kept as it is.
- A new major needs both sides to list it: the connector in `hello.protocols`, the service in its
  answer (`protocol`) or in a `426` refusal.

The one exception is a request's `args`: they are strict, because a request whose meaning is not fully
understood must not run.

## Records, events, topics

A **record** is the current state of one thing:

```json
{"kind": "queue", "key": "default", "rev": "<sha-256 hex>", "as_of": "2026-12-16T10:00:00Z",
 "data": {"route": "default", "unstarted": 3, "running": 1, "hosts": ["worker-1"], "no_host": false}}
```

The connector sends a record only when its `rev` changed, and a `removed` entry (`{kind, key}`) when
the thing is gone. `rev` is opaque to the service; the connector computes it as the SHA-256 of the
canonical JSON of `data` (floats written as text first).

R3.0 kinds, one module each in `src/torca/contracts/cloud/kinds/`:

| Kind | Key | Shared section |
|---|---|---|
| `host` | host name | state |
| `queue` | route | state |
| `tqueue` | queue id (`q_...`) | state |
| `ticket` | ticket id | state (`title`, `branch`, `pr_url`, `touches`, `group`, `release` and `source_*` except `source_system` and `source_type` only with `tickets`) |
| `ticket_text` | ticket id | `tickets` |
| `run` | job key | state |
| `result` | ticket id | `tickets` |
| `pause` | scope | state |
| `budget` | `<scope>/<period>` | state |
| `quota` | `<runner>/<window>` | state |
| `project` | name | state (`repo`, `publisher`, `base_branch` and `limits` only with `config`) |
| `notice` | notice id | state |
| `sample` | time, `YYYY-MM-DDTHH:MM:SSZ` | state |
| `plan` | `current` | state (reason texts cut down as in `ticket` without `tickets`) |
| `merge_lane` | project name | state (`pause_reason` only with `tickets`) |
| `merge_entry` | `<project>#<pull request number>` | state (`pr_url`, `title`, `author`, `head_branch`, `base` and `reason` only with `tickets`) |
| `merge_run` | run id | state (`signature`, `failing` and `output_tail` only with `logs`) |
| `merge_cause` | cause id | state (`needs_you_reason` only with `tickets`, `signature` only with `logs`) |

`plan` is the forecast of what starts next ([work queues](queues.md#what-starts-next-and-where)): `at` (the pass
whose picture it is), `horizon_s`, `lookahead`, `placed`, `cut`, `old`, and `tickets`, each with `ticket_id`,
`project`, `position`, `likely_host`, `wave`, `eta_s`, `starts_at` (both to the minute), `code` and `reason`; a
ticket without `position` is not in line. It is sent again only when a position, reason, host or the minute of an
expected start changed. A service that does not know the kind keeps it untyped and ignores it.

`tqueue` is one [ticket queue](ticket-queues.md), as `torca queue list` shows it: `id`, `name`,
`priority` (`high`, `normal`, `low`), `weight`, `share_pct`, `max_running` (`null`: no limit),
`route` (the route it was made for, or `null`), `default`, `paused` (a pause of `queue:<id>` holds),
`projects`, `running`, `ready`, `held`, `changed_at`, `changed_by`, `deleted_at` and `old_names`
(each old name that still finds the queue, with the time it stops). `share_pct` is the weight over
the weights of the live queues of the **same priority**, as the planner shares; it is rounded to one
place, so an unchanged queue keeps its `rev`. A deleted queue is sent with `deleted_at` while it can
be restored (7 days), then as removed. The kind `queue` (a route with two counts) is unchanged; a
service that does not know `tqueue` ignores it. `ticket` carries `queue` (the id of the ticket's
queue, decided as the planner decides it), `band` (`urgent`, `high`, `normal`, `low`, after
`[intake] urgent_priority`), `priority_set_by` and `priority_set_at`, `tracker_priority` (the tracker's own
word, such as `P1`, section `tickets`; `null` when it gave none) and `follows_tracker` (`priority` follows that
word through the project's `tracker_priorities`; `false` once a person set it, and for every ticket of an older
Bridge). `project` carries `queue`, and in section
`state` the values in effect (`torca project list`): `weight`, `max_running` (`null`: no limit), the counts
`running`, `ready` and `held`, `set_by` and `set_at` of the value a person set last (both `null` while only
`torca.toml` decides), and `digest` (below, `project.set`). `set_by` is `cloud:<member>`, or just `cli` for a
change made at the Bridge: the local user and host name are never sent. `weight` was listed under `config` before and never filled.

`pause` is one pause, as `torca status` shows it: `scope`, `reason`, `since`, `until` (`null`: until resumed),
`set_by`, `auto_resume`, `note`, `active`, and `changed_at`, the pause's **mark**. A second pause of a scope
that is paused already is merged into the first (the one that lasts longer decides `until`, `set_by` and
`note`), so a later pause that ends sooner shows nowhere else; `changed_at` is `since` until a pause is merged
in, then the time of the last merge; it moves on with every newer pause, not when the same one comes again. A pause set again after a resume has a
new `since`, so a mark never names another pause. A Bridge before 1.5.9 sends no `changed_at`. The pauses
store (`torca_pauses`) keeps the mark as `changed_at` of each pause once one was merged in; a pause stored
without it (by the version before) was never merged, and a worker that does not know the field ignores it,
so the store needs no newer `min_worker_version`.

The four `merge_*` kinds are the [merger](merger.md), sent only for a project that has it on: with no
project that has it on, none is sent. `merge_lane` is one project's lane: `state` (`green`, `untested`,
`testing`, `red`, `bisecting`, `fixing`, `needs_you`), `paused` with `paused_by`, `paused_at` and
`pause_reason`, `head_sha` and `head_seen_at` (the base branch's head at the last look), `green_sha` and
`green_at` (the newest commit with a passed run), `api_remaining`, `api_limit` and `api_resets_at` (from the last
GitHub answer), `last_round_at`, `updated_at`, `settings` (the merger's settings in effect, without branch and
command names), `entries` (the sent entries counted by state), `oldest_ready_at`, and `numbers` for the last
`period_s` (86400) seconds, each with its sample: `wait_median_s` (ready to merged) of `wait_n` pull requests,
`red_s` (whole minutes) over `red_n` causes, `runs_n` finished runs of which `runs_failed` failed and
`runs_flaky` were flaky, and `merged_with_proof` of `merged_n` merged pull requests. A lane before its first pass
is `untested` with no commit. `merge_entry` is one pull request: `id`, `project`, `pr_number`, `pr_url`,
`title`, `author`, `ticket_id` (`null` for one torca did not open), `kind` (`work`, `fix`, `revert`, `foreign`),
`head_branch`, `head_sha`, `base`, `state` (`waiting`, `ready`, `merging`, `merged`, `landed`, `conflict`,
`culprit`, `reverted`, `closed`, `held`), `reason`, `proof` (`job_key`, `commit`, `commands_digest`, `passed`,
`at`; the host that ran it is not sent), `first_seen_at`, `ready_at`, `merged_at`, `merge_sha`, `landed_at`,
`held_by`, `held_at`, `cause_id`, `updated_at`. `merge_run` is one test run: `id`, `project`, `kind` (`head`,
`retest`, `bisect`, `confirm`, `candidate`, `proof`), `sha`, `green_sha` (the range is `green_sha..sha`),
`covers` (merged pull requests in the range), `state` (`queued`, `running`, `passed`, `failed`, `flaky`, `lost`,
`cancelled`), `job_key`, `host`, `tries`, `signature`, `failing` (up to 50 test names), `output_tail` (redacted,
at most 8 kB), `cause_id`, `queued_at`, `started_at`, `finished_at`, `updated_at`. `merge_cause` is one thing
that broke the base: `id`, `project`, `signature`, `state` (`open`, `bisecting`, `fixing`, `reverting`,
`closed`, `needs_you`), `closed_as` (`fixed`, `reverted`, `flaky`, `passed_on_retest`, `by_person`),
`first_run_id`, `red_sha`, `green_sha`, `culprit_entry_id`, `culprit_sha` (without an entry: a commit the merger
did not merge), `fix_attempts`, `fix_ticket_id`, `opened_at`, `closed_at`, `needs_you_reason`, `updated_at`. An
entry that is `landed`, `reverted` or `closed`, a finished run and a closed cause are sent for 7 days after they
became final, then as removed. `paused_by` and `held_by` are `cloud:<member>`, or `cli` for a change made at the
Bridge. A service that does not know these kinds ignores them. The `merger.*` events, and the `gate.*` and
`landing.*` events, keep their ids, counts, states and commit ids in `state` and their titles, branch names,
links and reasons in `tickets`; test output is never in an event, except a `merger.*` event's
`signature` (the failing command and a line of its output), which is sent only with `logs`. A `merger.*`
event's `by` is shown the same way as `paused_by`.

An **event** is a row of `events` or `ticket_events`: `{table, id, time, type, ticket_id, job_key,
actor, data}`. It is unique per Bridge on `(epoch, table, id)`; a repeat is ignored.

A notice the Bridge sends travels as the event that records it, as `reconcile.work_stuck` does. The
`queue_idle` notice ([ticket queues](ticket-queues.md#when-a-queue-starts-nothing)) is the event
`reconcile.queue_idle` with `queue` (the id), `name`, `waiting`, `since` and `reason` (a short label such as
`limit reached` or `behind queue nightly`), all in `state`; `reconcile.queue_idle_ended` (`queue`, `*` for every
queue, and `why`: `nothing_to_start`, `started`, `held`, `resumed` or `bridge_start`) marks the end of an episode, of a hold
or a Bridge start. A service that does not know these types keeps them untyped.

A **topic** is what someone looks at now, named `<source>:<argument>`, e.g. `log:<run id>`. The
service lists topics in `sync_answer.topics`; the connector answers `log:` topics with `logs` calls.

For `log:<run key>` the argument is the key of a `run` record (the job key), and `logs.run_id`
carries the same key. Lines are numbered from 0 in the order the Bridge sends them, after
redaction. The connector:

- answers only with `logs` shared and only runs of its own installation (refusal `foreign`
  otherwise, kept on the Bridge: nothing is sent);
- starts with an empty `logs` call (`offset` 0, no lines) when it does not know the service's
  position, and then sends from `logs_answer.next_offset`; on `stop` it stops sending that run
  until the topic is listed again;
- sends chunks of at most `limits.max_log_chunk_bytes` (counting UTF-8 bytes of the lines; a longer
  line is cut), at most four calls per topic and `sync`;
- sets `end` on the last chunk of a finished run;
- sends the last 200 lines of a run that ended badly once, with `tail` and `offset` 0, whether
  anyone watches or not.

Times are RFC 3339 in UTC with `Z`.

## Requests

The service sends requests to a Bridge in `sync_answer.requests`:

```json
{"id": "01JFX6B8RX4F5S6T7V8W9X0Y1Z", "name": "ticket.cancel", "scope": "tickets",
 "bridge_id": "brg_7Kq2", "epoch": "01JFX3Q5ZK0000000000000000",
 "args": {"ticket_id": 42},
 "expect": {"state": "running", "changed_at": "2026-12-16T09:55:00Z", "digest": null},
 "created_by": "cloud:mem_3Fq9", "created_at": "2026-12-16T10:00:04Z",
 "not_before": "2026-12-16T10:00:09Z", "expires_at": "2026-12-16T10:05:04Z",
 "key_id": "test-2026-1", "signature": "<base64url>"}
```

`expect` is what the person saw; only the members given are checked. A service must not rely on an
`expect` member added in a later minor with a Bridge whose `hello` names an older torca.
`expect.pause_changed_at` (1.5.9) is the mark (`changed_at`) of the pause the person saw; only
`resume_host` and `queue.resume` check it (see [the Undo of a pause](#undo-of-a-pause)). A member that
is `null` or left out is not checked.
`expect.state` is a ticket state (`held`, `ready`, `claimed`, `running`, `in_review`, `done`,
`blocked`, `cancelled`, `retry`); another one is refused as `bad_request`, for that request only:
the rest of the `sync_answer` is taken. The Bridge reports in its next `sync`:

```json
{"id": "01JFX7C9SY5G6T7V8W9X0Y1Z2A", "state": "refused",
 "refusal": {"code": "changed", "reason": "This ticket changed while you were looking at it."},
 "result": {}, "finished_at": "2026-12-16T10:00:08Z"}
```

`state` is `done`, `refused` (a check failed, nothing ran), `failed` (the handler gave an error) or
`unknown` (started before a crash, not run again).

## Host actions

A torca runs three kinds of request, each turned on by its own `[cloud]` setting and only with
`tickets` in `[cloud] accept`: the host actions below with `host_actions = true` (see
[cloud.md](cloud.md#host-actions)), the [ticket requests](#ticket-requests) with
`ticket_actions = true` and the [queue requests](#queue-requests) with `queue_actions = true`. They
are independent: with one on, the requests of the others are refused as `unknown_request` and
nothing runs.

A Bridge says what it runs in `hello.policy`: `host_actions`, `ticket_actions` and
`queue_actions`, and `requests`,
the sorted names of the requests it runs now. **The service must not send a request that is not in
`requests`.** A Bridge of 1.5 or older sends no `requests`; there, `host_actions: true` means
`pause_host` and `resume_host`, and nothing else is run (it drops every request when it is off).
The host actions use the request envelope above, with `scope: "tickets"` and these members:

| `name` | `args` | Does |
|---|---|---|
| `pause_host` | `{"host": "<name>"}` | `torca pause host:<name>`: no new work starts there; running jobs go on. No end. |
| `resume_host` | `{"host": "<name>"}` | `torca resume host:<name>`: removes the pause of scope `host:<name>` only. |

`host` matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$` (no `:` or `/`: it can never name another scope) and
`args` takes no other member (a request with more is refused as `unknown_request`). `expect` is
ignored, except `expect.pause_changed_at` by `resume_host` ([Undo of a pause](#undo-of-a-pause)). `created_by` must be `cloud:` followed by 1 to 63 characters of `A-Z a-z 0-9 . _ @ + -`; it is
recorded as `set_by` of the pause and in the event, so it must identify the person on the web
account. `created_at` may not be more than 5 minutes ahead and `expires_at - created_at` may not
exceed 1 hour. The Bridge's time is corrected by `clock` of the last answer; a request is also expired when the
Bridge's own clock is more than 5 minutes past `expires_at`. `not_before` in the
future, and `expires_at` in the past, are refused as `expired`.

Example (signed with the public test key; the file is `tests/contracts/cloud/sync_answer_host.json`):

```json
{"id": "01JFX8D0TZ6H7V8W9X0Y1Z2A3B", "name": "pause_host", "scope": "tickets",
 "bridge_id": "brg_7Kq2", "epoch": "01JFX3Q5ZK0000000000000000",
 "args": {"host": "worker-1"},
 "expect": {"state": null, "changed_at": null, "digest": null},
 "created_by": "cloud:mem_3Fq9", "created_at": "2026-12-16T10:00:04Z",
 "not_before": null, "expires_at": "2026-12-16T10:05:04Z",
 "key_id": "test-2026-1", "signature": "<base64url>"}
```

**Checks, in order**, each failing as a `refused` result with the code given (nothing ran):

1. The object matches the request schema: `bad_request`. Then the signature, over the object as
   received, against a key pinned at connect (unknown `key_id`, bad signature, expired key):
   `bad_signature`. A pinned key whose `not_after` is not a time with a zone (or `null`), or whose
   `alg` is not `ed25519`, verifies nothing. A refusal at these two steps is sent once and not
   kept; the Bridge does not remember a request it cannot tell from a forgery.
2. `bridge_id` and `epoch` are the Bridge's: `wrong_bridge`.
3. Time: `created_at` far ahead (`bad_request`); life over 1 hour, `expires_at` passed, or
   `not_before` not reached: `expired`.
4. `name` is one of `hello.policy.requests` (its setting is on): otherwise `unknown_request`.
5. `scope` is the request's (`tickets` for all of them) and both the token (`hello_answer.scopes`)
   and `[cloud] accept` have it: `scope_not_accepted`. With `host_actions` and `ticket_actions`
   both off no request is looked at at all and none is reported.
6. `created_by` has the form above: `bad_request`. `args` fits: `unknown_request`.

A request that passes is entered in the Bridge's ledger (in `cloud-state.json`, written before it
runs) and runs. A request id is never run twice, also after a restart: the service may keep sending
a request until it sees the result, and the Bridge answers again with the same result. Then the
`sync.results` entry is one of:

| `state` | When | `result` / `refusal` |
|---|---|---|
| `done` | it ran | `pause_host`: `{"host", "paused": true, "since", "changed_at"}` (`changed_at`: the mark of the pause now in force); `resume_host`: `{"host", "lifted": bool}`. `"event": false` is added when the Bridge could not write its event. |
| `refused` | a check above failed, or one found while the request ran (a stale `expect`, a ticket already started; see [ticket requests](#ticket-requests)) | `refusal.code`, `refusal.reason`; a ticket request also sends its `result` |
| `failed` | a check passed, the action failed (`pause_host` for a host that never reported; Prefect down; the store could not be written) | `refusal.code` `failed`, `reason` redacted |
| `unknown` | the connector stopped while it ran; it is not run again | none |

Results are sent in the next `sync` after the request was taken, and again until a `sync` carrying
them was answered. A Bridge takes at most 10 requests from one answer and sends at most 20 results
in one `sync`; the service sends the rest again. The Bridge writes one event per action,
`cloud.host_paused` or `cloud.host_resumed` (`host`, `request_id`, `requested_by`).

**Service obligations.** Verify the member of your own account before signing: the Bridge trusts
`created_by` as signed. Never sign `args` from a client without checking `host`. Use a short
`expires_at` (minutes). A service must not send a request with a member name twice at any depth:
the Bridge ignores the whole answer's requests when it finds one.

### Undo of a pause

`resume_host` and `queue.resume` take `expect.pause_changed_at`: the mark (`changed_at`) of the pause
the person saw, from the record `pause` or, for an Undo, from the result of `pause_host` or
`queue.pause`. The Bridge compares it with the mark of the pause of that scope under the same lock as
the resume. Another mark (someone paused the scope again and the pauses were merged, or the pause
was lifted and set again) or no pause at all: `refused`, code `changed`, and nothing is lifted. The
web app then shows the pause as it is now and lets the person decide. Without it, both resume as
before (a `resume_host` of a host with no pause is `done` with `lifted: false`). `torca resume` on the
Bridge never checks a mark.

**Undo of `pause_host`**: `resume_host` with the result's `changed_at` as `expect.pause_changed_at`.
**Undo of `queue.pause`** when `changed`: `queue.resume` with the result's `changed_at` as
`expect.pause_changed_at` (and `expect.changed_at` as for every queue request). **A Resume button**
sends the `changed_at` of the record `pause` it shows. Send `expect.pause_changed_at` only to a Bridge
whose `hello` names torca 1.5.9 or later: an older one ignores it and lifts whatever pause holds the
scope, so do not offer the Undo there.

## Ticket requests

With `[cloud] ticket_actions = true` (and `tickets` accepted and granted) a Bridge runs four requests
on its tickets, each the same code as one `torca ticket` command. Envelope and checks are the ones
above, with `scope: "tickets"`; `args` is strict (an unknown member, a string for a number, `true` or
`1.5` for a priority: `unknown_request`). Ticket ids are whole numbers from 1.

| `name` | `args` | Same as |
|---|---|---|
| `ticket.approve` | `{"tickets": [{"id": 42, "digest": "<64 hex>"}]}`, 1 to 50 tickets; an id twice only with the same digest | `torca ticket approve` |
| `ticket.hold` | `{"ticket_ids": [42]}`, 1 to 50 | `torca ticket hold` |
| `ticket.set_priority` | `{"ticket_id": 42, "priority": "high"}`: `urgent`, `high`, `normal`, `low`, or a whole number 0 to 100; or `{"ticket_id": 42, "follow_tracker": true}` instead of `priority` | `torca ticket set --priority`, `--follow-tracker` |
| `ticket.move` | `{"ticket_id": 42, "to": "top"}`, `"to": "bottom"`, or `{"ticket_id": 42, "before": 9}`; exactly one of `to` and `before` | `torca ticket move --top / --bottom / --before` |

**Approve names the text.** An approval starts an agent on the ticket's text, so each ticket carries
the `digest` of the record `ticket` (or `ticket_text`) the person saw. Inside the store transaction
that makes the ticket ready, the Bridge computes the digest of the text it holds now and compares
the two in constant time; a ticket whose text changed is skipped with a reason, never approved.
The digest covers title and body. What else decides what runs (project, repository, start branch,
push target, labels and so the route, overrides, prerequisites) is fixed when a ticket is added: no
command changes it afterwards. What `torca.toml` says for a project or route can change, as it can
for a ticket approved on the command line. `expect` is not used by `ticket.approve` and
`ticket.hold`.

**Priority and move check `expect`.** `ticket.set_priority` and `ticket.move` check the members of
`expect` that are given, `state` (e.g. `ready`) and `changed_at` (the record's `updated_at`), in the
same transaction as the change. No match: `refused`, code `changed`, nothing changed. A ticket that
was started meanwhile (claimed, running…), a ticket that is gone, a `before` ticket of another
project, and `urgent` on a Bridge without `[intake] urgent_priority` are `refused` with code
`changed` and the command's sentence. `failed` is kept for real errors (the store could not be
written).

`to: "bottom"` puts the ticket after every other ticket of its priority, which never changes; it is
last of its project's line unless tickets of a lower priority wait below it. A ticket already
there changes and records nothing.

**Results** are small (well under the limits with 50 tickets: reasons are cut to 300 characters):

| Request | `result` |
|---|---|
| `ticket.approve` | `{"approved": [ids], "unchanged": [ids already ready], "skipped": [{"id", "reason"}]}` |
| `ticket.hold` | `{"held": [ids], "unchanged": [ids already held], "skipped": [{"id", "reason"}]}` |
| `ticket.set_priority`, `ticket.move` | `{"ticket_id", "changed", "old_priority", "priority", "old_band", "band", "old_position", "position", "old_before", "before", "notes", "old_follows_tracker", "follows_tracker"}` |

`state` is `done` when at least one ticket is now as asked (approved or ready already; held or held
already; at the priority or place asked), else `refused` with code `changed` (the result still lists
what was skipped and why). Positions count from 1 in the project's line of held and ready tickets.
`old_before` is the ticket of the **same priority** the ticket stood right before, or `null` when it
was the last of its priority. **Undo** of either request: `ticket.set_priority` with `old_priority`,
then, if `old_before` is set, `ticket.move` with `before: old_before`, else with `to: "bottom"`. When the
result has `old_follows_tracker: true`, the undo is `ticket.set_priority` with `follow_tracker: true` alone, with no
move after it: a move is a person's choice and ends following. The ticket then stands by age in its priority. Send `follow_tracker` only to a Bridge whose ticket records carry
`follows_tracker`; an older Bridge refuses it as a bad request and keeps working.
Undo of an approval is `ticket.hold`, of a hold a new `ticket.approve`.

The ticket's history names who asked as the request's `created_by` (`cloud:<member>`) and the
request id, e.g. `approved by cloud:mem_3Fq9 (request 01JFX8E0…)`. Each request that ran writes one
Bridge event, with ids, the request id and `requested_by`, never ticket text:
`cloud.tickets_approved` (`ticket_ids`), `cloud.tickets_held` (`ticket_ids`),
`cloud.ticket_priority_set` (`ticket_id`, `changed`) and `cloud.ticket_moved` (`ticket_id`,
`changed`, `before`). The Bridge's next intake pass (every 30 s) takes the change into account; the
connector does not start one.

Examples (signed with the public test key): `tests/contracts/cloud/sync_answer_tickets.json` and the
results in `tests/contracts/cloud/sync_ticket_results.json`.

**Service obligations.** On top of those above: verify the member of your own account, and their
right to change this Bridge's tickets, before you sign; the Bridge trusts `created_by` as signed.
For `ticket.approve`, show the person the text (title and body) whose digest you sign, the one of
the same record revision, and sign the digest of what was shown, never one fetched later. Send
`expect.state` and `expect.changed_at` as shown with every `ticket.set_priority` and `ticket.move`.

## Queue requests

With `[cloud] queue_actions = true` (and `tickets` accepted and granted) a Bridge runs eight
requests on its [ticket queues](ticket-queues.md), each the same code as one `torca queue` (or
`torca pause` / `resume queue:<q>`) command. Envelope and checks are the ones above, with
`scope: "tickets"`; `args` is strict. **A queue is always named by its id** (`q_` and lower-case
letters and digits), never by its name: a name, an old name, or anything else that is not an id is
`unknown_request`.

| `name` | `args` | Same as |
|---|---|---|
| `queue.add` | `{"name": null, "priority": "normal", "weight": 1, "max_running": null, "projects": [], "machines": "any"}`; `name` null makes one up; up to 50 projects | `torca queue add`, `assign --project` |
| `queue.set` | `{"queue": "q_...", ...}` with one or more of `priority`, `weight`, `max_running` (null: no limit), `default` (only `true`), `machines` (`"any"` or 1 to 50 selectors `host:<name>` / `label:<label>`) | `torca queue set` |
| `queue.rename` | `{"queue", "name"}` | `torca queue rename` |
| `queue.delete`, `queue.restore` | `{"queue"}` | `torca queue rm`, `restore` |
| `queue.assign` | `{"queue", "projects": [...], "ticket_ids": [...]}`, at least one, at most 50 of each | `torca queue assign` |
| `queue.pause` | `{"queue", "until": null}`; `until` null: until resumed | `torca pause queue:<q>`; a queue that is paused already keeps its pause |
| `queue.resume` | `{"queue"}` | `torca resume queue:<q>`; a queue that is not paused is no error |

In `queue.set` a member that is left out keeps its setting; `"max_running": null` removes the
limit. `queue.add` with projects is one transaction: an unknown project, or a name that is taken,
leaves nothing behind.

**`expect.changed_at`**, when given, is compared with the queue's `changed_at` (record `tqueue`)
inside the transaction of the change (for `queue.pause` and `queue.resume`, just before it). No
match: `refused`, code `changed`, nothing changed. `queue.resume` also checks
`expect.pause_changed_at` ([Undo of a pause](#undo-of-a-pause)). A name that is taken, reserved or not valid,
deleting the default queue, an unknown or deleted queue, an unknown project, a ticket that has
started and an `until` that has passed are `refused` with code `changed` and the command's sentence. `failed` is kept for real
errors.

**Results** carry the queue's `queue` (id) and `name`, and what an Undo needs:

| Request | `result` | Undo |
|---|---|---|
| `queue.add` | `changed`, `changed_at`, `projects`, `old_projects` (project → queue id before) | `queue.assign` each project to its old queue, then `queue.delete` |
| `queue.set` | `changed`, `changed_at`, `old`, `new` (the settings that changed; `default_was` is the queue that was the default) | `queue.set` with `old`; `default: true` on `default_was` |
| `queue.rename` | `changed`, `changed_at`, `old_name` | `queue.rename` to `old_name` |
| `queue.delete` | `changed`, `changed_at`, `moved_projects`, `moved_tickets` (how many moved), `moved_to`, `restore_until` | `queue.restore` |
| `queue.restore` | `changed`, `changed_at`, `restored_projects`, `restored_tickets` | `queue.delete` |
| `queue.assign` | `changed`, `changed_at`, `old_projects`, `old_tickets` (ticket id as text → queue id before) | `queue.assign` each back to its old queue |
| `queue.pause` | `paused: true`, `changed` (false: it was paused already), `since`, `until`, `changed_at` (the mark of the pause in force) | `queue.resume` with `expect.pause_changed_at` = `changed_at` when `changed`, else nothing |
| `queue.resume` | `paused: false`, `changed` (false: it was not paused), `until` of the lifted pause | `queue.pause` with that `until` when `changed`, else nothing; the pause is then set by who undid it |

The queue's history names who asked as `cloud:<member>` (the pause's `set_by` for `queue.pause`).
Each request that ran writes one Bridge event with `queue_id`, `changed`, the request id and
`requested_by`: `cloud.queue_added`, `cloud.queue_set`, `cloud.queue_renamed`,
`cloud.queue_deleted`, `cloud.queue_restored`, `cloud.queue_assigned`, `cloud.queue_paused`,
`cloud.queue_resumed`.

Examples (signed with the public test key): `tests/contracts/cloud/sync_answer_queues.json` and the
results in `tests/contracts/cloud/sync_queue_results.json`.

### Machines and labels

`machines` is optional in `queue.add` and `queue.set` (default and "left out": as before). A malformed
selector, an empty list or `null` is `unknown_request`. Binding a queue while a worker with a fresh
report runs a torca without bindings is `refused`, code `changed`, and the reason names the worker.
The result of `queue.set` has `machines` in `old` and `new` for Undo, with any machine as `"any"`.

| `name` | `args` | Same as |
|---|---|---|
| `host.labels` | `{"host": "worker-1", "labels": ["gpu"]}`: every label the host has after the change, at most 50 | `torca hosts label add` / `rm` |

`host.labels` runs under the same `[cloud] queue_actions` setting, for administrators only (the service
checks the role). `expect.changed_at`, when given, is the time of the host's last label change (the
`changed_at` of an earlier result); another one, or a host never changed, is `refused`, code `changed`.
The result has `host`, `labels`, `old` (for Undo: `host.labels` with `old`), `changed` and
`changed_at`; the Bridge event is `cloud.host_labels`. The record `tqueue` carries `machines` (`null`:
any), `machine_hosts` (the hosts with a fresh report that match now) and `machines_ok` (whether one of
them takes work); the record `host` carries `labels`. All are new optional fields.

`queue.add` and `queue.set` take `base`, the base branch of the queue's tickets that name none (a
branch name; in `queue.set` the word `none` clears it, and `old` for Undo says `none` when there was
none). The record `tqueue` carries `base` (`null`: the project's `base_branch` decides), `closed_at`
(`null` while the queue is open; a closed queue has no share and stays in the list) and `origin` (`person` or
`handover`: how it was made; the first without the field). Both are new optional `state` fields. The record
`ticket` carries `base`, the branch its job uses: the ticket's own, else its queue's, else the
project's. Both are `state` fields and new optional ones.

### `project.set`

The same `[cloud] queue_actions` setting also turns on `project.set`, the same code as `torca project set`:

| `name` | `args` | Same as |
|---|---|---|
| `project.set` | `{"project": "api", ...}` with one or more of `queue` (a queue id), `weight`, `max_running` (null: no limit), `reset` (a list of `weight`, `max_running`, `queue`) | `torca project set` |

A member left out keeps its value; `"max_running": null` stores "no limit", which wins over a limit in
`torca.toml`; `reset` takes a stored value away so that the file (for `queue`, the route) decides
again. A request with `weight` or `max_running`, or a `reset` of them, is `refused`: a project has no share or limit of its own, its queue has (`queue.set`; LEAN-ONE-RULE). They are kept in the request for older services. `weight` and `max_running` are whole numbers of 1 or more: `0`, `true`, a fraction or a value
both set and reset are `unknown_request` (to stop a project, pause it). An unknown project or queue is
`refused`, code `changed`. `expect.changed_at`, when given, is compared with the project's `set_at`.
`expect.digest`, when given, is compared with the project's `digest` now, inside the transaction of the change;
it covers the share and limit in effect, every stored value with its time, and the stored queue, so it also
notices a change of the queue and works for a project with nothing stored, where `changed_at` cannot. Like the
digest of a ticket it is keyed by the Bridge: the service only echoes it.

**Result**: `project`, `changed`, the values in effect (`queue`, `weight`, `max_running`, `set_at`), the new `digest`,
`old` (the stored value before of each name that changed) and `old_unset` (the names that changed and
had no stored value). **Undo**: `project.set` with `old` and `"reset": old_unset`,
and the result's `digest` as `expect.digest`, so an Undo never overwrites what someone else set in between. The project's
history names `cloud:<member>`; the request writes one Bridge event `cloud.project_set` with
`project`, `changed`, the request id and `requested_by`. Examples:
`tests/contracts/cloud/sync_answer_projects.json` and `tests/contracts/cloud/sync_project_results.json`.

**Service obligations. Only administrators may change queues and projects.** The Bridge cannot see a member's
role: the service must check that the member is an administrator of the account before it signs
any `queue.*` or `project.set` request, and must not offer the buttons to anyone else. Send `expect.changed_at` as
shown with every change of an existing queue, and `expect.digest` as shown (for an Undo, from the result) with every
`project.set`, and name queues by id.

## Canonical JSON

Signatures and `rev` are computed over the canonical JSON of a value. It is the UTF-8 encoding of the
JSON text written by these rules:

1. **Objects**: members sorted by key in ascending order of code points. Every key must be ASCII, so
   code-point order and UTF-16 order (JavaScript's default sort) agree. A non-ASCII key is an error.
   Keys are unique.
2. **Whitespace**: none. Members are separated by `,`, key and value by `:`.
3. **Strings**: written between `"`. Only these are escaped: `"` as `\"`, `\` as `\\`, and the control
   characters U+0000 to U+001F: `\b`, `\t`, `\n`, `\f`, `\r` for those five, `\u00xx` with lower-case
   hex for the others. Everything else, including `/`, U+007F and all non-ASCII characters, is written
   as itself in UTF-8. Lone surrogates are an error. (This is what `JSON.stringify` writes.)
4. **Numbers**: integers only, in decimal, with no leading zeros, no `+`, no fraction and no exponent,
   in the range −(2⁵³−1) … 2⁵³−1. A number with a fraction or exponent is an error: a signed message
   carries none.
5. **Literals**: `true`, `false`, `null`.

Examples (`tests/contracts/cloud/signing.json` has more):

| Value | Canonical bytes (UTF-8) |
|---|---|
| `{"b": 1, "a": [true, false, null], "A": "x", "_": {}}` | `{"A":"x","_":{},"a":[true,false,null],"b":1}` |
| `{"nested": {"z": {"y": [], "x": ""}, "a": 1}}` | `{"nested":{"a":1,"z":{"x":"","y":[]}}}` |
| `{"text": "Grüße, 東京 ✓"}` | `{"text":"Grüße, 東京 ✓"}` |
| `{"s": "tab⇥new⏎"}` (a tab and a newline) | `{"s":"tab\tnew\n"}` |
| `1.5`, `{"ключ": 1}`, `9007199254740992` | error |

## What is signed

Requests are signed with Ed25519 by the service and checked by the Bridge against keys pinned at
`torca cloud connect` (SPEC-R3-UI §7.2). The signed bytes are:

```
prefix || canonical_json(object without its top-level "signature" member)
```

| What | Prefix (ASCII, ending in a newline, 0x0A) |
|---|---|
| a request | `torca.cloud/1 request\n` |
| the next signing key, signed by the current one | `torca.cloud/1 key\n` |

- The object is the JSON object **as received**, every member included, **unknown ones too**; only
  the top-level `signature` member is left out. A receiver must not rebuild the object from a parsed
  model: that drops members it does not know, and a field added in a later minor would break every
  signature.
- The receiver parses the request text with a parser that **refuses a member name that appears twice**
  in one object, at any depth (`torca.contracts.cloud.signing.loads_strict`). Otherwise one parser
  could check the signature over one value and another act on the other value of the same name.
- `signature` is the 64-byte Ed25519 signature, base64url without padding. `key_id` names the key and
  is itself signed.
- Public keys are the raw 32 bytes, base64url without padding.

For the request above, the signed bytes start:

```
torca.cloud/1 request
{"args":{"ticket_id":42},"bridge_id":"brg_7Kq2","created_at":"2026-12-16T10:00:04Z",…
```

`signing.json` holds the full bytes and a valid signature made with a **fake, public test key** (seed
`torca-cloud-test-key-NOT-SECRET!`, key id `test-2026-1`). Never use that key anywhere but tests.

**Key change.** `hello_answer.keys` lists the current key and, when one is planned, the next. The next
key carries `signed_by` (the current key id) and `signature` over the `key` prefix and the canonical
JSON of the key object without `signature`. A key that does not chain to a pinned one needs
`torca cloud connect` again.

**Where the primitive comes from.** `torca.contracts.cloud.signing` defines the bytes and the
`Signer`/`Verifier` interfaces only. torca has no direct dependency that provides Ed25519; choosing
one is part of R3-CMDCORE. The tests check the example signatures with `cryptography`, which is
installed in the development environment.

## Plug-in seams on the Bridge

`src/torca/cloud/registry.py` defines how the connector is extended; each entry is one new module and
is found by scanning its package (no list to edit):

| Seam | Package | Entry |
|---|---|---|
| `Collector` | `torca.cloud.collect` | `KIND`, `collect(ctx)` returns the current `KindData` of that kind |
| `RequestHandler` | `torca.cloud.commands` | `NAME`, `SCOPE`, `SETTING` (the `[cloud]` switch that turns it on), `Args`, `run(ctx, args, expect)` |
| `TopicSource` | `torca.cloud.topics` | `SOURCE`, `SHARE`, `answer(ctx, topic)`, a generator of messages |
| record kind | `torca.contracts.cloud.kinds` | one `KindData` subclass with `KIND` |
| request arguments | `torca.contracts.cloud.requests` | one `RequestArgs` subclass with `NAME`, `SCOPE` |

`Executor` is the protocol of the one component that runs a request through the checks, in order
(R3-CMDCORE). Module names starting with `_` are helpers and are not scanned.

## Writing another receiver

`torca.testing.fake_cloud.FakeCloud` is a complete receiver in one file, kept in memory for the
connector's tests. Read it as a template for another one (the service, a proxy, a recorder):

1. **One `POST` route per call**, `/connect/v1/<call>`. Read the body (unpack `gzip`), refuse it
   with `too_large` over `limits.max_body_bytes`, and parse it with `loads_strict`.
2. **Version first.** A `schema` of another major is `426 upgrade_required` with your `protocols`,
   not a validation error; so is a `hello` whose `protocols` share none with yours.
3. **Then the token**: unknown, revoked or expired is `401`; a token of another installation or
   in use by another `instance_id` is `409`.
4. **Then the schema.** Check that `message` fits the path, validate against the definition of
   that message in `cloud-1.json` (`#/$defs/<Model>`) and each record's `data` against its kind in
   `x-torca-kinds`. Do not add `additionalProperties: false`: unknown members and kinds are kept.
   Any failure is `400 bad_request`.
5. **Store idempotently.** Records replace on `(kind, key)`, events are unique on
   `(epoch, table, id)`, results on the request id. The connector repeats a call whose answer it
   did not get, so the same call twice must leave the same state and give the same answer.
6. **Answer** with the message's `_answer`, or a `refusal` with the status from the table above
   and `Retry-After` for `429`.
7. **Send requests as signed.** Keep each request as the JSON object you signed and put that
   object in `sync_answer.requests`; never rebuild it from a model, which drops members.

Using the fake in a test:

```python
from torca.testing.fake_cloud import FakeCloud

fake = FakeCloud()  # signs with the FAKE test key
token = fake.add_token(scopes=("tickets",))  # a fake torca_c_FAKE… token
fake.request(token.token, "ticket.cancel", {"ticket_id": 42}, scope="tickets")
fake.watch(token.token, "log:run-1")
fake.fail(429, retry_after_s=7, call="sync")  # also 401, 409, 426, 500
fake.slow(20, call="sync")  # awaited with FakeCloud(sleep=...)
fake.drop_answer(call="sync")  # stored, then httpx.ReadError
with fake.client(token.token) as http:  # an httpx.Client, in memory
    ...
bridge = fake.bridge(token.token)  # records, events, results, logs
```

## Regenerating the schema

```sh
uv run python -m torca.contracts.cloud.schema > docs/schemas/cloud-1.json
```

A test fails while the file is out of date.
