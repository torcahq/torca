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
| `ticket` | ticket id | state (`title`, `branch`, `pr_url`, `touches`, `group`, `release` and `source_*` except `source_system` and `source_type` only with `tickets`) |
| `ticket_text` | ticket id | `tickets` |
| `run` | job key | state |
| `result` | ticket id | `tickets` |
| `pause` | scope | state |
| `budget` | `<scope>/<period>` | state |
| `quota` | `<runner>/<window>` | state |
| `project` | name | state (all but `name` only with `config`) |
| `notice` | notice id | state |
| `sample` | time, `YYYY-MM-DDTHH:MM:SSZ` | state |

An **event** is a row of `events` or `ticket_events`: `{table, id, time, type, ticket_id, job_key,
actor, data}`. It is unique per Bridge on `(epoch, table, id)`; a repeat is ignored.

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
`expect` member added in a later minor with a Bridge whose `hello` names an older torca. The Bridge
reports in its next `sync`:

```json
{"id": "01JFX7C9SY5G6T7V8W9X0Y1Z2A", "state": "refused",
 "refusal": {"code": "changed", "reason": "This ticket changed while you were looking at it."},
 "result": {}, "finished_at": "2026-12-16T10:00:08Z"}
```

`state` is `done`, `refused` (a check failed, nothing ran), `failed` (the handler gave an error) or
`unknown` (started before a crash, not run again).

## Host actions

A torca runs `pause_host` and `resume_host` only when the owner set `[cloud] host_actions = true`
and `tickets` is in `[cloud] accept` (see [cloud.md](cloud.md#host-actions)); the ticket actions
below need `ticket_actions` instead. A Bridge says so in `hello.policy`: `host_actions`,
`ticket_actions`, and `requests`, the sorted names of the requests it runs now (its switches and
`accept`; the token's scopes are the service's to check). The service must not send a request
that is not listed, nor one whose scope the token lacks. A torca older than `requests` sends none
(read it as `pause_host` and `resume_host` when `host_actions` is true), and one older than host
actions ignores every request.
They use the request envelope above, with `scope: "tickets"` and these members:

| `name` | `args` | Does |
|---|---|---|
| `pause_host` | `{"host": "<name>"}` | `torca pause host:<name>`: no new work starts there; running jobs go on. No end. |
| `resume_host` | `{"host": "<name>"}` | `torca resume host:<name>`: removes the pause of scope `host:<name>` only. |

`host` matches `^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$` (no `:` or `/`: it can never name another scope) and
`args` takes no other member (a request with more is refused as `unknown_request`). `expect` is
ignored. `created_by` must be `cloud:` followed by 1 to 63 characters of `A-Z a-z 0-9 . _ @ + -`; it is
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
   `bad_signature`. A refusal at these two steps is sent once and not kept; the Bridge does not
   remember a request it cannot tell from a forgery.
2. `bridge_id` and `epoch` are the Bridge's: `wrong_bridge`.
3. Time: `created_at` far ahead (`bad_request`); life over 1 hour, `expires_at` passed, or
   `not_before` not reached: `expired`.
4. `name` is one of `hello.policy.requests`: otherwise `unknown_request` (also a ticket action with
   only `host_actions` on, and the other way round).
5. `scope` is `tickets` and both the token (`hello_answer.scopes`) and `[cloud] accept` have it:
   `scope_not_accepted`. With both `host_actions` and `ticket_actions` off no request is looked
   at at all and none is reported.
6. `created_by` has the form above: `bad_request`. `args` fits: `unknown_request`.

A request that passes is entered in the Bridge's ledger (in `cloud-state.json`, written before it
runs) and runs. A request id is never run twice, also after a restart: the service may keep sending
a request until it sees the result, and the Bridge answers again with the same result. Then the
`sync.results` entry is one of:

| `state` | When | `result` / `refusal` |
|---|---|---|
| `done` | it ran | `pause_host`: `{"host", "paused": true, "since"}`; `resume_host`: `{"host", "lifted": bool}`. `"event": false` is added when the Bridge could not write its event. |
| `refused` | a check above failed | `refusal.code`, `refusal.reason` |
| `failed` | a check passed, the action failed (`pause_host` for a host that never reported; Prefect down) | `refusal.code` `failed`, `reason` redacted |
| `unknown` | the connector stopped while it ran; it is not run again | none |

Results are sent in the next `sync` after the request was taken, and again until a `sync` carrying
them was answered. A Bridge takes at most 10 requests from one answer and sends at most 20 results
in one `sync`; the service sends the rest again. The Bridge writes one event per action,
`cloud.host_paused` or `cloud.host_resumed` (`host`, `request_id`, `requested_by`).

**Service obligations.** Verify the member of your own account before signing: the Bridge trusts
`created_by` as signed. Never sign `args` from a client without checking `host`. Use a short
`expires_at` (minutes). A service must not send a request with a member name twice at any depth:
the Bridge ignores the whole answer's requests when it finds one.

## Ticket actions

With `[cloud] ticket_actions = true` and `tickets` accepted (see [cloud.md](cloud.md#ticket-actions)) a
Bridge runs four more requests, through the same checks in the same order, the same ledger and the
same results. Each calls the function the command calls. Scope `tickets`; `args` take no other
member, and numbers are JSON integers (`true`, `1.5` and `"65"` are refused as `unknown_request`):

| `name` | `args` | Same as |
|---|---|---|
| `ticket.approve` | `{"tickets": [{"id": 42, "digest": "<64 hex>"}]}`, 1 to 50, each id once | `torca ticket approve` |
| `ticket.hold` | `{"ticket_ids": [42]}`, 1 to 50, each id once | `torca ticket hold` |
| `ticket.set_priority` | `{"ticket_id": 42, "priority": "high"}`: `urgent`, `high`, `normal`, `low` or 0 to 100 | `torca ticket set --priority` |
| `ticket.move` | `{"ticket_id": 42, "to": "top"}` or `"bottom"`, or `{"ticket_id": 42, "before": 9}`; exactly one of `to` and `before` | `torca ticket move --top / --bottom / --before` |

- **`digest`** is the `digest` of the `ticket` record the person was shown. The Bridge compares it
  (constant time) with the digest of the present title and text inside the store transaction that
  makes the ticket ready; a ticket whose text changed is skipped with a sentence, never approved.
- **`expect`**: `ticket.set_priority` and `ticket.move` check the members given, `state` and
  `changed_at` (the `ticket` record's `updated_at`, to the microsecond), inside the transaction
  that changes the ticket. Approve and hold ignore `expect`.
- A refusal found while the request runs (stale `expect`, a ticket that started or is gone) is
  `refused` with code `changed`; a value the configuration refuses (`urgent` without
  `[intake] urgent_priority`, a move before a ticket of another project) is `refused` with
  `bad_request` and the command's sentence. `failed` is kept for real errors.
- `created_by` is recorded in the ticket's history next to the request id.

Results (`result`, also sent with a `refused` result of approve and hold):

| `name` | `result` |
|---|---|
| `ticket.approve` | `{"approved": [ids], "unchanged": [ids already ready], "skipped": [{"id", "reason"}]}` |
| `ticket.hold` | `{"held": [ids], "unchanged": [ids already held], "skipped": [{"id", "reason"}]}` |
| `ticket.set_priority`, `ticket.move` | `{"ticket_id", "changed", "old_priority", "priority", "old_band", "band", "old_position", "position", "old_before", "before", "notes"}` |

Approve and hold are `done` when at least one ticket is now as asked (approved or held now, or
already so), and `refused` with `changed` when none is. A reason is at most 200 characters, so a
result for 50 tickets stays far below the size limits. `position` counts from 1 in the project's
line of held and ready tickets; `old_before` is the ticket it stood right before, or `null` when it
was last: an undo is `ticket.move` `before` that ticket, or `to: "bottom"`, and `ticket.set_priority`
with `old_priority`. `bottom` never changes the priority: the ticket goes last of the tickets with
its priority.

Each request that ran writes one Bridge event with ids, `request_id` and `requested_by`, never
ticket text: `cloud.tickets_approved` and `cloud.tickets_held` (`ticket_ids` changed),
`cloud.ticket_priority_set` (`ticket_id`, `old_priority`, `priority`), `cloud.ticket_moved`
(`ticket_id`, `to`, `before`, `old_before`). The Bridge does not start an intake pass; the next one
(every 30 s) takes the change into account.

Example (signed with the public test key): `tests/contracts/cloud/sync_answer_tickets.json`; results:
`tests/contracts/cloud/sync_tickets_results.json`.

**Service obligations.** Verify the member of your own account before signing: `created_by` is
recorded as who approved. Sign a `digest` only for the text you showed that member, in full, and
take it from the `ticket` record, never from a client. Send only names in `hello.policy.requests`.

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
| `RequestHandler` | `torca.cloud.commands` | `NAME`, `SCOPE`, `Args`, `run(ctx, args, expect)` |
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
